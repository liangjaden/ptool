import copy
import contextlib
import importlib.util
import json
from pathlib import Path
import tempfile
import time
import types
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('advance', Path(__file__).with_name('advance.py'))
a = importlib.util.module_from_spec(spec)
spec.loader.exec_module(a)
RUN = 'iloli-points140-step006-20261123'


def worker(directory):
    base = Path(directory)
    w = a.Worker.__new__(a.Worker)
    w.base = base
    w.config = {}
    w.state = dict(requires_review=False, in_flight=None, next_site_at=0,
                   site_failures=0, last_account_check_at=int(time.time()))
    w.index = dict(active_run=RUN, children=[RUN], bindings={RUN: {}})
    w.events = []
    w.now = int(time.time())
    w.gates = lambda: None
    w.receipt_name = 'test-receipt.json'
    w.save()
    return w


class PolicyTests(unittest.TestCase):
    def test_strict_ratio_and_historical_commitments(self):
        account = dict(downloaded_bytes=100, uploaded_bytes=15 * (100 + 216 * a.GIB + 300 + 400))
        snapshot = dict(charged_history_bytes=300, iloli_unfinished_bytes=400,
                        available_after_all_unfinished_and_50gib_bytes=10 * a.GIB)
        with self.assertRaisesRegex(a.Refusal, 'ratio_safety_baseline'):
            a.resource_limit(account, snapshot)
        account['uploaded_bytes'] += 31
        self.assertEqual(a.resource_limit(account, snapshot), 1)
        snapshot['charged_history_bytes'] += 3
        with self.assertRaises(a.Refusal):
            a.resource_limit(account, snapshot)

    def test_cannot_spend_other_clients_reserved_space(self):
        account = dict(downloaded_bytes=100, uploaded_bytes=100000 * a.GIB)
        snapshot = dict(charged_history_bytes=0, iloli_unfinished_bytes=0,
                        available_after_all_unfinished_and_50gib_bytes=123)
        self.assertEqual(a.resource_limit(account, snapshot), 123)
        snapshot['available_after_all_unfinished_and_50gib_bytes'] = 0
        self.assertEqual(a.resource_limit(account, snapshot), 0)

    def test_all_persistent_gates_are_required(self):
        for values in [dict(requires_review=True, in_flight=None),
                       dict(requires_review=False, in_flight={'kind': 'admit'}),
                       dict(requires_review=False, in_flight=None, local_in_flight={'at': 1})]:
            self.assertFalse(a.clear_gate(values))

    def test_run_date_is_shanghai_not_host_timezone(self):
        # 2026-11-23 17:00 UTC is already November 24 in Shanghai.
        epoch = 1795453200
        self.assertEqual(a.next_run(['iloli-points140-step006-20261123'], epoch),
                         'iloli-points140-step007-20261124')

    def test_immutable_files_do_not_overwrite_existing_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory) / 'manifest.json'
            a.immutable(p, b'original')
            with self.assertRaises(a.Refusal):
                a.immutable(p, b'replacement')
            self.assertEqual(p.read_bytes(), b'original')


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.w = worker(self.tmp.name)
        self.child = dict(requires_review=False, in_flight=None, accepted=None)
        self.w.binding = lambda run: (Path(self.tmp.name), self.child, Path('unused'))
        self.calls = []
        self.w.checked = lambda run, mode: self.calls.append(mode) or {'ok': True}

    def test_success_is_one_admission_then_guard_and_observation(self):
        def invoke(run, mode):
            self.assertIsNotNone(a.read(self.w.base / 'state.json')['in_flight'])
            self.child['accepted'] = dict(id='43024', hash='a' * 40)
            return dict(ok=True, started_at=1, events=[dict(kind='add_request_sending')])
        self.w.invoke = invoke
        self.assertEqual(self.w.admit(RUN), 'admitted')
        self.assertEqual(self.calls, ['prepare', 'guard', 'observe'])
        self.assertIsNone(self.w.state['in_flight'])
        self.assertEqual(self.w.index['bindings'][RUN]['accepted'], self.child['accepted'])

    def test_ambiguous_submission_latches_gate_and_never_retries(self):
        self.w.invoke = lambda *args: dict(ok=False, started_at=1,
                                         failure_category='site_curl_transport',
                                         events=[dict(kind='add_request_sending')])
        self.w.tick = lambda: self.w.admit(RUN)
        result = self.w.cycle()
        self.assertFalse(result['ok'])
        self.assertTrue(self.w.state['requires_review'])
        self.assertEqual(self.w.state['in_flight']['kind'], 'admit')
        self.assertNotIn('definite_no_submission', self.w.state)

    def test_worker_crash_cannot_be_interpreted_as_no_submission(self):
        def lost_response(*args):
            raise a.Refusal('executor_response_ambiguous')
        self.w.invoke = lost_response
        self.w.tick = lambda: self.w.admit(RUN)
        self.w.cycle()
        self.assertTrue(self.w.state['requires_review'])
        self.assertIsNotNone(a.read(self.w.base / 'state.json')['in_flight'])

    def test_definite_preflight_failure_has_cooldown_and_two_attempt_limit(self):
        self.w.invoke = lambda *args: dict(ok=False, started_at=1,
                                         failure_category='site_curl_transport', events=[])
        self.w.tick = lambda: self.w.admit(RUN)
        first = self.w.cycle()
        self.assertTrue(first['expected_wait'])
        self.assertFalse(self.w.state['requires_review'])
        self.assertGreaterEqual(self.w.state['next_site_at'], int(time.time()) + 1799)
        self.assertIsNone(self.w.state['in_flight'])
        self.w.cycle()
        self.assertTrue(self.w.state['requires_review'])
        self.assertEqual(len(self.w.state['definite_no_submission']), 2)

    def test_core_review_gate_prevents_definite_no_submission_classification(self):
        self.child['requires_review'] = True
        self.w.invoke = lambda *args: dict(ok=False, started_at=1,
                                         failure_category='site_curl_transport', events=[])
        self.w.tick = lambda: self.w.admit(RUN)
        self.w.cycle()
        self.assertTrue(self.w.state['requires_review'])
        self.assertIsNotNone(self.w.state['in_flight'])

    def test_global_gate_is_rechecked_after_prepare_before_any_submission(self):
        def checked(run, mode):
            if mode == 'prepare':
                self.w.state['requires_review'] = True
        self.w.checked = checked
        self.w.gates = lambda: a.need(a.clear_gate(self.w.state), 'scheduler_review_gate')
        self.w.invoke = lambda *args: self.fail('submitted despite newly latched gate')
        self.w.tick = lambda: self.w.admit(RUN)
        result = self.w.cycle()
        self.assertEqual(result['failure_category'], 'scheduler_review_gate')
        self.assertIsNone(self.w.state['in_flight'])

    def test_post_admission_observation_failure_does_not_erase_success(self):
        def invoke(*args):
            self.child['accepted'] = dict(id='43024')
            return dict(ok=True, started_at=1, events=[dict(kind='add_request_sending')])
        def checked(run, mode):
            if mode == 'observe':
                raise a.Refusal('site_curl_transport')
        self.w.invoke, self.w.checked = invoke, checked
        self.w.tick = lambda: self.w.admit(RUN)
        self.w.cycle()
        self.assertIsNotNone(self.child['accepted'])
        self.assertIsNone(self.w.state['in_flight'])
        self.assertFalse(self.w.state['requires_review'])


class TickTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.w = worker(self.tmp.name)
        self.calls = []
        self.child = dict(phase='downloading', accepted=dict(id='43024'))
        self.task = dict(added_on=self.w.now - 3600, completion_on=0)
        self.m = types.SimpleNamespace(
            SafeError=a.Refusal, need=a.need, EVENTS=[], HASH='a' * 40,
            cfg=lambda: {}, task=lambda t: 'incomplete', safe_task=lambda t: {},
            lock=lambda *args, **kwargs: contextlib.nullcontext(),
            urlparse=__import__('urllib.parse', fromlist=['urlparse']).urlparse)
        self.q = types.SimpleNamespace(one=lambda: self.task)
        self.m.QB = lambda config: self.q
        self.rolling = types.SimpleNamespace(rolling_snapshot=lambda *args: dict(iloli_incomplete_count=1))
        self.w.context = lambda run: (self.rolling, self.m, {}, self.child)
        self.w.checked = lambda run, mode: self.calls.append(mode) or {'ok': True}

    def test_downloading_does_not_read_site_or_add_another_task(self):
        self.assertEqual(self.w.tick(), 'downloading')
        self.assertEqual(self.calls, ['guard'])

    def test_paused_task_is_never_resumed(self):
        self.m.task = lambda t: 'paused'
        result = self.w.cycle()
        self.assertEqual(result['failure_category'], 'paused_task_requires_review')
        self.assertTrue(self.w.state['requires_review'])
        self.assertEqual(self.calls, ['guard'])

    def test_completed_task_advances_in_same_tick_without_six_hour_wait(self):
        self.m.task = lambda t: 'complete'
        self.q.get = lambda *args: [dict(url='https://a.x-anime.cc/announce', status=2, msg='')]
        self.w.discover = lambda *args: ('candidate', 'row', 'account')
        self.w.register = lambda *args: 'next-child'
        self.w.admit = lambda run: self.calls.append(('admit', run)) or 'admitted'
        path = Path(self.tmp.name) / RUN
        path.mkdir()
        a.atomic(path / 'state.json', dict(observations=[dict(snapshot={})]))
        with patch.object(a, 'ROOT', Path(self.tmp.name)):
            self.assertEqual(self.w.tick(), 'admitted')
        self.assertEqual(self.calls, ['guard', 'observe', ('admit', 'next-child')])

    def test_updating_tracker_waits_without_site_reads_or_review_reset(self):
        self.m.task = lambda t: 'complete'
        def refused(*args):
            raise a.Refusal('previous_new_sample_tracker_unconfirmed')
        self.rolling.rolling_snapshot = refused
        result = self.w.cycle()
        self.assertTrue(result['expected_wait'])
        self.assertFalse(self.w.state['requires_review'])
        self.assertEqual(self.w.state['next_site_at'], 0)
        self.assertEqual(self.calls, ['guard'])

    def test_two_existing_iloli_incomplete_tasks_block_new_admission(self):
        self.m.task = lambda t: 'complete'
        self.rolling.rolling_snapshot = lambda *args: dict(iloli_incomplete_count=2)
        self.assertEqual(self.w.cycle()['failure_category'], 'incomplete_slot_limit')
        self.assertEqual(self.calls, ['guard'])

    def test_72h_deadline_is_from_actual_add_not_observation(self):
        self.task['added_on'] = self.w.now - 73 * 3600
        self.assertEqual(self.w.tick(), 'downloading')
        self.assertEqual(self.w.state['download_timeout']['deadline'],
                         self.task['added_on'] + 72 * 3600)
        self.assertEqual(self.calls, ['guard'])

    def test_later_task_timeouts_do_not_replace_or_mask_earlier_terminal_evidence(self):
        self.task['added_on'] = self.w.now - 73 * 3600
        self.w.tick()
        original = copy.deepcopy(self.w.state['download_timeouts'][RUN])
        second = 'iloli-points140-step007-20261123'
        self.w.index['active_run'] = second
        self.task['added_on'] = self.w.now - 80 * 3600
        self.w.tick()
        self.assertEqual(self.w.state['download_timeouts'][RUN], original)
        self.assertEqual(self.w.state['download_timeouts'][second]['deadline'],
                         self.task['added_on'] + 72 * 3600)


class BindingTests(unittest.TestCase):
    def test_two_workers_cannot_enter_the_same_admission_cycle(self):
        with tempfile.TemporaryDirectory() as directory:
            with a.exclusive(Path(directory)):
                with self.assertRaises(BlockingIOError):
                    with a.exclusive(Path(directory)):
                        self.fail('concurrent worker entered')

    def test_context_loads_each_childs_own_frozen_path_for_guard_unit_binding(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            base = Path(directory)
            candidate = dict(id='43024', hash='a' * 40, full_size_bytes=10, charged=True)
            a.atomic(base / 'manifest.json', dict(candidate=candidate))
            path = base / 'executor-frozen.py'
            w.binding = lambda run: (base, dict(accepted=candidate), path)
            rolling = types.SimpleNamespace(load_core=lambda: object(), bind=lambda *args: None)
            with patch.object(a, 'load_module', return_value=rolling) as loader:
                w.context(RUN)
                self.assertEqual(loader.call_args.args[1], path)

    def test_existing_supervisor_inflight_is_latched_not_cleared(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            w.state['in_flight'] = dict(kind='admit')
            w.gates = lambda: a.need(a.clear_gate(w.state), 'scheduler_review_gate')
            result = w.cycle()
            self.assertTrue(w.state['requires_review'])
            self.assertEqual(result['in_flight'], dict(kind='admit'))

    def test_registration_inherits_full_commitment_and_every_protected_task(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            w = worker(root / 'scheduler')
            w.config = dict(rolling_path=str(root / 'template.py'), metadata_path=str(root / 'parser.py'))
            (root / 'template.py').write_bytes(b'pinned executor')
            (root / 'parser.py').write_bytes(b'pinned parser')
            parent = root / RUN
            parent.mkdir()
            a.atomic(parent / 'state.json', dict(immutable_parent=True))
            before = (parent / 'state.json').read_bytes()
            old = {'b' * 40: dict(id='28418', full_size_bytes=17 * a.GIB, charged=True)}
            accepted = dict(id='43024', hash='a' * 40, full_size_bytes=8 * a.GIB,
                            charged=True, accepted_at=1)
            state = dict(accepted=accepted, minimum_rank='疯狂魔法少女')
            manifest = dict(historical_tasks=old, historical_charged_bytes=30 * a.GIB,
                            prior_rolling_hashes=[], minimum_rank='疯狂魔法少女', safety=a.SAFETY)
            schema = types.SimpleNamespace(validate_manifest=lambda m: None,
                                           RANKS=['疯狂魔法少女', '超级疯狂的魔法少女'])
            with patch.object(a, 'ROOT', root), patch.object(a, 'load_module', return_value=schema):
                run = w.register(RUN, manifest, state, dict(charged_history_bytes=39 * a.GIB),
                                 dict(id='123', hash='c' * 40, full_size_bytes=a.GIB, charged=True),
                                 dict(catalog_min_seeders=3), dict(rank='超级疯狂的魔法少女'))
            child = a.read(root / run / 'manifest.json')
            self.assertEqual(len(child['historical_tasks']), 2)
            self.assertEqual(child['historical_tasks']['b' * 40], old['b' * 40])
            self.assertEqual(child['historical_charged_bytes'], 39 * a.GIB)
            self.assertEqual(child['minimum_rank'], '超级疯狂的魔法少女')
            self.assertEqual(child['safety'], a.SAFETY)
            self.assertEqual(child['parent_accepted'], accepted)
            self.assertEqual(child['prior_rolling_hashes'], ['a' * 40])
            self.assertEqual((parent / 'state.json').read_bytes(), before)
            self.assertIsNone(w.state['in_flight'])


class ControllerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('advance_controller', Path(__file__).with_name('control.py'))
        cls.c = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.c)

    def test_units_poll_two_minutes_and_do_not_restart_failed_services(self):
        service, timer = self.c.units('/frozen/advance.py', 'a' * 64)
        self.assertIn('OnUnitInactiveSec=2min', timer)
        self.assertIn('Restart=no', service)
        self.assertIn(' tick ' + 'a' * 64, service)
        self.assertNotIn('Restart=on-failure', service)

    def test_embedded_remote_programs_compile_before_any_deployment(self):
        import ast
        source = Path(self.c.__file__).read_text()
        checked = 0
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'code' for t in node.targets):
                if isinstance(node.value, ast.Constant):
                    compile(node.value.value, 'remote_program', 'exec')
                    checked += 1
        self.assertGreaterEqual(checked, 2)

    def test_one_time_v4_retirement_refuses_other_versions_before_remote_action(self):
        with tempfile.TemporaryDirectory() as directory:
            deployment = Path(directory) / 'deployment.json'
            a.atomic(deployment, dict(unit='ptool-iloli-points140-advance-v5'))
            with patch.object(self.c, 'DEPLOYMENT', deployment), \
                 patch.object(self.c.ctl, 'server_python') as remote:
                with self.assertRaisesRegex(AssertionError, 'upgrade_scope_is_v4_only'):
                    self.c.run('retire-for-upgrade')
                remote.assert_not_called()

    def test_sync_preserves_local_attempts_and_ambiguous_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory)
            source = Path(__file__).with_name('advance.py').read_bytes()
            sha = __import__('hashlib').sha256(source).hexdigest()
            (local / ('iloli-points140-advance-worker-' + sha[:12] + '.py')).write_bytes(source)
            a.atomic(local / 'deployment.json', dict(base=self.c.SERVER, worker_sha256=sha))
            a.atomic(local / (RUN + '-state.json'), dict(local_attempts=[dict(at=1)],
                     requires_review=True, local_in_flight=dict(at=2)))
            remote = dict(ok=True, index=dict(first_run='first', children=[RUN], active_run=RUN),
                          states={RUN: dict(requires_review=False, in_flight=None,
                                            local_attempts=[dict(at=3)])},
                          manifests={RUN: '{"candidate":1}\n'}, scheduler_state={})
            with patch.object(self.c, 'LOCAL', local), patch.object(self.c, 'DEPLOYMENT', local / 'deployment.json'), \
                 patch.object(self.c.ctl, 'server_python', return_value=remote):
                self.c.run('sync')
            state = a.read(local / (RUN + '-state.json'))
            self.assertEqual(state['local_attempts'], [dict(at=1), dict(at=3)])
            self.assertTrue(state['requires_review'])
            self.assertEqual(state['local_in_flight'], dict(at=2))

    def test_busy_sync_does_not_overwrite_local_index_or_state(self):
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory)
            source = Path(__file__).with_name('advance.py').read_bytes()
            sha = __import__('hashlib').sha256(source).hexdigest()
            (local / ('iloli-points140-advance-worker-' + sha[:12] + '.py')).write_bytes(source)
            a.atomic(local / 'deployment.json', dict(base=self.c.SERVER, worker_sha256=sha))
            a.atomic(local / 'iloli-points140-rolling-index.json', dict(original=True))
            with patch.object(self.c, 'LOCAL', local), patch.object(self.c, 'DEPLOYMENT', local / 'deployment.json'), \
                 patch.object(self.c.ctl, 'server_python', return_value=dict(ok=True, busy=True)):
                self.c.run('sync')
            self.assertEqual(a.read(local / 'iloli-points140-rolling-index.json'), dict(original=True))

    def test_journal_is_durable_before_cursor_advances(self):
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory)
            source = Path(__file__).with_name('advance.py').read_bytes()
            sha = __import__('hashlib').sha256(source).hexdigest()
            (local / ('iloli-points140-advance-worker-' + sha[:12] + '.py')).write_bytes(source)
            a.atomic(local / 'deployment.json', dict(base=self.c.SERVER, worker_sha256=sha))
            remote = dict(ok=True, index=dict(first_run='first', children=[], active_run='first'),
                          states={}, manifests={}, scheduler_state={}, journal_cursor=123,
                          scheduler_cycles=[dict(receipt='cycle-123.json', events=[dict(kind='site_transport_failure')])])
            calls = []
            def save(path, value):
                calls.append(Path(path).name)
                a.atomic(path, value)
            with patch.object(self.c, 'LOCAL', local), patch.object(self.c, 'DEPLOYMENT', local / 'deployment.json'), \
                 patch.object(self.c.ctl, 'server_python', return_value=remote), \
                 patch.object(self.c.ctl, 'atomic', side_effect=save):
                result = self.c.run('sync')
            journal = Path(result['journal_file'])
            self.assertLess(calls.index(journal.name), calls.index('iloli-points140-advance-journal-cursor.json'))
            self.assertEqual(a.read(journal)[0]['events'][0]['kind'], 'site_transport_failure')
            self.assertEqual(a.read(local / 'iloli-points140-advance-journal-cursor.json')['cursor'], 123)

    def test_legacy_admit_is_rejected_before_local_inflight_is_written(self):
        legacy_path = Path(__file__).resolve().parents[2] / '.local' / 'iloli-points140-rolling-control.py'
        spec = importlib.util.spec_from_file_location('legacy_ownership_test', legacy_path)
        legacy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(legacy)
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory)
            a.atomic(local / 'iloli-points140-advance-deployment.json', dict(base=self.c.SERVER, config_sha256='a' * 64))
            with patch.object(legacy, 'LOCAL', local), patch.object(legacy.ctl, 'server_python', return_value=dict(enabled=True)):
                with self.assertRaisesRegex(AssertionError, 'server_scheduler_owns_admissions'):
                    legacy.execute(RUN, 'admit')
            self.assertFalse((local / (RUN + '-state.json')).exists())

    def test_cleanup_cannot_race_the_enabled_admission_scheduler(self):
        path = Path(__file__).resolve().parents[2] / '.local' / 'iloli-points140-cleanup-v2-control.py'
        spec = importlib.util.spec_from_file_location('cleanup_ownership_test', path)
        cleanup = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cleanup)
        with tempfile.TemporaryDirectory() as directory:
            local = Path(directory)
            a.atomic(local / 'iloli-points140-advance-deployment.json', dict(base=self.c.SERVER))
            with patch.object(cleanup, 'L', local), patch.object(cleanup.ctl, 'server_python', return_value=dict(allowed=False)):
                with self.assertRaisesRegex(AssertionError, 'planned_cleanup_maintenance'):
                    cleanup.execute('iloli-points140-cleanup-123-20261123', 'apply')
            self.assertFalse((local / 'iloli-points140-cleanup-123-20261123-state.json').exists())


if __name__ == '__main__':
    unittest.main()
