import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch

import test_advance as fixtures

a, worker, RUN = fixtures.a, fixtures.worker, fixtures.RUN


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + '.py'))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


r = load('rolling')
h = load('recover')


class CapacityTests(unittest.TestCase):
    def test_retirement_preserves_charges_and_only_excuses_one_missing_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            receipt = Path(directory) / 'retired.json'
            with patch.object(r, 'RETIREMENT_FILE', receipt):
                history = {r.RETIRED_HASH: r.RETIRED_TASK.copy()}
                rows = [dict(hash=str(i), amount_left=0, total_size=1, tags='') for i in range(101)]
                rows[0].update(tags='site:ilolicon,_retention_charged', progress=1)
                q = types.SimpleNamespace(get=lambda path, *args: rows if path == 'torrents/info' else
                                          dict(server_state=dict(free_space_on_disk=51*a.GIB)))
                m = types.SimpleNamespace(need=a.need, GIB=a.GIB, SIZE=20, HASH='new', event=lambda *a, **kw: None)
                manifest = dict(historical_tasks=history, historical_charged_bytes=17055840815, prior_rolling_hashes=[])
                with self.assertRaisesRegex(a.Refusal, 'history_identity_changed'):
                    r.rolling_snapshot(m, manifest, q, manifest)
                a.atomic(receipt, dict(r.RETIRED_TASK, infohash=r.RETIRED_HASH, status='retired'))
                snap = r.rolling_snapshot(m, manifest, q, manifest)
                self.assertEqual(snap['charged_history_bytes'], 17055840816)
                self.assertEqual(snap['iloli_incomplete_count'], 0)
                self.assertEqual(snap['historical_paused_count'], 0)
                with self.assertRaisesRegex(a.Refusal, 'retired_task_reappeared'):
                    r.retired_history(a.need, history, {r.RETIRED_HASH: {}})
                history['missing'] = dict(id='999', full_size_bytes=10, charged=True)
                with self.assertRaisesRegex(a.Refusal, 'history_identity_changed'):
                    r.rolling_snapshot(m, manifest, q, manifest)
                a.atomic(receipt, dict(r.RETIRED_TASK, infohash='wrong', status='retired'))
                with self.assertRaisesRegex(a.Refusal, 'retirement_receipt_changed'):
                    r.retired_history(a.need, history, {})

    def test_candidate_shortage_is_wait_but_reserve_breach_is_safety_failure(self):
        for available, size, reason in [(100, 101, 'candidate_capacity_wait'),
                                        (-1, 1, 'disk_safety_reserve')]:
            with self.subTest(reason=reason), self.assertRaisesRegex(a.Refusal, reason):
                a.candidate_capacity(dict(available_after_all_unfinished_and_50gib_bytes=available), size)
        a.candidate_capacity(dict(available_after_all_unfinished_and_50gib_bytes=100), 100)

    def test_capacity_wait_does_not_increment_transport_backoff_or_review_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            w.tick = lambda: a.candidate_capacity(dict(available_after_all_unfinished_and_50gib_bytes=3), 4)
            for _ in range(3):
                result = w.cycle()
                self.assertTrue(result['expected_wait'])
                self.assertFalse(w.state['requires_review'])
                self.assertEqual(w.state['site_failures'], 0)
                self.assertEqual(w.state['next_site_at'], 0)

    def test_preintent_capacity_race_does_not_consume_submission_attempts(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            w.binding = lambda run: (Path(directory), dict(requires_review=False, in_flight=None), None)
            w.checked = lambda *args: None
            w.invoke = lambda *args: dict(ok=False, started_at=1, events=[], failure_category='candidate_capacity_wait')
            w.tick = lambda: w.admit(RUN)
            for _ in range(3):
                self.assertTrue(w.cycle()['expected_wait'])
                self.assertIsNone(w.state['in_flight'])
                self.assertFalse(w.state['requires_review'])
                self.assertNotIn('definite_no_submission', w.state)

    def test_postintent_capacity_error_remains_ambiguous(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            child = dict(requires_review=True, in_flight=dict(stage='adding_paused'))
            w.binding = lambda run: (Path(directory), child, None)
            w.checked = lambda *args: None
            w.invoke = lambda *args: dict(ok=False, started_at=1, events=[], failure_category='candidate_capacity_wait')
            w.tick = lambda: w.admit(RUN)
            self.assertEqual(w.cycle()['failure_category'], 'submission_ambiguous_requires_review')
            self.assertTrue(w.state['requires_review'])
            self.assertIsNotNone(w.state['in_flight'])

    def test_baseline_breach_still_latches_review(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            w.tick = lambda: a.candidate_capacity(dict(available_after_all_unfinished_and_50gib_bytes=-1), 4)
            self.assertEqual(w.cycle()['failure_category'], 'disk_safety_reserve')
            self.assertTrue(w.state['requires_review'])

    def test_rolling_snapshot_reserves_all_clients_and_emits_numbers_before_wait(self):
        events = []
        qrows = [dict(hash=str(i), amount_left=0, total_size=1, tags='') for i in range(101)]
        qrows[0]['amount_left'] = 1  # Other site unfinished bytes count too.
        q = types.SimpleNamespace(get=lambda path, *args: qrows if path == 'torrents/info' else
                                 dict(server_state=dict(free_space_on_disk=50 * a.GIB + 101)))
        m = types.SimpleNamespace(need=a.need, GIB=a.GIB, SIZE=200, HASH='new',
                                  event=lambda kind, **kw: events.append(dict(kind=kind, **kw)))
        manifest = dict(historical_tasks={}, historical_charged_bytes=0, prior_rolling_hashes=[])
        state = dict(historical_tasks={}, historical_charged_bytes=0)
        with self.assertRaisesRegex(a.Refusal, 'candidate_capacity_wait'):
            r.rolling_snapshot(m, manifest, q, state, 101)
        self.assertEqual(events[-1]['available_bytes'], 100)
        self.assertEqual(events[-1]['global_unfinished_bytes'], 1)
        self.assertTrue(events[-1]['baseline_preserved'])
        self.assertFalse(events[-1]['candidate_fits'])

    def test_prepare_capacity_wait_keeps_historical_hold_and_gate_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = dict(historical_tasks={}, historical_charged_bytes=7)
            text = json.dumps(manifest)
            (root / 'manifest.json').write_text(text)
            state = dict(executor_sha256=r.SELF_SHA, manifest_sha256=__import__('hashlib').sha256(text.encode()).hexdigest(),
                         **manifest, requires_review=False, in_flight=None, lease_until=0,
                         safety_holds=[dict(at=1, reason='disk_safety_reserve')])
            a.atomic(root / 'state.json', state)
            def refused(mode):
                raise a.Refusal('candidate_capacity_wait')
            m = types.SimpleNamespace(SafeError=a.Refusal, need=a.need, BASE=root, STATE=root / 'state.json',
                                      RUN=RUN, EVENTS=[], main=refused, atomic=a.atomic,
                                      save=lambda s: a.atomic(root / 'state.json', s))
            with patch.object(r, 'load_core', return_value=m), patch.object(r, 'bind'):
                result = r.invoke(root / 'manifest.json', 'prepare')
            self.assertEqual(result['failure_category'], 'candidate_capacity_wait')
            self.assertEqual(a.read(root / 'state.json'), state)
            self.assertNotIn('authorized_safety_action', result)


class PendingTickTests(unittest.TestCase):
    setUp = fixtures.TickTests.setUp

    def test_space_recovery_admits_same_registered_candidate_without_six_hour_wait(self):
        self.child = dict(phase='ready', accepted=None)
        self.task = None
        self.w.context = lambda run: (self.rolling, self.m, dict(candidate=dict(full_size_bytes=100)), self.child)
        available = [99]
        self.rolling.rolling_snapshot = lambda *args: dict(iloli_incomplete_count=1,
            available_after_all_unfinished_and_50gib_bytes=available[0])
        self.w.admit = lambda run: self.calls.append(('admit', run)) or 'admitted'
        self.assertEqual(self.w.cycle()['failure_category'], 'candidate_capacity_wait')
        self.assertFalse(self.w.state['requires_review'])
        available[0] = 100
        self.assertEqual(self.w.tick(), 'admitted')
        self.assertEqual(self.calls[-1], ('admit', RUN))

    def test_busy_shared_writer_waits_before_any_admission_or_site_backoff(self):
        self.child = dict(phase='ready', accepted=None)
        self.task = None
        self.w.context = lambda run: (self.rolling, self.m, dict(candidate=dict(full_size_bytes=100)), self.child)
        self.rolling.rolling_snapshot = lambda *args: dict(iloli_incomplete_count=1,
            available_after_all_unfinished_and_50gib_bytes=100)
        def busy(*args, **kwargs):
            self.assertEqual(kwargs, {'wait': 90})
            raise a.Refusal('shared_client_lock_busy')
        self.m.lock = busy
        self.w.admit = lambda run: self.fail('admission started while writer busy')
        result = self.w.cycle()
        self.assertTrue(result['expected_wait'])
        self.assertFalse(self.w.state['requires_review'])
        self.assertEqual(self.w.state['site_failures'], 0)
        self.assertEqual(self.w.state['next_site_at'], 0)


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.supervisor = dict(requires_review=True, in_flight=None,
                               review_events=[dict(reason=x) for x in ['disk_safety_reserve', 'scheduler_review_gate']])
        self.child = dict(phase='ready', accepted=None, requires_review=False, in_flight=None,
                          executor_sha256=h.OLD_EXECUTOR, executor_path='/sample/executor-old.py',
                          manifest_sha256=h.MANIFEST, historical_tasks={}, historical_charged_bytes=42,
                          lease_until=0, safety_holds=[dict(reason='disk_safety_reserve', at=1)])
        self.manifest = dict(candidate=h.CANDIDATE, historical_tasks={}, historical_charged_bytes=42)
        self.cycles = [dict(events=[dict(kind='executor_result', mode='prepare',
                                        result=dict(failure_category='disk_safety_reserve'))])]

    def test_only_proven_unsubmitted_capacity_incident_can_be_handed_off(self):
        h.audit(self.supervisor, self.child, self.manifest, self.cycles)
        for mutation in ['add', 'admit', 'unexpected_review', 'inflight', 'accepted', 'manifest']:
            s, c, m, cycles = copy.deepcopy((self.supervisor, self.child, self.manifest, self.cycles))
            if mutation == 'add': cycles[0]['events'].append(dict(nested=dict(kind='add_request_sending')))
            if mutation == 'admit': cycles[0]['events'].append(dict(kind='executor_result', mode='admit'))
            if mutation == 'unexpected_review': s['review_events'].append(dict(reason='ambiguous'))
            if mutation == 'inflight': c['in_flight'] = dict(stage='adding')
            if mutation == 'accepted': c['accepted'] = h.CANDIDATE
            if mutation == 'manifest': m['historical_charged_bytes'] = 0
            with self.subTest(mutation=mutation), self.assertRaises(h.Rejected):
                h.audit(s, c, m, cycles)

    def test_migration_preserves_every_budget_gate_attempt_and_historical_hold(self):
        self.child['local_attempts'] = [dict(at=2)]
        before = copy.deepcopy(self.child)
        after = h.migrated(before, 'a' * 64, '/review.json', 3)
        for key, value in before.items():
            if key not in {'executor_sha256', 'executor_path'}:
                self.assertEqual(after[key], value)
        self.assertEqual(after['execution_reviews'][0]['previous_executor_sha256'], h.OLD_EXECUTOR)
        self.assertEqual(before, self.child)

    def test_new_worker_refuses_changed_predecessor_or_running_old_timer(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            w.gates = types.MethodType(a.Worker.gates, w)
            w.config['reviewed_predecessor'] = dict(base='/old', unit='old', proof_path='/proof',
                                                   proof_sha256='proof-sha', terminal_state_sha256='state-sha')
            with patch.object(a, 'digest', return_value='changed'):
                with self.assertRaisesRegex(a.Refusal, 'reviewed_predecessor_changed'):
                    w.gates()

    def test_healthy_retired_version_is_also_pinned(self):
        with tempfile.TemporaryDirectory() as directory:
            w = worker(directory)
            w.gates = types.MethodType(a.Worker.gates, w)
            w.config.update(reviewed_predecessor=dict(base='/old', unit='old', proof_path='/proof',
                             proof_sha256='proof-sha', terminal_state_sha256='state-sha'),
                retired_healthy_predecessors=[dict(base='/retired', unit='retired', proof_path='/proof2',
                             proof_sha256='proof2-sha', terminal_state_sha256='state2-sha')])
            with patch.object(a, 'digest', side_effect=['proof-sha', 'state-sha', 'changed']), \
                 patch.object(a.subprocess, 'run', return_value=types.SimpleNamespace(stdout='inactive\n')):
                with self.assertRaisesRegex(a.Refusal, 'reviewed_predecessor_changed'):
                    w.gates()
            with patch.object(a, 'digest', side_effect=['proof-sha', 'state-sha']), \
                 patch.object(a.subprocess, 'run', return_value=types.SimpleNamespace(stdout='active\n')):
                with self.assertRaisesRegex(a.Refusal, 'previous_scheduler_still_active'):
                    w.gates()
