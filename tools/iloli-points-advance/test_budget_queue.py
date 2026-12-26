import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import test_advance as fixtures

a = fixtures.a


class BudgetQueueTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.w = fixtures.worker(directory.name)
        self.w.config['budget_queue'] = True
        self.state = dict(accepted=None, phase='ready', requires_review=False, in_flight=None)
        self.snapshot = {'available_after_all_unfinished_and_50gib_bytes': 20}
        self.m = Mock(SafeError=a.Refusal, EVENTS=[])
        self.rolling = Mock()
        self.rolling.rolling_snapshot.return_value = self.snapshot
        self.manifest = {'candidate': {'id': '123', 'full_size_bytes': 10}}
        self.w.context = Mock(return_value=(self.rolling, self.m, self.manifest, self.state))
        self.w.binding = Mock(return_value=(Path(directory.name), self.state, None))
        self.w.register = Mock()
        self.w.discover = Mock(return_value=('candidate', 'row', 'account'))
        self.w.admit = Mock()

    def test_downloading_parent_accepts_more_work(self):
        self.state.update(accepted={'id': '123'}, phase='downloading')
        self.assertEqual(self.w.budget_step(), 'registered')
        self.w.register.assert_called_once()

    def test_large_or_unavailable_candidate_yields_to_other_candidates(self):
        self.snapshot['available_after_all_unfinished_and_50gib_bytes'] = 9
        self.assertEqual(self.w.budget_step(), 'registered')
        self.w.admit.assert_not_called()
        self.assertEqual(self.w.state['deferred'][fixtures.RUN]['id'], '123')

    def test_candidate_failure_defers_only_unsubmitted_task(self):
        self.w.admit.side_effect = a.Refusal('candidate_source_changed')
        self.assertEqual(self.w.budget_step(), 'registered')
        self.assertFalse(self.w.state['requires_review'])
        self.w.state.clear()
        self.w.state['in_flight'] = {'kind': 'admit'}
        with self.assertRaises(a.Refusal):
            self.w.budget_step()
        self.assertNotIn('deferred', self.w.state)

    def test_three_admissions_can_share_one_cycle(self):
        self.w.maintain_downloads = Mock()
        self.w.budget_step = Mock(side_effect=['admitted'] * 3 + ['no_fitting_candidate_or_target_rate'])
        self.assertEqual(self.w.tick(), 'no_fitting_candidate_or_target_rate')
        self.assertEqual(self.w.budget_step.call_count, 4)

    def test_repeated_proven_network_failure_does_not_latch_queue(self):
        self.w.checked = Mock()
        self.w.invoke = Mock(return_value=dict(ok=False, started_at=1, events=[], failure_category='site_transport'))
        for _ in range(3):
            with self.assertRaisesRegex(a.Refusal, 'site_transport'):
                a.Worker.admit(self.w, fixtures.RUN)
        self.assertFalse(self.w.state['requires_review'])
        self.assertIsNone(self.w.state['in_flight'])

class SharedBudgetTests(unittest.TestCase):
    def test_three_unfinished_reserve_all_remaining_and_historical_charge(self):
        import re
        from types import SimpleNamespace
        from unittest.mock import patch
        from urllib.parse import urlparse
        from test_capacity import r
        size = 10 * a.GIB
        history = {'old': dict(id='123', full_size_bytes=size, charged=True)}
        tags = 'site:ilolicon,_retention,nodel,_private,_retention_charged'
        rows = [dict(hash=str(i), total_size=size, amount_left=0, tags='', progress=1) for i in range(105)]
        for i in range(3):
            rows[i].update(amount_left=size // 2, progress=.5, tags=tags, size=size)
        rows[0].update(hash='old', name='__meta.id_123', state='stalledDL')
        snapshot = dict(historical_tasks=history, historical_charged_bytes=size,
                        prior_rolling_hashes=['old'], safety=dict(max_iloli_unfinished=None))
        def query(path, *args):
            if path == 'torrents/info':
                return rows
            if path == 'torrents/trackers':
                return [dict(url='https://a.x-anime.cc/announce', status=3, msg='')]
            return dict(server_state=dict(free_space_on_disk=80*a.GIB))
        m = SimpleNamespace(need=a.need, GIB=a.GIB, FIELDS=[], PAUSED=[], re=re, urlparse=urlparse,
                            SIZE=size, HASH='new', event=lambda *a, **kw: None)
        with patch.object(r, 'retired_history', return_value=0):
            out = r.rolling_snapshot(m, snapshot, SimpleNamespace(get=query), snapshot, size)
        self.assertEqual(out['charged_history_bytes'], 3*size)
        self.assertEqual(out['available_after_all_unfinished_and_50gib_bytes'], 15*a.GIB)
        self.assertEqual(out['iloli_incomplete_count'], 3)

class SafetyHoldQueueTests(unittest.TestCase):
    def test_accepted_guard_hold_does_not_block_other_queue_entries(self):
        w = fixtures.worker(tempfile.mkdtemp())
        w.config['budget_queue'] = True
        w.state['requires_review'] = False
        w.index['children'] = [fixtures.RUN]
        w.binding = lambda run: (Path(w.base), {'accepted': {'id': '1'}, 'requires_review': False, 'in_flight': None}, None)
        w.gates()
