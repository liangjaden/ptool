#!/usr/bin/env python3
"""Server-side Iloli admission scheduler around immutable, guarded executors.

No credentials or raw pages are persisted. This program never implements client
mutations: admission and safety stops remain in the pinned per-task executors.
"""
import contextlib
import datetime as dt
import fcntl
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time

ROOT = Path('/home/workplace/ptool-trials')
BASE = ROOT / 'iloli-points140-advance-20261201-v9'
CORE_SHA = '7e5e25d6e64ca5546e8a32c5e4fe3ec09cfa0adc39e4cbbf6d8f7e75cdd3ec9d'
ROLLING_SHA = '2d623709acd7657e7334ca70772e8cf5f0e34da6fe234f9234b4aba55b659ce2'
PARSER_SHA = 'f5c7f122111f213f166594f3fa1f1ffe19dc1f52ee10f7ce70c5fe277b327dc2'
RUN_RE = r'iloli-points140-step\d{3,}-\d{8}'
GIB = 2 ** 30
SAFETY = dict(ratio_strictly_above=15, real_download_reserve_gib=100,
              unposted_buffer_gib=100, all_client_disk_reserve_gib=50,
              rounding_buffer_gib=16, max_iloli_unfinished=2,
              new_charged_multiplier=2)
TRANSIENT = {'site_curl_transport', 'site_transport', 'qb_transport',
             'previous_new_sample_tracker_unconfirmed', 'shared_client_lock_busy',
             'candidate_coverage_or_duplicate', 'candidate_source_changed',
             'candidate_manifest_source_changed', 'account_stale', 'incomplete_slot_limit'}
TRANSIENT.add('discovery_time_budget')
TRANSIENT.add('cleanup_pending')
TRANSIENT.add('candidate_capacity_wait')
CLIENT_WAIT = {'previous_new_sample_tracker_unconfirmed', 'candidate_capacity_wait',
               'incomplete_slot_limit', 'cleanup_pending', 'shared_client_lock_busy'}

# Only a verified pre-submission failure can move a candidate out of the way.
CANDIDATE_WAIT = {'candidate_capacity_wait', 'candidate_charged_room', 'incomplete_slot_limit',
                  'candidate_source_changed', 'candidate_manifest_source_changed',
                  'candidate_coverage_or_duplicate', 'candidate_not_featured',
                  'candidate_unsafe_badge', 'candidate_neutral', 'charged_state_unverified',
                  'candidate_already_active', 'candidate_already_on_client', 'candidate_list_size_changed'}
TRANSIENT.update(CANDIDATE_WAIT)


class Refusal(Exception):
    pass


def need(value, reason):
    if not value:
        raise Refusal(reason)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def atomic(path, value):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    pending = path.with_name(path.name + '.pending')
    fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w') as f:
        json.dump(value, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(pending, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def immutable(path, data):
    path = Path(path)
    if path.exists():
        need(path.read_bytes() == data, 'immutable_file_changed')
        return
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextlib.contextmanager
def exclusive(base):
    with (base / 'control.lock').open('a+') as f:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def resource_limit(account, snapshot):
    """Strict >15, full historical commitments, every client's remaining bytes."""
    denominator = (account['downloaded_bytes'] + 216 * GIB +
                   snapshot['charged_history_bytes'] + snapshot['iloli_unfinished_bytes'])
    need(account['downloaded_bytes'] > 0 and
         account['uploaded_bytes'] / account['downloaded_bytes'] > 15 and
         account['uploaded_bytes'] > 15 * denominator, 'ratio_safety_baseline')
    charged_room = max(0, (account['uploaded_bytes'] - 15 * denominator - 1) // 30)
    return min(snapshot['available_after_all_unfinished_and_50gib_bytes'],
               charged_room, 27 * GIB - 1)


def candidate_capacity(snapshot, full_size):
    available = snapshot['available_after_all_unfinished_and_50gib_bytes']
    need(type(available) is int and type(full_size) is int and full_size > 0,
         'capacity_evidence_invalid')
    need(available >= 0, 'disk_safety_reserve')
    need(available >= full_size, 'candidate_capacity_wait')


def clear_gate(state):
    return (state.get('requires_review') is False and state.get('in_flight') is None
            and state.get('local_in_flight') is None)


def next_run(children, now):
    number = max(int(re.fullmatch(RUN_RE, r)[0].split('-step')[1].split('-')[0])
                 for r in children) + 1
    date = dt.datetime.fromtimestamp(now, dt.timezone(dt.timedelta(hours=8)))
    return 'iloli-points140-step%03d-%s' % (number, date.strftime('%Y%m%d'))


class Worker:
    def __init__(self, base=BASE):
        self.base = Path(base)
        self.config = read(self.base / 'config.json')
        self.state = read(self.base / 'state.json')
        self.index = read(self.base / 'index.json')
        self.events = []
        self.now = int(time.time())

    def save(self):
        atomic(self.base / 'state.json', self.state)

    def event(self, kind, **values):
        self.events.append(dict(at=int(time.time()), kind=kind, **values))

    def binding(self, run):
        need(run == self.config['first_run'] or re.fullmatch(RUN_RE, run), 'run_scope')
        binding = self.index['bindings'][run]
        base = ROOT / run
        state = read(base / 'state.json')
        path = Path(state['executor_path'])
        expected = CORE_SHA if run == self.config['first_run'] else binding['executor_sha256']
        need(path == base / ('executor-' + expected[:12] + '.py') and
             state['executor_sha256'] == expected and digest(path) == expected,
             'executor_binding_changed')
        if binding.get('accepted'):
            need(state.get('accepted') == binding['accepted'], 'accepted_history_changed')
        if run != self.config['first_run']:
            need(state['manifest_sha256'] == binding['manifest_sha256'] ==
                 digest(base / 'manifest.json'), 'manifest_binding_changed')
        return base, state, path

    def gates(self):
        need(clear_gate(self.state), 'scheduler_review_gate')
        predecessors = ([self.config['reviewed_predecessor']] if self.config.get('reviewed_predecessor') else [])
        predecessors.extend(self.config.get('retired_healthy_predecessors', []))
        if self.config.get('retirement_predecessor'):
            predecessors.append(self.config['retirement_predecessor'])
        for predecessor in predecessors:
            need(digest(predecessor['proof_path']) == predecessor['proof_sha256'] and
                 digest(Path(predecessor['base']) / 'state.json') == predecessor['terminal_state_sha256'],
                 'reviewed_predecessor_changed')
            need(subprocess.run(['systemctl', 'is-active', predecessor['unit'] + '.timer'],
                                capture_output=True, text=True, timeout=10).stdout.strip() == 'inactive',
                 'previous_scheduler_still_active')
        need(digest(self.config['core_path']) == CORE_SHA and
             digest(self.config['rolling_path']) == ROLLING_SHA and
             digest(self.config['metadata_path']) == PARSER_SHA, 'template_binding_changed')
        for name, expected in self.config['cleanup_states'].items():
            need(digest(name) == expected, 'cleanup_terminal_changed')
        for directory in ROOT.glob('iloli-points140-cleanup-*-*'):
            if not re.fullmatch(r'iloli-points140-cleanup-[1-9]\d*-\d{8}', directory.name):
                continue
            if not (directory / 'state.json').exists():
                raise Refusal('cleanup_pending')
            cleanup = read(directory / 'state.json')
            need(clear_gate(cleanup), 'cleanup_review_or_submission_gate')
            need(cleanup['phase'] == 'completed', 'cleanup_pending')
        for run in [self.config['first_run']] + self.index['children']:
            base, state, _ = self.binding(run)
            # A safety hold on an already accepted task is a durable stop
            # decision owned by its guard. It must not block unrelated queue
            # entries. Unaccepted children and review/in-flight states still
            # remain global gates.
            hold_allowed = (state.get('accepted') and state.get('requires_review')
                            and state.get('in_flight') is None
                            and (base / 'safety-hold.json').exists())
            need(clear_gate(state) or hold_allowed, 'child_review_or_safety_hold')
            if self.config.get('budget_queue'):
                if not state.get('accepted'):
                    need(state['phase'] == 'ready' and (run == self.index['active_run'] or
                         run in self.state.get('deferred', {})), 'unaccounted_candidate')
            elif run != self.index['active_run']:
                need(state.get('accepted') and state['phase'] == 'completed_observing',
                     'prior_child_not_complete')

    def context(self, run):
        base, state, path = self.binding(run)
        rolling = load_module('scheduler_rolling', path)
        manifest = read(base / 'manifest.json')
        if state.get('accepted'):
            need(all(state['accepted'].get(k) == v for k, v in manifest['candidate'].items()),
                 'accepted_identity_changed')
        m = rolling.load_core()
        rolling.bind(m, manifest, base / 'manifest.json')
        return rolling, m, manifest, state

    def invoke(self, run, mode):
        base, state, path = self.binding(run)
        args = ['/usr/bin/python3', str(path)]
        if run != self.config['first_run']:
            args.append(str(base / 'manifest.json'))
        args.append(mode)
        try:
            proc = subprocess.run(args, capture_output=True, text=True, timeout=510)
            result = json.loads(proc.stdout)
            need(type(result.get('ok')) is bool and result.get('operation') == mode and
                 result.get('run_id') == run, 'executor_result_invalid')
        except (subprocess.TimeoutExpired, ValueError):
            raise Refusal('executor_response_ambiguous') from None
        self.event('executor_result', run=run, mode=mode, result=result)
        return result

    def checked(self, run, mode):
        result = self.invoke(run, mode)
        if not result['ok']:
            raise Refusal(result.get('failure_category', 'executor_failure_unknown'))
        return result

    def catalog(self, m, site, limit, excluded):
        found = {}
        # Fixed two bounded queries; transport failures never expand coverage.
        for minimum in [3, 2]:
            need(time.monotonic() < self.discovery_deadline, 'discovery_time_budget')
            path = ('torrents.php?cat405=1&tag_id=25,-21,-17,-11&spstate=0&incldead=1&'
                    'seeders_begin=%d&seeders_end=5&sort=7&type=asc&page=0') % minimum
            dom = site.request(path)
            tables = dom.select('table.torrents')
            m.need(len(tables) == 1, 'catalog_structure')
            for tr in tables[0].select(':scope > tr,:scope > tbody > tr'):
                ids = {m.parse_qs(m.urlparse(a['href']).query).get('id', [''])[0]
                       for a in tr.select('a[href]')
                       if m.urlparse(a['href']).path.endswith('details.php')}
                if len(ids) != 1 or not re.fullmatch(r'[1-9]\d*', next(iter(ids))):
                    continue
                ident = next(iter(ids))
                if ident in excluded:
                    continue
                cells = tr.find_all('td', recursive=False)
                sizes = [(i, m.size(c.get_text(' ', strip=True)))
                         for i, c in enumerate(cells)
                         if re.fullmatch(r'[\d,.]+\s*[KMGTPE]?i?B',
                                         c.get_text(' ', strip=True), re.I)]
                if len(sizes) != 1 or not 0 < sizes[0][1] <= limit:
                    continue
                timestamps = {x.get('title') for x in tr.select('[title]')
                              if re.fullmatch(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d',
                                              x.get('title', ''))}
                if len(timestamps) != 1:
                    continue
                published = dt.datetime.strptime(next(iter(timestamps)), '%Y-%m-%d %H:%M:%S')
                age = self.now - published.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp()
                if age < 7 * 86400:
                    continue
                old_ident, old_size, request = m.IDENT, m.SIZE, site.request
                m.IDENT, m.SIZE = ident, sizes[0][1]
                site.request = lambda *a, **kw: dom
                try:
                    row = site.candidate()
                    m.need(row['seeders'] >= minimum, 'candidate_source_changed')
                    n = row['seeders'] + 1  # Include our future seeding peer.
                    row.update(catalog_min_seeders=minimum,
                               leechers=int(m.number(cells[sizes[0][0] + 2].get_text())),
                               age_days=age / 86400,
                               model_a=row['listed_bytes'] / GIB * 1.7 *
                               math.exp(-.35 * (-3 + math.sqrt(9 + 8 * n)) / 2))
                    found[ident] = row
                except m.SafeError:
                    pass
                finally:
                    m.IDENT, m.SIZE, site.request = old_ident, old_size, request
        self.event('catalog_comparison', rows=list(found.values()), pages=2)
        return sorted(found.values(), key=lambda r: r['model_a'], reverse=True)

    def discover(self, run, m, manifest, state, q, snapshot):
        self.discovery_deadline = time.monotonic() + 180
        self.state['discovery_result'] = 'no_fitting_candidate'
        # Discovery compares both fixed scopes, independently of the parent's
        # manifest-specific minimum. Admission still uses the bound subclass.
        site = m.Site.__mro__[1](m.cfg())
        account = site.account()
        m.budget(account, snapshot)
        self.event('discovery_account', account=account, snapshot=snapshot)
        if account['base_points_per_hour'] >= 140:
            self.state['target_rate_observed'] = account
            self.state['discovery_result'] = 'target_rate_observed'
            return None
        limit = resource_limit(account, snapshot)
        if limit <= 0:
            return None
        excluded = {x['id'] for x in manifest['historical_tasks'].values()}
        if state.get('accepted'):
            excluded.add(state['accepted']['id'])
        if self.config.get('budget_queue'):
            excluded.update(item['id'] for item in self.state.get('deferred', {}).values()
                            if item['until'] > self.now)
            skipped = self.state.get('metadata_cooldown', {})
            self.state['metadata_cooldown'] = {ident: until for ident, until in skipped.items()
                                               if until > self.now}
            excluded.update(self.state['metadata_cooldown'])
            for torrent in q.get('torrents/info'):
                if 'site:ilolicon' in torrent.get('tags', '').replace(' ', '').split(','):
                    excluded.update(re.findall(r'(?:__meta\.|\.)id_(\d+)(?=\.|$)', torrent['name']))
        candidates = self.catalog(m, site, limit, excluded)
        if self.config.get('budget_queue'):
            # Spread the available bytes over several viable swarms. A large
            # candidate remains eligible when there are no smaller alternatives.
            slice_bytes = max(GIB, limit // 4)
            candidates.sort(key=lambda row: (row['listed_bytes'] > slice_bytes,
                            -round(row['model_a'] * GIB / row['listed_bytes'], 6), -row['model_a']))
        parser = load_module('scheduler_metadata', self.config['metadata_path'])
        original = (m.IDENT, m.HASH, m.SIZE)
        try:
            # Bound private metadata work too. Duplicate rows are retained as evidence.
            for row in candidates[:3]:
                need(time.monotonic() < self.discovery_deadline, 'discovery_time_budget')
                m.IDENT = row['id']
                m.need(not any(site.c.get(k) for k in ['useCuhash', 'usePasskey', 'useDigitHash']),
                       'metadata_risk_flags')
                path = site.c.get('torrentDownloadUrl')
                path = (path.replace('{id}', m.IDENT).lstrip('/') if path else
                        'download.php?https=1&&id=' + m.IDENT +
                        ('' if site.c.get('nexusphpNoLetDown') else '&letdown=1'))
                m.need(m.parse_qs(m.urlparse(path).query).get('id') == [m.IDENT], 'metadata_id')
                try:
                    identity = parser.decode(site.request(path, raw=True))
                except m.SafeError as exc:
                    if self.config.get('budget_queue') and str(exc) in {'site_transport', 'site_curl_transport'}:
                        self.state['metadata_cooldown'][m.IDENT] = self.now + 1800
                        self.save()
                    raise
                rows = q.get('torrents/info')
                m.need(isinstance(rows, list) and len(rows) > 100, 'client_coverage')
                duplicate = any(t['hash'] == identity['hash'] for t in rows)
                self.event('candidate_metadata', id=m.IDENT, **identity, duplicate=duplicate)
                if duplicate or not 0 < identity['full_size_bytes'] <= limit:
                    if self.config.get('budget_queue'):
                        self.state['metadata_cooldown'][m.IDENT] = self.now + 1800
                    continue
                return dict(id=m.IDENT, charged=True, **identity), row, account
        finally:
            m.IDENT, m.HASH, m.SIZE = original
            self.events.extend(m.EVENTS)
            m.EVENTS.clear()
        return None

    def register(self, parent, manifest, state, snapshot, candidate, row, account):
        run = next_run(self.index['children'], self.now)
        need(re.fullmatch(r'iloli-points140-step\d{3}-\d{8}', run), 'run_number_limit')
        base = ROOT / run
        need(not base.exists(), 'registration_directory_exists')
        tasks = dict(manifest['historical_tasks'])
        accepted = state['accepted']
        prior = list(manifest['prior_rolling_hashes'])
        parent_bytes = 0
        if accepted:
            tasks[accepted['hash']] = {k: accepted[k] for k in ['id', 'full_size_bytes', 'charged']}
            prior.append(accepted['hash'])
            parent_bytes = accepted['full_size_bytes']
        history = max(snapshot['charged_history_bytes'],
                      manifest['historical_charged_bytes'] + parent_bytes,
                      sum(x['full_size_bytes'] for x in tasks.values() if x['charged']))
        rolling = load_module('registration_schema', self.config['rolling_path'])
        minimum = max([state.get('minimum_rank', manifest['minimum_rank']), account['rank']],
                      key=rolling.RANKS.index)
        child = dict(manifest, run_id=run, created_at=self.now, candidate=candidate,
                     historical_tasks=tasks, historical_charged_bytes=history,
                     prior_rolling_hashes=prior,
                     minimum_rank=minimum, parent_server_state=str(ROOT / parent / 'state.json'),
                     parent_state_sha256=digest(ROOT / parent / 'state.json'),
                     parent_accepted=accepted, catalog_min_seeders=row['catalog_min_seeders'],
                     planning_evidence=dict(scheduler_receipt=self.receipt_name),
                     rationale='bounded mature ordinary-charged featured model comparison; exact hash absent; no speed/upload guarantee')
        if self.config.get('budget_queue'):
            child['safety'] = dict(manifest['safety'], max_iloli_unfinished=None)
        rolling.validate_manifest(child)
        self.state['in_flight'] = dict(kind='register', run=run, at=self.now)
        self.save()
        base.mkdir(mode=0o700)
        immutable(base / 'manifest.json', (json.dumps(child, ensure_ascii=False, indent=2) + '\n').encode())
        immutable(base / ('executor-' + ROLLING_SHA[:12] + '.py'), Path(self.config['rolling_path']).read_bytes())
        immutable(base / 'metadata.py', Path(self.config['metadata_path']).read_bytes())
        child_state = dict(run_id=run, executor_sha256=ROLLING_SHA,
                           executor_path=str(base / ('executor-' + ROLLING_SHA[:12] + '.py')),
                           manifest_sha256=digest(base / 'manifest.json'), phase='ready',
                           requires_review=False, in_flight=None, accepted=None, created_at=self.now,
                           minimum_rank=minimum, historical_tasks=tasks, historical_charged_bytes=history)
        atomic(base / 'state.json', child_state)
        self.index['children'].append(run)
        self.index['active_run'] = run
        self.index['bindings'][run] = dict(executor_sha256=ROLLING_SHA,
                                           manifest_sha256=child_state['manifest_sha256'])
        atomic(self.base / 'index.json', self.index)
        self.state['in_flight'] = None
        self.save()
        self.event('child_registered', run=run, candidate=candidate)
        return run

    def admit(self, run):
        self.gates()
        self.checked(run, 'prepare')
        self.gates()  # Refresh parent/cleanup holds after potentially slow site reads.
        self.state['in_flight'] = dict(kind='admit', run=run, at=int(time.time()))
        self.save()  # Survives supervisor/process failure before or during submission.
        result = self.invoke(run, 'admit')
        _, child, _ = self.binding(run)
        sending = any(e.get('kind') == 'add_request_sending' for e in result.get('events', []))
        if result['ok']:
            need(child.get('accepted') and clear_gate(child), 'accepted_state_unconfirmed')
            self.state['in_flight'] = None
            self.state['site_failures'] = 0
            self.state['next_site_at'] = 0
            self.index['bindings'][run]['accepted'] = child['accepted']
            atomic(self.base / 'index.json', self.index)
            self.save()
            self.checked(run, 'guard')
            # Admission success is durable even if optional observation now fails.
            self.checked(run, 'observe')
            self.state['last_account_check_at'] = int(time.time())
            return 'admitted'
        definite = (result.get('started_at') and not sending and clear_gate(child) and
                    result.get('failure_category') in TRANSIENT)
        if definite:
            if result['failure_category'] in {'candidate_capacity_wait', 'incomplete_slot_limit'}:
                # A concurrent client change before the child persisted intent is
                # a capacity wait, not a submitted attempt. Never relax child gates.
                self.state['in_flight'] = None
                self.save()
                raise Refusal(result['failure_category'])
            attempts = self.state.setdefault('definite_no_submission', [])
            attempts.append(dict(run=run, at=int(time.time()), failure_category=result['failure_category']))
            self.state['in_flight'] = None
            if self.config.get('budget_queue'):
                self.save()
                raise Refusal(result['failure_category'])
            if sum(a['run'] == run for a in attempts) >= 2:
                raise Refusal('admission_attempts_need_review')
            self.state['next_site_at'] = int(time.time()) + 1800
            self.save()
            raise Refusal(result['failure_category'])
        raise Refusal('submission_ambiguous_requires_review')

    def defer(self, run, ident, reason):
        previous = self.state.setdefault('deferred', {})
        previous[run] = dict(id=ident, reason=reason, until=int(time.time()) + 1800)
        self.event('candidate_deferred', run=run, **previous[run])
        self.save()

    def maintain_downloads(self):
        for run in self.index['children']:
            _, state, _ = self.binding(run)
            if not state.get('accepted') or state['phase'] == 'completed_observing':
                continue
            _, m, _, _ = self.context(run)
            try:
                task = m.QB(m.cfg()).one()
                status = m.task(task)
                if status == 'paused':
                    self.event('paused_candidate_reserved', run=run)
                    continue
                if status == 'complete' or state.get('lease_until', 0) <= time.time() + 4 * 3600:
                    self.checked(run, 'observe')
                elif self.now - task['added_on'] >= 72 * 3600:
                    self.state.setdefault('download_timeouts', {}).setdefault(
                        run, dict(run=run, deadline=task['added_on'] + 72 * 3600))
            except m.SafeError as exc:
                raise Refusal(str(exc)) from None

    def budget_step(self):
        self.gates()
        run = self.index['active_run']
        rolling, m, manifest, state = self.context(run)
        try:
            q = m.QB(m.cfg())
            snapshot = rolling.rolling_snapshot(m, manifest, q, state)
            if not state.get('accepted') and run not in self.state.get('deferred', {}):
                try:
                    candidate_capacity(snapshot, manifest['candidate']['full_size_bytes'])
                    return self.admit(run)
                except Refusal as error:
                    reason = str(error)
                    # admit() has already persisted any ambiguous attempt.
                    if self.state.get('in_flight') or reason not in CANDIDATE_WAIT | {
                            'site_transport', 'site_curl_transport', 'shared_client_lock_busy'}:
                        raise
                    _, checked_state, _ = self.binding(run)
                    need(clear_gate(checked_state) and not checked_state.get('accepted'),
                         'candidate_deferral_unconfirmed')
                    self.defer(run, manifest['candidate']['id'], reason)
                    if reason in {'site_transport', 'site_curl_transport', 'shared_client_lock_busy'}:
                        raise
            chosen = self.discover(run, m, manifest, state, q, snapshot)
            if chosen is None:
                delay = 14400 if self.state.get('discovery_result') == 'target_rate_observed' else 240
                self.state['next_site_at'] = int(time.time()) + delay
                return 'no_fitting_candidate_or_target_rate'
            self.register(run, manifest, state, snapshot, *chosen)
            return 'registered'
        except m.SafeError as exc:
            raise Refusal(str(exc)) from None
        finally:
            self.events.extend(m.EVENTS)

    def fill_budget(self):
        self.gates()
        self.maintain_downloads()
        if self.now < self.state.get('next_site_at', 0):
            return 'site_backoff'
        # A bounded cycle releases the supervisor lock for audits. The next
        # timer continues from the durable index regardless of transfer progress.
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            self.now = int(time.time())
            result = self.budget_step()
            if result not in ('registered', 'admitted'):
                return result
            self.event('queue_progress', run=self.index['active_run'], result=result)
        return 'budget_queue_continues'

    def tick(self):
        if self.config.get('budget_queue'):
            return self.fill_budget()
        self.gates()
        run = self.index['active_run']
        guard = self.checked(run, 'guard')
        need(not guard.get('safety_hold_active'), 'guard_safety_hold')
        rolling, m, manifest, state = self.context(run)
        try:
            q = m.QB(m.cfg())
            task = q.one()
            if state.get('accepted'):
                task_state = m.task(task)
                self.event('active_task', run=run, task=m.safe_task(task),
                           client_added_at=task.get('added_on'), completion_at=task.get('completion_on'))
                if task_state == 'paused':
                    raise Refusal('paused_task_requires_review')
                if task_state == 'incomplete':
                    added = task.get('added_on')
                    m.need(type(added) is int and added > 0, 'download_start_evidence_missing')
                    if self.now - added >= 72 * 3600:
                        timeouts = self.state.setdefault('download_timeouts', {})
                        if run not in timeouts:
                            timeouts[run] = dict(run=run, deadline=added + 72 * 3600)
                            self.state.setdefault('download_timeout', timeouts[run])
                            self.event('download_timeout', run=run, deadline=added + 72 * 3600)
                    if self.now < self.state.get('next_site_at', 0):
                        return 'site_backoff_downloading'
                    if self.now - self.state.get('last_account_check_at', 0) >= 4 * 3600:
                        rolling.rolling_snapshot(m, manifest, q, state)
                        self.checked(run, 'observe')
                        self.state['last_account_check_at'] = int(time.time())
                    return 'downloading'
            else:
                need(task is None and state['phase'] == 'ready', 'unaccepted_hash_or_phase_changed')
            # Cheap full-client/tracker gates on each two-minute tick. No site reads
            # while a prior sample is announcing or a different unfinished task exists.
            snapshot = rolling.rolling_snapshot(m, manifest, q, state)
            need(snapshot['iloli_incomplete_count'] == snapshot.get('historical_paused_count', 1), 'incomplete_slot_limit')
            if state.get('accepted'):
                trackers = q.get('torrents/trackers', {'hash': m.HASH})
                need(any(m.urlparse(t.get('url', '')).hostname == 'a.x-anime.cc' and
                         t.get('status') == 2 and not t.get('msg') for t in trackers),
                     'previous_new_sample_tracker_unconfirmed')
            if self.now < self.state.get('next_site_at', 0):
                return 'site_backoff'
            # Probe before slow site reads. Actual mutations still acquire this
            # same lock again inside the frozen core and revalidate everything.
            with m.lock('/root/.config/ptool/client-local.lock', wait=90):
                pass
            if not state.get('accepted'):
                self.event('pending_candidate_capacity', run=run,
                           available_bytes=snapshot['available_after_all_unfinished_and_50gib_bytes'],
                           required_bytes=manifest['candidate']['full_size_bytes'])
                candidate_capacity(snapshot, manifest['candidate']['full_size_bytes'])
                return self.admit(run)
            self.checked(run, 'observe')  # Formal completed phase, fresh account/space.
            state = read(ROOT / run / 'state.json')
            snapshot = state['observations'][-1]['snapshot']
            chosen = self.discover(run, m, manifest, state, q, snapshot)
            if chosen is None:
                delay = 4 * 3600 if self.state.get('discovery_result') == 'target_rate_observed' else 240
                self.state['next_site_at'] = int(time.time()) + delay
                return 'no_fitting_candidate_or_target_rate'
            child = self.register(run, manifest, state, snapshot, *chosen)
            return self.admit(child)  # At most one real admission per tick.
        except m.SafeError as exc:
            raise Refusal(str(exc)) from None
        finally:
            self.events.extend(m.EVENTS)

    def cycle(self, probe=False):
        self.receipt_name = 'cycle-%d.json' % time.time_ns()
        result = dict(started_at=self.now, scheduler_cycle=True, independent_heartbeat_rounds=0)
        try:
            if probe:
                self.gates()
                result.update(ok=True, status='configuration_verified_no_mutation')
            else:
                result.update(ok=True, status=self.tick())
                self.state['last_cycle_status'] = result['status']
        except Exception as exc:
            # Never stringify arbitrary exceptions: requests may include credentials.
            reason = str(exc) if isinstance(exc, Refusal) else 'scheduler_internal_failure'
            result.update(ok=False, failure_category=reason)
            if reason in TRANSIENT:
                if reason not in CLIENT_WAIT:
                    count = self.state.get('site_failures', 0) + 1
                    self.state['site_failures'] = count
                    self.state['next_site_at'] = max(self.state.get('next_site_at', 0),
                                                     int(time.time()) + min(1800, 300 * 2 ** min(count - 1, 3)))
                result['expected_wait'] = True
            else:
                self.state['requires_review'] = True
                reviews = self.state.setdefault('review_events', [])
                if not reviews or reviews[-1]['reason'] != reason:
                    reviews.append(dict(at=int(time.time()), reason=reason))
            self.state['last_cycle_status'] = reason
        if not probe:
            self.state['last_cycle_at'] = int(time.time())
            self.save()
        result.update(finished_at=int(time.time()), events=self.events,
                      requires_review=self.state.get('requires_review'), in_flight=self.state.get('in_flight'))
        atomic(self.base / self.receipt_name, result)
        return result


def main():
    try:
        need(len(sys.argv) == 4 and sys.argv[2] in ['tick', 'probe'], 'scheduler_arguments')
        base = Path(sys.argv[1]).resolve()
        need(base == BASE, 'scheduler_base_scope')
        config = read(base / 'config.json')
        need(digest(base / 'config.json') == sys.argv[3], 'scheduler_config_binding')
        need(Path(__file__).resolve() == base / ('advance-' + config['worker_sha256'][:12] + '.py') and
             digest(__file__) == config['worker_sha256'], 'scheduler_source_binding')
        with exclusive(base):
            if sys.argv[2] == 'tick' and (base / 'maintenance-active.json').exists():
                result = dict(ok=True, status='planned_maintenance')
            else:
                result = Worker(base).cycle(probe=sys.argv[2] == 'probe')
    except BlockingIOError:
        result = dict(ok=True, status='another_cycle_running')
    except Exception:
        result = dict(ok=False, failure_category='scheduler_bootstrap_or_binding_failure')
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get('ok') or result.get('expected_wait') else 1


if __name__ == '__main__':
    sys.exit(main())
