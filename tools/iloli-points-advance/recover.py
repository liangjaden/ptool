#!/usr/bin/env python3
"""One reviewed, pre-submission v3 -> v4 handoff. Never clears a review gate."""
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import time

OLD_BASE = '/home/workplace/ptool-trials/iloli-points140-advance-20261123-v3'
OLD_WORKER = 'cfadf68c3d7fcbc0c16e068287128e54a37f0bd9eecfb4a7bd47815fdfcde55c'
OLD_CONFIG = '786ad6fc1ea5d28ba206768445b0e1e9758ca0de9134987695fb7be8d403e8e7'
OLD_EXECUTOR = 'b67b906dd947754b94035589b55dd347509a15b40d9f597d9b82015fe4fa67ff'
RUN = 'iloli-points140-step006-20261123'
MANIFEST = '00ec1a5e312a9ba33039259711f61671107ab08fed26779de23e001031336d34'
CANDIDATE = dict(id='43024', hash='80b83d73ffbf0ed57ca3d687ec90c6ae368d38e2',
                 full_size_bytes=9444749378, charged=True)
REVIEW_EVENTS = []


class Rejected(Exception):
    pass


def need(value, reason):
    if not value:
        raise Rejected(reason)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def walk(value):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from walk(item)
    elif isinstance(value, list):
        for item in value:
            yield from walk(item)


def audit(supervisor, child, manifest, cycles):
    need(supervisor.get('requires_review') is True and supervisor.get('in_flight') is None,
         'predecessor_gate_changed')
    reasons = {x['reason'] for x in supervisor.get('review_events', [])}
    need(reasons == {'disk_safety_reserve', 'scheduler_review_gate'}, 'unexpected_review_reason')
    need(child.get('phase') == 'ready' and child.get('accepted') is None and
         child.get('requires_review') is False and child.get('in_flight') is None and
         child.get('local_in_flight') is None and child.get('executor_sha256') == OLD_EXECUTOR,
         'pending_submission_or_binding_changed')
    need(child['manifest_sha256'] == MANIFEST and manifest['candidate'] == CANDIDATE and
         manifest['historical_tasks'] == child['historical_tasks'] and
         manifest['historical_charged_bytes'] == child['historical_charged_bytes'],
         'pending_manifest_changed')
    need(len(cycles) > 0, 'journal_missing')
    saw_capacity_prepare = False
    for cycle in cycles:
        for event in walk(cycle):
            need(event.get('kind') != 'add_request_sending' and
                 not (event.get('kind') == 'executor_result' and event.get('mode') == 'admit') and
                 event.get('kind') != 'child_registered', 'submission_evidence_present')
            if event.get('kind') == 'executor_result' and event.get('mode') == 'prepare':
                if event.get('result', {}).get('failure_category') == 'disk_safety_reserve':
                    saw_capacity_prepare = True
    need(saw_capacity_prepare, 'original_capacity_refusal_missing')


def migrated(child, executor, proof, now):
    """Only executable binding and appended review evidence may change."""
    result = json.loads(json.dumps(child))
    result['executor_sha256'] = executor
    result['executor_path'] = str(Path(child['executor_path']).parent / ('executor-' + executor[:12] + '.py'))
    result.setdefault('execution_reviews', []).append(dict(
        at=now, proof_path=proof, previous_executor_sha256=child['executor_sha256'],
        executor_sha256=executor, reason='reviewed_pre_submission_capacity_wait_fix'))
    return result


def server(payload):
    global REVIEW_EVENTS
    old = payload['deployment']
    need(old['base'] == OLD_BASE and old['worker_sha256'] == OLD_WORKER and
         old['config_sha256'] == OLD_CONFIG and old['unit'] == 'ptool-iloli-points140-advance-v3',
         'predecessor_identity_changed')
    base = Path(old['base'])
    need(sha(old['worker_path']) == OLD_WORKER and sha(base / 'config.json') == OLD_CONFIG,
         'predecessor_source_changed')
    wmod = module('reviewed_old_worker', old['worker_path'])
    with wmod.exclusive(base):
        w = wmod.Worker(base)
        need(w.index['active_run'] == RUN, 'active_run_changed')
        directory, child, _ = w.binding(RUN)
        manifest = wmod.read(directory / 'manifest.json')
        need(sha(directory / 'manifest.json') == MANIFEST and
             not (directory / 'safety-hold.json').exists(), 'pending_hold_or_manifest_changed')
        receipts = sorted(base.glob('cycle-*.json'))
        cycles = [wmod.read(p) for p in receipts]
        audit(w.state, child, manifest, cycles)
        for run in [w.config['first_run']] + w.index['children']:
            p, s, _ = w.binding(run)
            need(wmod.clear_gate(s) and not (p / 'safety-hold.json').exists(), 'existing_child_gate')
            if run != RUN:
                need(s.get('accepted') is not None and s['phase'] == 'completed_observing',
                     'previous_child_not_complete')
        rolling, m, _, _ = w.context(RUN)
        REVIEW_EVENTS = m.EVENTS
        parser = module('reviewed_metadata', w.config['metadata_path'])
        need(sha(w.config['metadata_path']) == rolling.PARSER_SHA, 'parser_changed')
        # Read-only live account and private identity; no client mutation is authorized here.
        site = m.Site(m.cfg())
        account = site.account()
        catalog = site.candidate()
        need(not any(site.c.get(k) for k in ['useCuhash', 'usePasskey', 'useDigitHash']), 'metadata_risk_flags')
        path = site.c.get('torrentDownloadUrl')
        path = (path.replace('{id}', m.IDENT).lstrip('/') if path else
                'download.php?https=1&&id=' + m.IDENT +
                ('' if site.c.get('nexusphpNoLetDown') else '&letdown=1'))
        need(m.parse_qs(m.urlparse(path).query).get('id') == [m.IDENT], 'metadata_id')
        identity = parser.decode(site.request(path, raw=True))
        need(identity == {k: CANDIDATE[k] for k in ['hash', 'full_size_bytes']}, 'private_identity_changed')
        for suffix in ['timer', 'service']:
            need((Path('/etc/systemd/system') / (old['unit'] + '.' + suffix)).read_text() == old[suffix],
                 'predecessor_unit_changed')
        # Retire only this failed admission supervisor; keep all per-sample guards.
        need(subprocess.run(['systemctl', 'disable', '--now', old['unit'] + '.timer'],
                            capture_output=True, timeout=25).returncode == 0, 'predecessor_timer_stop_failed')
        timer = subprocess.run(['systemctl', 'is-active', old['unit'] + '.timer'], capture_output=True, text=True)
        need(timer.stdout.strip() == 'inactive', 'predecessor_timer_still_active')
        with m.lock(directory / 'state.lock'):
            # Read-only review: the frozen core takes the shared write lock at submission.
            latest = wmod.read(directory / 'state.json')
            need(latest == child, 'pending_state_changed_during_review')
            q = m.QB(m.cfg())
            snapshot = rolling.rolling_snapshot(m, manifest, q, child)
            need(snapshot['new_hash_present'] is False and snapshot['iloli_incomplete_count'] == 1,
                 'candidate_exists_or_slots_changed')
            budget = m.budget(account, snapshot, CANDIDATE['full_size_bytes'])
            need(snapshot['available_after_all_unfinished_and_50gib_bytes'] >= CANDIDATE['full_size_bytes'],
                 'candidate_capacity_wait')
            terminal = sha(base / 'state.json')
            now = int(time.time())
            proof_path = base / ('reviewed-handoff-%d.json' % time.time_ns())
            proof = dict(at=now, reason='manual_review_of_capacity_preflight_latch',
                         no_submission=True, journal_count=len(receipts),
                         journal_sha256=hashlib.sha256(''.join(p.name + ':' + sha(p) + '\n' for p in receipts).encode()).hexdigest(),
                         terminal_state_sha256=terminal, pending_state_sha256=sha(directory / 'state.json'),
                         manifest_sha256=MANIFEST, previous_executor_sha256=OLD_EXECUTOR,
                         executor_sha256=payload['rolling_sha256'], candidate=CANDIDATE,
                         account=account, snapshot=snapshot, budget=budget, private_identity=identity,
                         catalog=catalog, old_review_gate_preserved=True,
                         independent_heartbeat_rounds=0, admission_authorization=False,
                         client_read_only=True, client_write_lock_required_on_admission=True, events=m.EVENTS)
            source = payload['rolling_source'].encode()
            need(hashlib.sha256(source).hexdigest() == payload['rolling_sha256'], 'new_executor_source_changed')
            wmod.immutable(proof_path, (json.dumps(proof, ensure_ascii=False, indent=2) + '\n').encode())
            wmod.immutable(directory / ('state-before-reviewed-handoff-%d.json' % now),
                           (directory / 'state.json').read_bytes())
            wmod.immutable(directory / ('executor-' + payload['rolling_sha256'][:12] + '.py'), source)
            updated = migrated(child, payload['rolling_sha256'], str(proof_path), now)
            wmod.atomic(directory / 'state.json', updated)
            receipt = dict(ok=True, reviewed_predecessor=dict(
                base=OLD_BASE, unit=old['unit'], proof_path=str(proof_path),
                proof_sha256=sha(proof_path), terminal_state_sha256=terminal),
                pending_state=updated, pending_state_sha256=sha(directory / 'state.json'),
                old_review_gate_preserved=wmod.read(base / 'state.json') == w.state,
                review=proof)
            wmod.atomic(base / ('reviewed-handoff-result-%d.json' % now), receipt)
            return receipt


def main():
    root = Path(__file__).resolve().parents[2]
    local = root / '.local'
    ctl = module('review_transport', local / 'iloli-trial3-control.py')
    need(not (local / 'iloli-points140-reviewed-handoff-20261128.json').exists(), 'handoff_already_recorded')
    deployment = local / 'iloli-points140-advance-deployment.json'
    pending = ctl.load(local / (RUN + '-state.json'))
    need(pending.get('requires_review') is False and pending.get('in_flight') is None and
         pending.get('local_in_flight') is None and pending.get('accepted') is None,
         'local_review_gate_changed')
    payload = dict(deployment=ctl.load(deployment), rolling_source=Path(__file__).with_name('rolling.py').read_text(),
                   rolling_sha256=sha(Path(__file__).with_name('rolling.py')))
    code = Path(__file__).read_text() + '''\ntry:
 result=server(json.loads(sys.argv[1]))
except Rejected as e:result=dict(ok=False,failure_category=str(e),events=REVIEW_EVENTS)
except Exception as e:
 reason=str(e) if type(e).__name__=='SafeError' and re.fullmatch('[a-z0-9_]+',str(e)) else 'review_handoff_unverified'
 result=dict(ok=False,failure_category=reason,events=REVIEW_EVENTS)
print(json.dumps(result,ensure_ascii=False))\n'''
    code = code.replace("if __name__ == '__main__':\n    main()", '')
    result = ctl.server_python(code, [json.dumps(payload)], timeout=420)
    receipt = local / ('iloli-points140-reviewed-handoff-attempt-%d.json' % time.time_ns())
    ctl.atomic(receipt, result)
    if result.get('ok'):
        before = ctl.load(local / (RUN + '-state.json'))
        need(before.get('requires_review') is False and before.get('local_in_flight') is None,
             'local_review_gate_changed')
        updated = result['pending_state']
        if before.get('local_attempts'):
            updated['local_attempts'] = before['local_attempts']
        ctl.atomic(local / (RUN + '-state.json'), updated)
        ctl.atomic(local / 'iloli-points140-reviewed-handoff-20261128.json', result)
        archive = local / 'iloli-points140-advance-v3-deployment-20261128.json'
        need(not archive.exists(), 'predecessor_deployment_archive_exists')
        deployment.rename(archive)
        cursor = local / 'iloli-points140-advance-journal-cursor.json'
        if cursor.exists():
            cursor.rename(local / 'iloli-points140-advance-v3-journal-cursor-20261128.json')
    print(json.dumps(dict(ok=result.get('ok'), evidence_file=str(receipt),
                         failure_category=result.get('failure_category'),
                         old_review_gate_preserved=result.get('old_review_gate_preserved')), ensure_ascii=False))


if __name__ == '__main__':
    main()
