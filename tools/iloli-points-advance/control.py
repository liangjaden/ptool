#!/usr/bin/env python3
"""Deploy/snapshot the independent worker through the existing SSH controller."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / '.local'
SERVER = '/home/workplace/ptool-trials/iloli-points140-advance-20261201-v7'
UNIT = 'ptool-iloli-points140-advance-v7'
DEPLOYMENT = LOCAL / 'iloli-points140-advance-deployment.json'
spec = importlib.util.spec_from_file_location('trial3', LOCAL / 'iloli-trial3-control.py')
ctl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ctl)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def units(worker, config_sha):
    service = ('[Unit]\nDescription=Iloli guarded completion-driven admissions\n'
               'After=network-online.target\nWants=network-online.target\n'
               '[Service]\nType=oneshot\nUMask=0077\n'
               'ExecStart=/usr/bin/python3 ' + worker + ' ' + SERVER + ' tick ' + config_sha + '\n'
               'TimeoutStartSec=35min\nRestart=no\n')
    timer = ('[Unit]\nDescription=Iloli completion-driven two minute checks\n'
             '[Timer]\nOnBootSec=1min\nOnUnitInactiveSec=2min\nAccuracySec=10s\n'
             'Persistent=true\n[Install]\nWantedBy=timers.target\n')
    return service, timer


def install():
    if DEPLOYMENT.exists():
        deployed = ctl.load(DEPLOYMENT)
        assert deployed['base'] == SERVER and deployed['unit'] == UNIT
        assert deployed['worker_sha256'] == sha(Path(__file__).with_name('advance.py'))
        result = run('status')
        assert result.get('ok') and not result.get('busy')
        return dict(ok=True, installed=True, worker_sha256=deployed['worker_sha256'],
                    config_sha256=deployed['config_sha256'])
    source = Path(__file__).with_name('advance.py')
    worker_sha = sha(source)
    index = ctl.load(LOCAL / 'iloli-points140-rolling-index.json')
    active_state = ctl.load(LOCAL / (index['active_run'] + '-state.json'))
    review = ctl.load(LOCAL / 'iloli-points140-reviewed-handoff-20261128.json')
    assert review['ok'] and review['old_review_gate_preserved']
    healthy_upgrade = ctl.load(LOCAL / 'iloli-points140-healthy-upgrade-handoff-20261128.json')
    assert healthy_upgrade['ok']
    config = dict(worker_sha256=worker_sha, budget_queue=True, first_run=index['first_run'],
                  core_path='/home/workplace/ptool-trials/iloli-points140-20261119/executor-7e5e25d6e64c.py',
                  rolling_path=active_state['executor_path'],
                  metadata_path='/home/workplace/ptool-trials/iloli-points140-20261119/metadata.py',
                  cleanup_states={}, reviewed_predecessor=review['reviewed_predecessor'],
                  retired_healthy_predecessors=[healthy_upgrade['retired_healthy_predecessor']])
    bindings = {}
    for run in [index['first_run']] + index['children']:
        filename = 'iloli-points140-state.json' if run == index['first_run'] else run + '-state.json'
        state = ctl.load(LOCAL / filename)
        assert state.get('requires_review') is False and state.get('in_flight') is None and state.get('local_in_flight') is None
        bindings[run] = {k: state[k] for k in ['executor_sha256', 'accepted']}
        if run != index['first_run']:
            assert sha(LOCAL / (run + '-manifest.json')) == state['manifest_sha256']
            bindings[run]['manifest_sha256'] = state['manifest_sha256']
    cleanup_canonical = {}
    config['cleanup_local_sha256'] = {}
    for run in ctl.load(LOCAL / 'iloli-points140-cleanup-index.json')['runs']:
        path = LOCAL / (run + '-state.json')
        state = ctl.load(path)
        assert state['phase'] == 'completed' and not state.get('requires_review') and state.get('in_flight') is None
        cleanup_canonical[run] = state
        config['cleanup_local_sha256'][run] = sha(path)
    # The controllers serialize local JSON differently from server atomic().
    # First prove equal content, then freeze each server file's own byte digest.
    proof = ctl.server_python('''import hashlib,json,pathlib,sys
out={}
for run,expected in json.loads(sys.argv[1]).items():
 p=pathlib.Path('/home/workplace/ptool-trials')/run/'state.json'
 assert json.loads(p.read_text())==expected
 out[str(p)]=hashlib.sha256(p.read_bytes()).hexdigest()
print(json.dumps(out))''', [json.dumps(cleanup_canonical)], timeout=30)
    config['cleanup_states'] = proof
    config['initial_bindings'] = bindings
    config['initial_local_attempts'] = {r: ctl.load(LOCAL / (r + '-state.json')).get('local_attempts', [])
                                       for r in index['children']}
    server_index = dict(index, bindings=bindings)
    config_text = json.dumps(config, ensure_ascii=False, indent=2) + '\n'
    config_sha = hashlib.sha256(config_text.encode()).hexdigest()
    worker = SERVER + '/advance-' + worker_sha[:12] + '.py'
    service, timer = units(worker, config_sha)
    manifest = dict(base=SERVER, worker_path=worker, worker_sha256=worker_sha,
                    config_sha256=config_sha, unit=UNIT, service=service, timer=timer)
    if DEPLOYMENT.exists():
        assert ctl.load(DEPLOYMENT) == manifest, 'existing_deployment_is_immutable'
    frozen = LOCAL / ('iloli-points140-advance-worker-' + worker_sha[:12] + '.py')
    if frozen.exists():
        assert sha(frozen) == worker_sha
    else:
        frozen.write_bytes(source.read_bytes())
        frozen.chmod(0o600)
    code = '''import hashlib,json,pathlib,sys,importlib.util
base=pathlib.Path(sys.argv[1]);src,sha,conf,ch,index=sys.argv[2:]
assert hashlib.sha256(src.encode()).hexdigest()==sha and hashlib.sha256(conf.encode()).hexdigest()==ch
base.mkdir(mode=0o700,parents=True,exist_ok=True)
path=base/('advance-'+sha[:12]+'.py')
if path.exists():assert path.read_text()==src
else:
 import os
 fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
 with os.fdopen(fd,'w') as f:f.write(src);f.flush();os.fsync(f.fileno())
sp=importlib.util.spec_from_file_location('worker',path);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
m.immutable(base/'config.json',conf.encode())
with m.exclusive(base):
 c=json.loads(conf)
 for run,binding in c['initial_bindings'].items():
  s=m.read(m.ROOT/run/'state.json');assert m.clear_gate(s) and s.get('accepted')==binding['accepted']
 if not (base/'index.json').exists():m.atomic(base/'index.json',json.loads(index))
 if not (base/'state.json').exists():m.atomic(base/'state.json',dict(requires_review=False,in_flight=None,enabled=False,created_at=int(m.time.time()),next_site_at=0,site_failures=0))
 w=m.Worker(base);w.gates()
print(json.dumps(dict(ok=True,installed=True,worker_sha256=sha,config_sha256=ch)))'''
    result = ctl.server_python(code, [SERVER, source.read_text(), worker_sha, config_text,
                                      config_sha, json.dumps(server_index)], timeout=60)
    assert result['ok']
    ctl.atomic(DEPLOYMENT, manifest)
    return result


def run(mode):
    manifest = ctl.load(DEPLOYMENT)
    if mode == 'retire-for-upgrade':
        assert manifest['unit'] == 'ptool-iloli-points140-advance-v4', 'upgrade_scope_is_v4_only'
    assert manifest['base'] == SERVER and sha(LOCAL / ('iloli-points140-advance-worker-' + manifest['worker_sha256'][:12] + '.py')) == manifest['worker_sha256']
    cursor_path = LOCAL / 'iloli-points140-advance-journal-cursor.json'
    cursor = ctl.load(cursor_path)['cursor'] if cursor_path.exists() else 0
    code = '''import hashlib,importlib.util,json,pathlib,subprocess,sys
p=json.loads(sys.argv[1]);mode=sys.argv[2];cursor=int(sys.argv[3]);base=pathlib.Path(p['base']);script=pathlib.Path(p['worker_path'])
assert hashlib.sha256(script.read_bytes()).hexdigest()==p['worker_sha256'] and hashlib.sha256((base/'config.json').read_bytes()).hexdigest()==p['config_sha256']
sp=importlib.util.spec_from_file_location('worker',script);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
if mode in ['tick','probe']:
 if mode=='tick' and (base/'maintenance-active.json').exists():
  print(json.dumps(dict(ok=True,status='planned_cleanup_maintenance')));sys.exit(0)
 r=subprocess.run(['/usr/bin/python3',str(script),str(base),mode,p['config_sha256']],capture_output=True,text=True,timeout=1950)
 try:d=json.loads(r.stdout)
 except Exception:d=dict(ok=False,failure_category='worker_response_unavailable')
 print(json.dumps(d));sys.exit(0)
if mode=='enable':
 with m.exclusive(base):
  w=m.Worker(base);w.gates();s=w.state;assert s.get('enabled') is False
  for suffix in ['service','timer']:
   unit=pathlib.Path('/etc/systemd/system')/(p['unit']+'.'+suffix)
   if unit.exists():assert unit.read_text()==p[suffix]
   else:
    import os
    fd=os.open(unit,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o644)
    with os.fdopen(fd,'w') as f:f.write(p[suffix]);f.flush();os.fsync(f.fileno())
  s['enabled']=True;m.atomic(base/'state.json',s)
 for args in [['daemon-reload'],['enable','--now',p['unit']+'.timer'],['start','--no-block',p['unit']+'.service']]:
  assert subprocess.run(['systemctl']+args,capture_output=True,timeout=25).returncode==0
 print(json.dumps(dict(ok=True,enabled=True)));sys.exit(0)
if mode=='retire-for-upgrade':
 with m.exclusive(base):
  w=m.Worker(base);w.gates();_,child,_=w.binding(w.index['active_run'])
  assert not child.get('accepted') and child['phase']=='ready'
  for suffix in ['service','timer']:
   assert (pathlib.Path('/etc/systemd/system')/(p['unit']+'.'+suffix)).read_text()==p[suffix]
  r=subprocess.run(['systemctl','show',p['unit']+'.service','--property=ActiveState','--property=Result','--property=ExecMainStatus'],capture_output=True,text=True,timeout=15)
  props=dict(line.split('=',1) for line in r.stdout.splitlines() if '=' in line)
  assert props.get('ActiveState')=='inactive' and props.get('Result')=='success' and props.get('ExecMainStatus')=='0'
  assert subprocess.run(['systemctl','disable','--now',p['unit']+'.timer'],capture_output=True,timeout=25).returncode==0
  assert subprocess.run(['systemctl','is-active',p['unit']+'.timer'],capture_output=True,text=True,timeout=10).stdout.strip()=='inactive'
  state_sha=m.digest(base/'state.json')
  proof=dict(at=int(m.time.time()),reason='healthy_pre_submission_bounded_lock_wait_upgrade',
             state_sha256=state_sha,worker_sha256=p['worker_sha256'],config_sha256=p['config_sha256'],
             index_sha256=m.digest(base/'index.json'),active_run=w.index['active_run'],
             child_state_sha256=m.digest(m.ROOT/w.index['active_run']/'state.json'),
             old_state_unchanged=True,client_mutations=0,independent_heartbeat_rounds=0)
  proof_path=base/('healthy-upgrade-handoff-'+str(m.time.time_ns())+'.json')
  m.immutable(proof_path,(json.dumps(proof,ensure_ascii=False,indent=2)+'\\n').encode())
  d=dict(ok=True,retired_healthy_predecessor=dict(base=str(base),unit=p['unit'],
          proof_path=str(proof_path),proof_sha256=m.digest(proof_path),terminal_state_sha256=state_sha))
 print(json.dumps(d));sys.exit(0)
if mode in ['maintenance-begin','maintenance-end']:
 with m.exclusive(base):
  w=m.Worker(base);w.gates();_,active,_=w.binding(w.index['active_run'])
  for run in w.index['children']:
   child=w.binding(run)[1];assert not child.get('accepted') or child['phase']=='completed_observing'
  for suffix in ['service','timer']:
   assert (pathlib.Path('/etc/systemd/system')/(p['unit']+'.'+suffix)).read_text()==p[suffix]
  r=subprocess.run(['systemctl','show',p['unit']+'.service','--property=ActiveState','--property=Result','--property=ExecMainStatus'],capture_output=True,text=True,timeout=15)
  props=dict(line.split('=',1) for line in r.stdout.splitlines() if '=' in line)
  assert props.get('ActiveState')=='inactive' and props.get('Result')=='success' and props.get('ExecMainStatus')=='0'
  marker=base/'maintenance-active.json'
  if mode=='maintenance-begin':
   assert subprocess.run(['systemctl','disable','--now',p['unit']+'.timer'],capture_output=True,timeout=25).returncode==0
   if not marker.exists():
    proof=dict(started_at=int(m.time.time()),reason='planned_owned_scheduler_maintenance',active_run=w.index['active_run'])
    m.atomic(marker,proof);m.atomic(base/('maintenance-start-'+str(m.time.time_ns())+'.json'),proof)
  else:
   assert marker.exists()
   for directory in m.ROOT.glob('iloli-points140-cleanup-*-*'):
    if not m.re.fullmatch(r'iloli-points140-cleanup-[1-9]\\d*-\\d{8}',directory.name):continue
    s=m.read(directory/'state.json');assert m.clear_gate(s) and s['phase']=='completed'
   assert subprocess.run(['systemctl','enable','--now',p['unit']+'.timer'],capture_output=True,timeout=25).returncode==0
   m.atomic(base/('maintenance-end-'+str(m.time.time_ns())+'.json'),dict(ended_at=int(m.time.time()),start=m.read(marker)))
   marker.unlink()
 print(json.dumps(dict(ok=True,planned_maintenance=mode=='maintenance-begin')));sys.exit(0)
assert mode in ['status','sync']
units={}
for suffix in ['timer','service']:
 r=subprocess.run(['systemctl','show',p['unit']+'.'+suffix,'--property=ActiveState','--property=SubState','--property=Result','--property=ExecMainStatus','--property=LastTriggerUSec'],capture_output=True,text=True,timeout=15)
 units[suffix]=dict(line.split('=',1) for line in r.stdout.splitlines() if '=' in line)
try:
 with m.exclusive(base):
  w=m.Worker(base);index=w.index;states={};manifests={}
  for run in [w.config['first_run']]+index['children']:
   directory,state,_=w.binding(run);states[run]=state
   if run!=w.config['first_run']:manifests[run]=(directory/'manifest.json').read_text()
  receipts=sorted(base.glob('cycle-*.json'))
  d=dict(ok=True,index=index,states=states,manifests=manifests,scheduler_state=w.state,latest_cycle=m.read(receipts[-1]) if receipts else None,units=units,planned_maintenance=(base/'maintenance-active.json').exists())
  if mode=='sync':
   pending=[r for r in receipts if int(r.stem.split('-')[1])>cursor];batch=pending[:256]
   d.update(scheduler_cycles=[dict(receipt=r.name,**m.read(r)) for r in batch],journal_cursor=int(batch[-1].stem.split('-')[1]) if batch else cursor,journal_has_more=len(pending)>len(batch))
except BlockingIOError:d=dict(ok=True,busy=True,units=units,scheduler_state=m.read(base/'state.json'))
print(json.dumps(d))'''
    result = ctl.server_python(code, [json.dumps(manifest), mode, cursor], timeout=1980 if mode == 'tick' else 80)
    if mode == 'sync' and result.get('ok') and not result.get('busy'):
        for run, text in result['manifests'].items():
            path = LOCAL / (run + '-manifest.json')
            if path.exists():
                assert path.read_text() == text, 'local_manifest_differs'
            else:
                path.write_text(text)
                path.chmod(0o600)
        for run, server in result['states'].items():
            filename = 'iloli-points140-state.json' if run == result['index']['first_run'] else run + '-state.json'
            path = LOCAL / filename
            if path.exists():
                local = ctl.load(path)
                attempts = local.get('local_attempts', [])[:]
                for attempt in server.get('local_attempts', []):
                    if attempt not in attempts:
                        attempts.append(attempt)
                if attempts:
                    server['local_attempts'] = attempts
                if local.get('local_in_flight') is not None or local.get('requires_review') is True:
                    server['local_in_flight'] = local.get('local_in_flight')
                    server['requires_review'] = True
            ctl.atomic(path, server)
        ctl.atomic(LOCAL / 'iloli-points140-rolling-index.json',
                   {k: result['index'][k] for k in ['first_run', 'children', 'active_run']})
        ctl.atomic(LOCAL / 'iloli-points140-advance-state.json', result['scheduler_state'])
        if result.get('scheduler_cycles'):
            journal = LOCAL / ('iloli-points140-advance-journal-' + str(time.time_ns()) + '.json')
            ctl.atomic(journal, result['scheduler_cycles'])
            result['journal_file'] = str(journal)
            # Commit cursor only after the complete original batch is durable locally.
            ctl.atomic(cursor_path, dict(cursor=result['journal_cursor']))
    return result


def main():
    mode = sys.argv[1]
    assert mode in ['install', 'enable', 'probe', 'tick', 'status', 'sync', 'maintenance-begin', 'maintenance-end', 'retire-for-upgrade']
    protected = ['iloli-stage2-state.json', 'iloli-trial3-state.json', 'iloli-trial3-registered-plan.json']
    before = {f: sha(LOCAL / f) for f in protected}
    result = install() if mode == 'install' else run(mode)
    assert before == {f: sha(LOCAL / f) for f in protected}, 'old_history_changed'
    path = LOCAL / ('iloli-points140-advance-' + mode + '-' + str(time.time_ns()) + '.json')
    ctl.atomic(path, result)
    if mode == 'retire-for-upgrade' and result.get('ok'):
        ctl.atomic(LOCAL / 'iloli-points140-healthy-upgrade-handoff-20261128.json', result)
        DEPLOYMENT.rename(LOCAL / 'iloli-points140-advance-v4-deployment-20261128.json')
        cursor = LOCAL / 'iloli-points140-advance-journal-cursor.json'
        if cursor.exists():
            cursor.rename(LOCAL / 'iloli-points140-advance-v4-journal-cursor-20261128.json')
    summary = {k: v for k, v in result.items() if k not in ['states', 'manifests', 'index', 'latest_cycle', 'events', 'scheduler_cycles']}
    if 'scheduler_cycles' in result:
        summary['synced_cycles'] = len(result['scheduler_cycles'])
    if result.get('latest_cycle'):
        summary['latest_cycle'] = {k: v for k, v in result['latest_cycle'].items() if k != 'events'}
    print(json.dumps(dict(evidence_file=str(path), **summary), ensure_ascii=False))
    return 0 if result.get('ok') else 1


if __name__ == '__main__':
    sys.exit(main())
