#!/usr/bin/env python3
"""Manifest-bound child admissions; reuse the immutable, tested transport/stop core."""
import hashlib,importlib.util,json,os,re,subprocess,sys,time
from pathlib import Path

CORE_SHA='7e5e25d6e64ca5546e8a32c5e4fe3ec09cfa0adc39e4cbbf6d8f7e75cdd3ec9d'
CORE_PATH=Path('/home/workplace/ptool-trials/iloli-points140-20261119/executor-7e5e25d6e64c.py')
PARSER_SHA='f5c7f122111f213f166594f3fa1f1ffe19dc1f52ee10f7ce70c5fe277b327dc2'
RANKS=['高级魔法少女','疯狂魔法少女','超级疯狂的魔法少女','经验丰富的魔法少女','极限魔法少女','终极魔法少女','尼克斯大师']
SELF_SHA=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
DEFAULT_CATALOG='torrents.php?cat405=1&tag_id=25,-21,-17,-11&spstate=0&incldead=1&seeders_begin=2&seeders_end=5&sort=7&type=asc&page=0'

def catalog_site_class(base,minimum,need):
 assert type(minimum) is int and 2<=minimum<=5
 class ManifestCatalogSite(base):
  def request(self,path,*args,**kwargs):
   if path==DEFAULT_CATALOG:path=DEFAULT_CATALOG.replace('seeders_begin=2','seeders_begin='+str(minimum))
   return super().request(path,*args,**kwargs)
  def candidate(self):
   row=super().candidate();need(minimum<=row['seeders']<=5,'candidate_manifest_source_changed');return row
 return ManifestCatalogSite

def load_core():
 assert hashlib.sha256(CORE_PATH.read_bytes()).hexdigest()==CORE_SHA
 sp=importlib.util.spec_from_file_location('frozen_points_core',CORE_PATH)
 m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);return m

def validate_manifest(p):
 assert re.fullmatch(r'iloli-points140-step\d{3}-\d{8}',p['run_id'])
 c=p['candidate'];assert re.fullmatch(r'[1-9]\d*',c['id']) and re.fullmatch('[0-9a-f]{40}',c['hash'])
 assert type(c['full_size_bytes']) is int and c['full_size_bytes']>0 and c['charged'] is True
 assert p['core_sha256']==CORE_SHA and p['metadata_parser_sha256']==PARSER_SHA
 old=p['historical_tasks'];assert len(old)>=9 and c['hash'] not in old
 assert len({x['id'] for x in old.values()})==len(old)
 assert any(x['id']=='28418' and x['charged'] for x in old.values())
 assert all(type(x['full_size_bytes']) is int and x['full_size_bytes']>0 and type(x['charged']) is bool for x in old.values())
 assert p['historical_charged_bytes']>=sum(x['full_size_bytes'] for x in old.values() if x['charged'])
 assert set(p['prior_rolling_hashes'])<=set(old) and p['minimum_rank'] in RANKS
 slots=p['safety']['max_iloli_unfinished'];assert slots is None or type(slots) is int and slots==2
 assert p['safety']=={'ratio_strictly_above':15,'real_download_reserve_gib':100,'unposted_buffer_gib':100,'all_client_disk_reserve_gib':50,'rounding_buffer_gib':16,'max_iloli_unfinished':slots,'new_charged_multiplier':2}
 assert type(p.get('catalog_min_seeders',2)) is int and 2<=p.get('catalog_min_seeders',2)<=5

RETIRED_HASH = 'b354dc31cd3281923bda91606a32c9b3b5fc21aa'
RETIRED_TASK = {'id': '28418', 'full_size_bytes': 17055840815, 'charged': True}
RETIREMENT_FILE = Path('/root/.config/ptool/retirements/ilolicon-28418.json')


def retired_history(need, history, rows):
    if not RETIREMENT_FILE.exists():
        return 0
    receipt = json.loads(RETIREMENT_FILE.read_text())
    need(receipt == dict(RETIRED_TASK, infohash=RETIRED_HASH, status='retired'),
         'retirement_receipt_changed')
    need(history.get(RETIRED_HASH) == RETIRED_TASK, 'retired_history_changed')
    need(RETIRED_HASH not in rows, 'retired_task_reappeared')
    return RETIRED_TASK['full_size_bytes']


def rolling_snapshot(m,manifest,q,s,new_size=0):
 allrows=q.get('torrents/info');m.need(isinstance(allrows,list) and len(allrows)>100,'global_snapshot_incomplete')
 rows={t['hash']:t for t in allrows};m.need(len(rows)==len(allrows),'duplicate_client_hash')
 m.need(s['historical_tasks']==manifest['historical_tasks'] and s['historical_charged_bytes']==manifest['historical_charged_bytes'],'historical_manifest_changed')
 retired=retired_history(m.need,manifest['historical_tasks'],rows)
 for h,p in manifest['historical_tasks'].items():
  if retired and h==RETIRED_HASH:continue
  t=rows.get(h);m.need(t and t.get('total_size')==p['full_size_bytes'] and t.get('size')==p['full_size_bytes'],'history_identity_changed')
  m.need(m.re.findall(r'(?:__meta\.|\.)id_(\d+)(?=\.|$)',t.get('name',''))==[p['id']],'history_id_changed')
  tags={v.strip() for v in t.get('tags','').split(',')}
  m.need({'site:ilolicon','_retention','nodel','_private'}<=tags and all(type(t.get(k)) is int and t[k]==-1 for k in m.FIELDS),'history_protection_changed')
  m.need(('_retention_charged' in tags)==p['charged'],'history_charged_changed')
  if p['id']=='28418':m.need(t.get('state') in m.PAUSED,'28418_unexpectedly_running')
  else:
   if h in manifest['prior_rolling_hashes']:
    m.need((t.get('amount_left')==0)==(t.get('progress')==1),'history_progress_changed')
   else:
    m.need(t.get('amount_left')==0 and t.get('progress')==1 and t.get('state') not in ['pausedUP','stoppedUP'],'history_completion_changed')
   trackers=q.get('torrents/trackers',{'hash':h});site=[x for x in trackers if m.urlparse(x.get('url','')).hostname=='a.x-anime.cc']
   working=any(x.get('status')==2 and not x.get('msg') for x in site)
   m.event('historical_tracker_observation',id=p['id'],statuses=sorted({x.get('status') for x in site}),working=working)
   m.need(site and not any(any(word in z.get('msg','').lower() for word in ('invalid passkey','unauthorized','not authorized')) for z in site),'historical_tracker_identity_or_auth')
 totalleft=ilolileft=committed=incomplete=0
 for t in allrows:
  left=t.get('amount_left');n=t.get('total_size');m.need(type(left) is int and type(n) is int and 0<=left<=n,'global_remaining_invalid');totalleft+=left
  tags={v.strip() for v in t.get('tags','').split(',')}
  if 'site:ilolicon' not in tags:continue
  ilolileft+=left;incomplete+=int(not(left==0 and t.get('progress')==1))
  if '_retention_charged' in tags:committed+=n
 committed=max(committed+retired,manifest['historical_charged_bytes']+(m.SIZE if m.HASH in rows else 0))
 sync=q.get('sync/maindata',{'rid':0});m.need('_noadd' not in sync.get('tags',[]),'client_noadd');free=sync['server_state']['free_space_on_disk'];m.need(type(free) is int,'disk_evidence')
 available=free-totalleft-50*m.GIB
 m.event('disk_capacity_observation',disk_free_bytes=free,global_unfinished_bytes=totalleft,reserve_bytes=50*m.GIB,available_bytes=available,required_candidate_bytes=new_size,baseline_preserved=available>=0,candidate_fits=available>=new_size)
 m.need(available>=0,'disk_safety_reserve')
 m.need(available>=new_size,'candidate_capacity_wait')
 if new_size and manifest.get('safety',{}).get('max_iloli_unfinished')==2:
  m.need(incomplete+1<=2,'incomplete_slot_limit')
 return {'historical_paused_count':0 if retired else 1,'retired_charged_bytes':retired,'disk_free_bytes':free,'global_unfinished_bytes':totalleft,'iloli_unfinished_bytes':ilolileft,'charged_history_bytes':committed,'available_after_all_unfinished_and_50gib_bytes':available,'iloli_incomplete_count':incomplete,'client_torrent_count':len(allrows),'new_hash_present':m.HASH in rows,'observed_at':int(time.time())}

def unit_contents(m,manifest,manifest_path):
 script=str(Path(__file__).resolve());m.need(script==str(m.BASE/('executor-'+SELF_SHA[:12]+'.py')),'guard_script_binding')
 service='[Unit]\nDescription=Iloli manifest-bound rolling safety\n[Service]\nType=oneshot\nUMask=0077\nExecStart=/usr/bin/python3 '+script+' '+str(manifest_path)+' guard\nTimeoutStartSec=180\nRestart=no\n'
 timer='[Unit]\nDescription=Iloli rolling lease and disk checks\n[Timer]\nOnBootSec=1min\nOnUnitActiveSec=5min\nAccuracySec=20s\nPersistent=true\n[Install]\nWantedBy=timers.target\n'
 return service,timer

def bind(m,manifest,manifest_path):
 validate_manifest(manifest);c=manifest['candidate'];m.RUN=manifest['run_id'];m.BASE=manifest_path.parent;m.STATE=m.BASE/'state.json'
 m.IDENT=c['id'];m.HASH=c['hash'];m.SIZE=c['full_size_bytes'];m.SELF_SHA=SELF_SHA
 m.TAGS={'site:ilolicon','_retention','nodel','_private','_retention_charged','_iloli_points140'}
 m.Site=catalog_site_class(m.Site,manifest.get('catalog_min_seeders',2),m.need)
 m.snapshot=lambda q,s,new_size=0:rolling_snapshot(m,manifest,q,s,new_size)
 original_budget=m.budget
 def budget(a,x,new_size=0):
  s=json.loads(m.STATE.read_text());minimum=s.get('minimum_rank',manifest['minimum_rank'])
  m.need(a['rank'] in RANKS and RANKS.index(a['rank'])>=RANKS.index(minimum),'rank_below_baseline')
  if new_size:
   original_budget(a,x,0)
   denominator=a['downloaded_bytes']+216*m.GIB+x['charged_history_bytes']+x['iloli_unfinished_bytes']
   m.need(a['uploaded_bytes']>15*(denominator+2*new_size),'candidate_charged_room')
  return original_budget(a,x,new_size)
 m.budget=budget
 unit='ptool-iloli-points140-'+manifest['run_id'].removeprefix('iloli-points140-')+'-'+c['id']
 contents=unit_contents(m,manifest,manifest_path)
 def healthy():
  if (m.BASE/'safety-hold.json').exists():return False
  for suffix,txt in zip(['service','timer'],contents):
   p=Path('/etc/systemd/system')/(unit+'.'+suffix)
   if not p.exists() or p.read_text()!=txt:return False
  if not all(subprocess.run(['systemctl',op,unit+'.timer'],capture_output=True,timeout=10).returncode==0 for op in ['is-enabled','is-active']):return False
  r=subprocess.run(['systemctl','show',unit+'.service','--property=Result','--property=ExecMainStatus'],capture_output=True,text=True,timeout=10)
  return r.returncode==0 and 'Result=success' in r.stdout.splitlines() and 'ExecMainStatus=0' in r.stdout.splitlines()
 def install():
  paths=[Path('/etc/systemd/system')/(unit+'.'+suffix) for suffix in ['service','timer']]
  if any(p.exists() for p in paths):
   m.need(all(p.exists() and p.read_text()==txt for p,txt in zip(paths,contents)) and healthy(),'existing_guard_unhealthy_no_restart')
  else:
   for p,txt in zip(paths,contents):
    fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o644)
    with os.fdopen(fd,'w') as f:f.write(txt);f.flush();os.fsync(f.fileno())
   for args in [['daemon-reload'],['enable','--now',unit+'.timer']]:m.need(subprocess.run(['systemctl']+args,capture_output=True,timeout=20).returncode==0,'guard_install_failed')
   m.need(healthy(),'guard_not_healthy')
  return {'timer_enabled':True,'timer_active':True,'unit':unit,'script_sha256':SELF_SHA,'manifest_sha256':hashlib.sha256(manifest_path.read_bytes()).hexdigest(),'lease_seconds':8*3600}
 m.install_guard=install;m.guard_healthy=healthy

def invoke(manifest_path,mode):
 m=load_core();manifest=json.loads(manifest_path.read_text());bind(m,manifest,manifest_path)
 out={'ok':False,'run_id':m.RUN,'operation':mode,'started_at':int(time.time())}
 try:
  m.need(mode in ['prepare','admit','observe','guard'],'operation_invalid')
  s=json.loads(m.STATE.read_text());m.need(s['executor_sha256']==SELF_SHA and s['manifest_sha256']==hashlib.sha256(manifest_path.read_bytes()).hexdigest(),'state_binding_changed')
  m.need(s['historical_tasks']==manifest['historical_tasks'] and s['historical_charged_bytes']==manifest['historical_charged_bytes'],'history_binding_changed')
  hold=m.BASE/'safety-hold.json'
  if mode in ['prepare','admit']:m.need(not hold.exists(),'safety_hold_requires_review')
  if mode=='observe':
   with m.lock(m.BASE/'state.lock'):
    s=json.loads(m.STATE.read_text())
    if hold.exists():s['requires_review']=True
    q=m.QB(m.cfg());si=m.Site(m.cfg());a=si.account();x=m.snapshot(q,s);b=m.budget(a,x)
    result={'account':a,'snapshot':x,'budget':b,'review_gate_preserved':s.get('requires_review') is True}
    t=q.one()
    if t:
     result['task']=m.safe_task(t);result['guard_healthy']=m.guard_healthy()
     trackers=q.get('torrents/trackers',{'hash':m.HASH});site=[z for z in trackers if m.urlparse(z.get('url','')).hostname=='a.x-anime.cc']
     result['tracker_statuses']=sorted({z.get('status') for z in site});result['tracker_ok']=any(z.get('status')==2 and not z.get('msg') for z in site)
     if m.task(t)=='incomplete' and not s.get('requires_review') and s.get('in_flight') is None:
      m.need(result['guard_healthy'],'guard_unhealthy');s['lease_until']=int(time.time())+8*3600
    m.save(s)
  else:result=m.main(mode)
  out.update(result);out['ok']=True
  if mode=='guard':
   if result.get('result')=='stop_verified':m.atomic(hold,{'at':int(time.time()),'result':'stop_verified','automatic_restart_forbidden':True})
   # A timer must never overwrite admission's in_flight/lease with its stale snapshot.
   out.update(finished_at=int(time.time()),events=m.EVENTS,safety_hold_active=hold.exists())
   m.atomic(m.BASE/('receipt-'+str(out['started_at'])+'-'+mode+'.json'),out);return out
  s=json.loads(m.STATE.read_text())
  if 'account' in result:
   rank=result['account']['rank'];minimum=s.get('minimum_rank',manifest['minimum_rank'])
   if RANKS.index(rank)>RANKS.index(minimum):s['minimum_rank']=rank
   s.setdefault('observations',[]).append({'at':int(time.time()),'account':result['account'],'snapshot':result['snapshot'],'budget':result['budget'],'task':result.get('task'),'tracker_ok':result.get('tracker_ok'),'guard_healthy':result.get('guard_healthy')})
  if result.get('task',{}).get('complete'):
   s.setdefault('completion_first_observed_at',int(time.time()));s['phase']='completed_observing'
  m.save(s)
 except m.SafeError as e:out['failure_category']=str(e)
 except Exception:out['failure_category']='rolling_executor_internal_or_evidence_failure'
 if not out['ok']:
  if mode=='guard':
   m.atomic(m.BASE/'safety-hold.json',{'at':int(time.time()),'failure_category':out['failure_category'],'automatic_restart_forbidden':True})
   out.update(finished_at=int(time.time()),events=m.EVENTS,safety_hold_active=True)
   m.atomic(m.BASE/('receipt-'+str(out['started_at'])+'-'+mode+'.json'),out);return out
  s=json.loads(m.STATE.read_text())
  if s.get('in_flight') is not None:s['requires_review']=True
  if mode in ['observe','prepare','admit'] and out['failure_category'] in ['ratio_safety_baseline','rank_below_baseline','disk_safety_reserve','guard_unhealthy']:
   s['lease_until']=min(s.get('lease_until',0),int(time.time()));s.setdefault('safety_holds',[]).append({'at':int(time.time()),'reason':out['failure_category']});m.save(s)
   try:
    out['authorized_safety_action']=m.main('guard')
    if out['authorized_safety_action'].get('result')=='stop_verified':s['requires_review']=True;s['phase']='safety_paused'
   except Exception:out['authorized_safety_action']={'ok':False,'failure_category':'independent_safety_stop_unverified'};s['requires_review']=True
  m.save(s)
 out.update(finished_at=int(time.time()),events=m.EVENTS)
 m.atomic(m.BASE/('receipt-'+str(out['started_at'])+'-'+mode+'.json'),out);return out

if __name__=='__main__':
 try:
  manifest_path=Path(sys.argv[1]).resolve();assert manifest_path.name=='manifest.json' and str(manifest_path.parent).startswith('/home/workplace/ptool-trials/iloli-points140-step')
  out=invoke(manifest_path,sys.argv[2])
 except Exception:out={'ok':False,'failure_category':'rolling_binding_unavailable'}
 print(json.dumps(out,ensure_ascii=False))
 if not out.get('ok'):sys.exit(1)
