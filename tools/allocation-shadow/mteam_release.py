import argparse, fcntl, json, re, requests, urllib.parse, time
from pathlib import Path
p=argparse.ArgumentParser(); p.add_argument('--config',required=True); p.add_argument('--apply',action='store_true'); p.add_argument('--max-bytes',type=int,default=64*2**30); p.add_argument('--retain-bytes',type=int,default=1*2**40); p.add_argument('--audit-log',default='/var/log/ptool/mteam-release.jsonl'); a=p.parse_args()
text=Path(a.config).read_text()
block=re.search(r'(?ms)^\[\[clients\]\].*?(?=^\[\[|\Z)', text)
def field(name, source):
 m=re.search(r"(?m)^"+re.escape(name)+r"\s*=\s*['\"]([^'\"]*)['\"]", source)
 return m.group(1) if m else ''
client={k:field(k,block.group(0)) for k in ('url','username','password')}
u=urllib.parse.urlsplit(client['url']); base=f'{u.scheme}://{u.hostname}:{u.port or (443 if u.scheme=="https" else 80)}'
lock=Path(a.config).with_name('client-local.lock').open('a')
deadline=time.monotonic()+60
while True:
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        break
    except BlockingIOError:
        if time.monotonic() >= deadline:
            raise TimeoutError('client-local.lock unavailable')
        time.sleep(.2)
s=requests.Session(); s.trust_env=False; s.headers['Referer']=base+'/'
r=s.post(base+'/api/v2/auth/login',data={'username':client.get('username',urllib.parse.unquote(u.username or '')),'password':client.get('password',urllib.parse.unquote(u.password or ''))},timeout=10); r.raise_for_status()
import subprocess
G=1<<30
floor=max(1024*G,a.retain_bytes)
def get(path,**params):
    response=s.get(base+'/api/v2/'+path,params=params,timeout=25)
    response.raise_for_status()
    return response.json()

def tags(t):
    return set(map(str.strip,t['tags'].split(',')))

def snapshot():
    tasks=get('torrents/info',limit=-1)
    if not tasks or any(t['amount_left']<0 for t in tasks):
        raise ValueError('invalid qB snapshot')
    mt=[t for t in tasks if t['category']=='_brush' and 'site:mteam' in tags(t)]
    seeds=[t for t in mt if t['state'] in ('uploading','stalledUP','forcedUP') and t['amount_left']==0]
    pending=[t for t in mt if t['amount_left']>0]
    free=get('sync/maindata',rid=0)['server_state']['free_space_on_disk']
    if free<0:
        raise ValueError('unknown disk space')
    net=free-sum(t['amount_left'] for t in tasks)-reserve
    return tasks,seeds,pending,net

latest=max(Path('/var/lib/ptool-allocation-shadow').glob('20*.json'))
data=json.loads(latest.read_text())
reserve=max(50*G,data['reserve_bytes'])
if not 0<=time.time()-data['observed_at']<7200 or 'mteam' in data['allocation']['paused_sites']:
    print('hold: stale or paused')
    raise SystemExit
tasks,seeds,pending,net=snapshot()
pool=sum(t['size'] for t in seeds)
gap=floor-pool-sum(t['size'] for t in pending)
flags=set(get('torrents/tags'))
budget=max(0,min(a.max_bytes,pool-floor,-net))
result=dict(ts=int(time.time()),pool_bytes=pool,retain_bytes=floor,release_budget=budget,
            net_bytes=net,gap_bytes=gap,apply=a.apply,selected_count=0,added=[],pending=len(pending))
def run(*args):
    return subprocess.run(['/home/workplace/ptool','--config',a.config,'--timeout','20',*args],
                          capture_output=True,check=True,timeout=55).stdout

if gap>0 and net>128*G and '_noadd' not in flags and len(pending)<8:
    candidates=json.loads(run('search','mteam','','--json'))['torrents']
    known={t['name'] for t in tasks}
    existing=set().union(*(tags(t) for t in tasks))
    options=[t for t in candidates if re.fullmatch(r'mteam\.\d+',t['Id'])
             and t['DownloadMultiplier']==0 and not (t['Paid'] or t['HasHnR'] or t['PolicyUnknown'] or t['IsCurrentActive'])
             and t['Seeders']>=5 and 0<t['Size']<=5*G and t['IsSizeAccurate']
             and t['DiscountEndTime']>time.time()+7200 and t['Name'] not in known
             and 'refill-'+t['Id'] not in existing]
    result['candidates']=len(options)
    for t in sorted(options,key=lambda x:-x['Size']):
        if gap<=0 or len(result['added'])>=8-len(pending):
            break
        if t['Size']>net-128*G or t['Name'] in known:
            continue
        marker='refill-'+t['Id']
        if a.apply:
            try:
                run('add','local',t['Id'],'--add-category','_brush','--add-tags','site:mteam,_private,nodel,'+marker)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
                result.setdefault('failed',[]).append(t['Id'])
                if len(result['failed'])>=3 or isinstance(exc,subprocess.TimeoutExpired):
                    break
                continue
            time.sleep(1)
            found=get('torrents/info',tag=marker)
            if not any(marker in tags(x) and x['category']=='_brush' for x in found):
                result['unverified']=t['Id']
                break
        known.add(t['Name'])
        result['added'].append(t['Id'])
        gap-=t['Size']
        net-=t['Size']
elif budget and '_nodel' not in flags:
    from collections import Counter
    paths=Counter(t['content_path'] for t in tasks)
    eligible=[t for t in seeds if 0<t['size']<=budget and t['state']=='stalledUP'
              and tags(t)<={'_private','site:mteam'} and t['content_path']
              and paths[t['content_path']]==1 and 0<t['completion_on']<time.time()-7*86400]
    if eligible:
        victim=min(eligible,key=lambda t:(t['ratio'],t['completion_on']))
        result.update(selected_count=1,selected_bytes=victim['size'],hashes=[victim['hash']])
        if a.apply:
            r=s.post(base+'/api/v2/torrents/delete',data={'hashes':victim['hash'],'deleteFiles':'true'},timeout=30)
            r.raise_for_status()
            result['verified_deleted']=int(not get('torrents/info',hashes=victim['hash']))
print(json.dumps(result))
with Path(a.audit_log).open('a') as log:
    print(json.dumps(result),file=log)
