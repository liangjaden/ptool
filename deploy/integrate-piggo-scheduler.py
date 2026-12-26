#!/usr/bin/env python3
"""Hand Piggo back to the existing sequential scheduler; preflight by default.

--apply disables only the duplicate Piggo timer, publishes the daemon script,
and asks the verified old parent to exit after its current foreground child.
It never signals client workers. Start the updated daemon only after that
parent and its captured child tree have exited naturally.
"""
import argparse,fcntl,hashlib,json,os,re,shlex,signal,stat,subprocess,tempfile
from pathlib import Path
DAEMON=Path('/home/workplace/ptool_daemon.sh')
CONFIG=Path('/root/.config/ptool/ptool.toml')
SHARED=Path('/home/workplace/ptool')
PIGGO=Path('/usr/local/bin/ptool-piggo-ratio')
PIDFILE=Path('/tmp/ptool_daemon.pid')
TIMER='piggo-ratio-brush.timer'
SERVICE='piggo-ratio-brush.service'

def require(ok,reason):
    if not ok:raise RuntimeError(reason)

def digest(path):
    require(path.is_file() and not path.is_symlink(),'expected regular file')
    return hashlib.sha256(path.read_bytes()).hexdigest()

def command(*args):
    r=subprocess.run(args,capture_output=True,text=True,timeout=30)
    require(r.returncode==0,args[0]+' failed')
    return r.stdout.strip()

def proposed_daemon(body):
    text=body.decode()
    matches=list(re.finditer(r'(?m)^BRUSH_SITES=\(([^\n)]*)\)',text));require(len(matches)==1,'legacy brush array changed')
    match=matches[0];sites=shlex.split(match[1]);require(sites.count('piggo')==1,'Piggo legacy ownership changed')
    replacement='BRUSH_SITES=('+' '.join('"'+s+'"' for s in sites if s!='piggo')+')'
    text=text[:match.start()]+replacement+text[match.end():]
    marker='PTOOL="${WORK_DIR}/ptool"\n'
    require(text.count(marker)==1 and 'PIGGO_PTOOL=' not in text,'program declarations changed')
    text=text.replace(marker,marker+'PIGGO_PTOOL="/usr/local/bin/ptool-piggo-ratio"\n',1)
    marker='    log_message "🧹 开始brush循环"\n'
    require(text.count(marker)==1,'brush entry changed')
    insertion='''
    # Piggo shares this sequential cycle. Its API worker keeps its own
    # implementation while using the same client lock and resource guards.
    if execute_ptool "$PIGGO_PTOOL --config /root/.config/ptool/ptool.toml -v --timeout 20 brush local piggo --max-sites 1 --lock-wait 2m" "brush piggo API（统一调度）" 360; then
        log_message "✅ Piggo API轮次完成"
    else
        log_message "⚠️ Piggo API轮次失败，保留现有任务，下一轮继续"
    fi
'''
    text=text.replace(marker,marker+insertion,1)
    return text.encode()

def process(pid):
    p=Path('/proc')/str(pid)
    args=(p/'cmdline').read_bytes().split(b'\0')
    require(str(DAEMON).encode() in args[:3],'scheduler PID identity changed')
    return {'pid':pid,'start_ticks':(p/'stat').read_text().rsplit(')',1)[1].split()[19]}

def child_tree(pid):
    rows=command('ps','-eo','pid=,ppid=').splitlines();parents={int(x.split()[0]):int(x.split()[1]) for x in rows}
    found={pid};changed=True
    while changed:
        more={p for p,parent in parents.items() if parent in found};changed=not more.issubset(found);found|=more
    return sorted(found-{pid})

def daemon_identity():
    found=[]
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            if str(DAEMON).encode() in p.read_bytes().split(b'\0')[:3]:found.append(int(p.parent.name))
        except OSError:pass
    require(len(found)==1,'expected exactly one running legacy scheduler')
    pid=found[0]
    if PIDFILE.exists():require(int(PIDFILE.read_text().strip())==pid,'scheduler PID file disagrees with live process')
    return process(pid)

def run(args):
    require(command('getenforce')=='Enforcing','SELinux must remain enforcing')
    require(digest(DAEMON)==args.daemon_sha256,'scheduler changed; review again')
    require(digest(CONFIG)==args.config_sha256,'configuration changed; review again')
    require(digest(SHARED)==args.shared_sha256,'shared binary changed; review again')
    require(digest(PIGGO)==args.piggo_sha256,'Piggo binary changed; review again')
    command('matchpathcon','-V',str(DAEMON));command('matchpathcon','-V',str(PIGGO))
    original=DAEMON.read_bytes();updated=proposed_daemon(original)
    identity=daemon_identity();pid=identity['pid']
    report={'published':False,'parent_exit_requested':False,'old_parent':identity,'existing_children':child_tree(pid),'daemon_sha256_before':args.daemon_sha256,'daemon_sha256_after':hashlib.sha256(updated).hexdigest(),'piggo_binary_sha256':args.piggo_sha256,'configuration_unchanged':True,'shared_binary_unchanged':True,'timer_enabled_after':False}
    fd,check=tempfile.mkstemp(suffix='.sh')
    try:
        with os.fdopen(fd,'wb') as f:f.write(updated)
        command('bash','-n',check)
    finally:os.unlink(check)
    if not args.apply:return report
    pending=None
    with open(CONFIG.parent/'deployment.lock','a+') as guard:
        fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        require(digest(DAEMON)==args.daemon_sha256 and digest(CONFIG)==args.config_sha256 and digest(SHARED)==args.shared_sha256 and digest(PIGGO)==args.piggo_sha256,'production changed before handoff')
        require(process(pid)==identity,'scheduler parent changed')
        command('systemctl','disable','--now',TIMER)
        require(command('systemctl','show',SERVICE,'--property=MainPID','--value')=='0','Piggo worker is still finishing; retry after it exits')
        label=command('stat','-c','%C',str(DAEMON));info=DAEMON.stat()
        fd,backup=tempfile.mkstemp(prefix='ptool_daemon.before-piggo-unified-',suffix='.sh',dir=CONFIG.parent)
        with os.fdopen(fd,'wb') as f:f.write(original);f.flush();os.fsync(f.fileno())
        fd,name=tempfile.mkstemp(prefix='.ptool-daemon-pending-',dir=DAEMON.parent);pending=Path(name)
        try:
            with os.fdopen(fd,'wb') as f:f.write(updated);f.flush();os.fsync(f.fileno())
            os.chown(pending,info.st_uid,info.st_gid);pending.chmod(stat.S_IMODE(info.st_mode));command('chcon',label,str(pending))
            require(digest(DAEMON)==args.daemon_sha256 and digest(CONFIG)==args.config_sha256,'production changed before publication')
            os.replace(pending,DAEMON);report.update(published=True,backup=backup)
            command('restorecon',str(DAEMON));command('matchpathcon','-V',str(DAEMON))
            require(digest(DAEMON)==report['daemon_sha256_after'],'scheduler publication mismatch')
            require(process(pid)==identity,'parent changed before exit request')
            os.kill(pid,signal.SIGTERM);report['parent_exit_requested']=True
            receipt=CONFIG.parent/'piggo-unified-scheduler-handoff-20261125.json'
            with receipt.open('w') as f:json.dump(report,f,indent=2);f.flush();os.fsync(f.fileno())
            receipt.chmod(0o600)
        except Exception as e:
            raise RuntimeError(str(e)+'; handoff='+json.dumps(report)) from None
        finally:
            if pending.exists():pending.unlink()
    return report

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for key in ('daemon','config','shared','piggo'):p.add_argument('--'+key+'-sha256',required=True)
    p.add_argument('--apply',action='store_true')
    try:print(json.dumps(run(p.parse_args())))
    except Exception as e:
        print(json.dumps({'ok':False,'failure':str(e) if isinstance(e,RuntimeError) else type(e).__name__}));raise SystemExit(1)
