#!/usr/bin/env python3
"""Install the independent Piggo worker and its config; never replace shared ptool.

Default preflight is read-only. --apply takes the shared deployment/config locks,
keeps SELinux enforcing, labels the new inode, and publishes only Piggo changes.
The timer is installed disabled; enable it only after read-only verification.
"""
import argparse
import copy
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
try:
    import tomllib
except ImportError:
    import tomli as tomllib

CONFIG=Path('/root/.config/ptool/ptool.toml')
SHARED=Path('/home/workplace/ptool')
TARGET=Path('/usr/local/bin/ptool-piggo-ratio')
UNIT=Path('/etc/systemd/system/piggo-ratio-brush.service')
TIMER=Path('/etc/systemd/system/piggo-ratio-brush.timer')
ARCHIVE=Path('/root/.config/ptool/piggo-api-abandoned-20261124/ptool.toml')

def require(value,reason):
    if not value: raise RuntimeError(reason)

def digest(path):
    require(path.is_file() and not path.is_symlink(),'expected a regular file')
    return hashlib.sha256(path.read_bytes()).hexdigest()

def command(*args):
    result=subprocess.run(args,capture_output=True,text=True,timeout=30)
    require(result.returncode==0,args[0]+' failed')
    return result.stdout.strip()

def piggo(document):
    matches=[s for s in document['sites'] if s.get('name',s.get('type'))=='piggo']
    require(len(matches)==1,'ambiguous Piggo identity')
    return matches[0]

def proposed(original):
    before=tomllib.loads(original.decode())
    row=piggo(before)
    require(row.get('type')=='piggo' and not row.get('httpHeaders'),'Piggo changed since rollback')
    require(not row.get('assessmentEnabled') and not row.get('assessmentOnly'),'Piggo is opted into an assessment')
    archived=piggo(tomllib.loads(ARCHIVE.read_text()))
    headers=archived.get('httpHeaders')
    require(isinstance(headers,list) and len(headers)==1 and headers[0][0]=='Authorization'
            and re.fullmatch('Bearer [a-f0-9]{32}',headers[0][1]),'archived token is unavailable')
    changes={'type':'piggo-api','name':'piggo','url':row.get('url','https://piggo.me/'),
             'httpHeaders':headers,'brushRatioBased':True,'brushAccountMinRatio':6.5,
             'brushAccountDownloadReserve':'100GiB','brushRatioMaxAdds':1,'brushAllowNoneFree':True,'brushAllowHr':True}
    expected=copy.deepcopy(before)
    piggo(expected).update(changes)
    text=original.decode()
    for header in re.finditer(r'(?m)^\[\[sites\]\][^\n]*\n',text):
        later=re.search(r'(?m)^\[\[',text[header.end():])
        end=header.end()+later.start() if later else len(text)
        chunk=text[header.start():end]
        parsed=tomllib.loads(chunk)['sites'][0]
        if parsed.get('name',parsed.get('type'))!='piggo':continue
        for key in changes:
            chunk,count=re.subn(r'(?m)^'+re.escape(key)+r'\s*=.*\n','',chunk)
            require(count<=1,'ambiguous Piggo key')
        # All inserted values use valid JSON literals except booleans, whose
        # lower-case JSON representation is also TOML. Headers are arrays.
        additions=''.join(key+' = '+json.dumps(value)+'\n' for key,value in changes.items())
        newline=chunk.index('\n')+1
        chunk=chunk[:newline]+additions+chunk[newline:]
        updated=(text[:header.start()]+chunk+text[end:]).encode()
        require(tomllib.loads(updated.decode())==expected,'unrelated configuration changed')
        return updated
    raise RuntimeError('Piggo section is missing')

def stage_bytes(target,body,mode,label=None):
    fd,name=tempfile.mkstemp(prefix=target.name+'.pending-',dir=target.parent)
    pending=Path(name)
    with os.fdopen(fd,'wb') as output:
        output.write(body);output.flush();os.fsync(output.fileno())
    pending.chmod(mode)
    if label:command('chcon',label,str(pending))
    return pending

def run(args):
    require(command('getenforce')=='Enforcing','SELinux must remain enforcing')
    require(digest(CONFIG)==args.config_sha256,'production configuration changed; review again')
    require(digest(SHARED)==args.shared_sha256,'shared program changed; review again')
    require(digest(args.artifact)==args.artifact_sha256,'candidate digest mismatch')
    require(not os.path.lexists(TARGET),'independent entry already exists; review an update separately')
    require(not os.path.lexists(UNIT) and not os.path.lexists(TIMER),'Piggo units already exist')
    original=CONFIG.read_bytes();updated=proposed(original)
    context=command('matchpathcon','-n',str(TARGET))
    require(context.split(':')[2]=='bin_t','unexpected executable context')
    report={'published':False,'target':str(TARGET),'artifact_sha256':args.artifact_sha256,
            'previous_config_sha256':args.config_sha256,'next_config_sha256':hashlib.sha256(updated).hexdigest(),
            'shared_program_unchanged':True,'assessment_enabled':False,'hr_release':'manual_review',
            'ratio_floor':6.5,'download_reserve':'100GiB','timer_enabled':False}
    if not args.apply:return report
    with open(CONFIG.parent/'deployment.lock','a+') as deployment,open(CONFIG.parent/'ptool.lock','a+') as config_lock:
        fcntl.flock(deployment,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(config_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        require(digest(CONFIG)==args.config_sha256 and digest(SHARED)==args.shared_sha256,'production changed before commit')
        require(not os.path.lexists(TARGET) and not os.path.lexists(UNIT) and not os.path.lexists(TIMER),'deployment destination changed')
        pending=stage_bytes(TARGET,args.artifact.read_bytes(),0o755,context)
        require(digest(pending)==args.artifact_sha256,'staged binary mismatch')
        fd,backup=tempfile.mkstemp(prefix='ptool.before-piggo-ratio-',suffix='.toml',dir=CONFIG.parent)
        with os.fdopen(fd,'wb') as output:output.write(original);output.flush();os.fsync(output.fileno())
        cfg_pending=stage_bytes(CONFIG,updated,0o600)
        os.replace(pending,TARGET);command('restorecon',str(TARGET));command('matchpathcon','-V',str(TARGET))
        require(digest(CONFIG)==args.config_sha256,'configuration changed before publish')
        os.replace(cfg_pending,CONFIG)
        for target,source in [(UNIT,args.service),(TIMER,args.timer)]:
            pending=stage_bytes(target,source.read_bytes(),0o644)
            os.replace(pending,target);command('restorecon',str(target))
        for folder in {CONFIG.parent,TARGET.parent,UNIT.parent}:
            fd=os.open(folder,os.O_RDONLY)
            try:os.fsync(fd)
            finally:os.close(fd)
        command('systemd-analyze','verify',str(UNIT))
        command('systemctl','daemon-reload')
        require(command('getenforce')=='Enforcing' and digest(SHARED)==args.shared_sha256,'shared runtime changed')
        require(digest(TARGET)==args.artifact_sha256 and CONFIG.read_bytes()==updated,'published content mismatch')
        report.update(published=True,backup=backup,config_sha256=digest(CONFIG))
    return report

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('artifact',type=Path)
    parser.add_argument('--artifact-sha256',required=True)
    parser.add_argument('--config-sha256',required=True)
    parser.add_argument('--shared-sha256',required=True)
    parser.add_argument('--service',type=Path,required=True)
    parser.add_argument('--timer',type=Path,required=True)
    parser.add_argument('--apply',action='store_true')
    try:print(json.dumps(run(parser.parse_args())))
    except Exception as error:
        print(json.dumps({'ok':False,'failure':str(error) if isinstance(error,RuntimeError) else type(error).__name__}))
        raise SystemExit(1)
