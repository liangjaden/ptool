#!/usr/bin/env python3
"""Guarded independent Qingwa install. Default verifies only; --apply publishes.

Only Qingwa's opt-in and legacy scheduler entries change. Existing seeding
tasks, the shared executable, other site settings and timers remain intact.
The new timer is installed disabled for a final authenticated read-only check.
"""
import argparse
import copy
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import tempfile
try:
    import tomllib
except ImportError:
    import tomli as tomllib

CONFIG = Path('/root/.config/ptool/ptool.toml')
SHARED = Path('/home/workplace/ptool')
DAEMON = Path('/home/workplace/ptool_daemon.sh')
TARGET = Path('/usr/local/bin/ptool-qingwa-retention')
UNIT = Path('/etc/systemd/system/qingwa-retention.service')
TIMER = Path('/etc/systemd/system/qingwa-retention.timer')

def require(value, reason):
    if not value:
        raise RuntimeError(reason)

def digest(path):
    require(path.is_file() and not path.is_symlink(), 'expected a regular file')
    return hashlib.sha256(path.read_bytes()).hexdigest()

def command(*args):
    r = subprocess.run(args, capture_output=True, text=True, timeout=30)
    require(r.returncode == 0, args[0] + ' verification failed')
    return r.stdout.strip()

def qingwa(document):
    rows = [s for s in document['sites'] if s.get('name', s.get('type')) == 'qingwa']
    require(len(rows) == 1, 'ambiguous Qingwa configuration')
    return rows[0]

def proposed_config(original):
    before = tomllib.loads(original.decode())
    row = qingwa(before)
    require(row.get('type') in ('qingwa', 'qingwapt'), 'Qingwa adapter changed')
    require(not row.get('assessmentEnabled') and not row.get('assessmentOnly'), 'Qingwa assessment cannot be bypassed')
    require(row.get('brushMaxDiskSize') == '1TiB' and row.get('brushTorrentMaxSizeLimit') == '1GiB', 'Qingwa resource bounds changed')
    expected = copy.deepcopy(before)
    qingwa(expected)['brushQingwaProgress'] = True
    text = original.decode()
    for m in re.finditer(r'(?ms)^\[\[sites\]\][^\n]*\n.*?(?=^\[\[|\Z)', text):
        block = m.group()
        parsed = tomllib.loads(block)['sites'][0]
        if parsed.get('name', parsed.get('type')) != 'qingwa':
            continue
        block, count = re.subn(r'(?m)^brushQingwaProgress\s*=.*\n', '', block)
        require(count <= 1, 'ambiguous Qingwa opt-in')
        offset = block.index('\n') + 1
        block = block[:offset] + 'brushQingwaProgress = true\n' + block[offset:]
        updated = (text[:m.start()] + block + text[m.end():]).encode()
        require(tomllib.loads(updated.decode()) == expected, 'unrelated configuration changed')
        return updated
    raise RuntimeError('missing Qingwa section')

def proposed_daemon(original):
    text = original.decode()
    matches = list(re.finditer(r'(?m)^BRUSH_SITES=\(([^\n)]*)\)', text))
    require(len(matches) == 1, 'legacy brush schedule changed')
    m = matches[0]
    sites = shlex.split(m.group(1))
    require(sites.count('qingwa') == 1, 'Qingwa legacy brush ownership changed')
    updated = text[:m.start()] + 'BRUSH_SITES=(' + ' '.join('"'+s+'"' for s in sites if s != 'qingwa') + ')' + text[m.end():]
    updated, count = re.subn(r'(?m)^\s*\["qingwa"\]="[^"\n]*"[^\n]*\n', '', updated)
    require(count == 1, 'Qingwa legacy official-seeding schedule changed')
    # No other site's bytes are rewritten.
    return updated.encode()

def legacy_processes():
    found = []
    for path in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            args = path.read_bytes().split(b'\0')
            if str(DAEMON).encode() in args[:2]:
                found.append(int(path.parent.name))
        except (OSError, ValueError):
            continue
    return found

def stage(path, body, mode, label=None):
    fd, name = tempfile.mkstemp(prefix='.'+path.name+'.pending-', dir=path.parent)
    with os.fdopen(fd, 'wb') as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    pending = Path(name)
    pending.chmod(mode)
    if label:
        command('chcon', label, str(pending))
    return pending

def run(args):
    require(command('getenforce') == 'Enforcing', 'SELinux must remain Enforcing')
    require(digest(CONFIG) == args.config_sha256, 'configuration changed; review before retrying')
    require(digest(SHARED) == args.shared_sha256, 'shared binary changed; review before retrying')
    require(digest(DAEMON) == args.daemon_sha256, 'legacy scheduler changed; review before retrying')
    require(digest(args.artifact) == args.artifact_sha256, 'artifact digest mismatch')
    require(not any(os.path.lexists(p) for p in (TARGET, UNIT, TIMER)), 'Qingwa destination already exists; review partial installation')
    require(not legacy_processes(), 'legacy scheduler is running; a coordinated handoff is required')
    original, daemon = CONFIG.read_bytes(), DAEMON.read_bytes()
    config_next, daemon_next = proposed_config(original), proposed_daemon(daemon)
    label = command('matchpathcon', '-n', str(TARGET))
    require(label.split(':')[2] == 'bin_t', 'unexpected persistent executable context')
    report = dict(published=False, target=str(TARGET), artifact_sha256=args.artifact_sha256,
                  previous_config_sha256=args.config_sha256, next_config_sha256=hashlib.sha256(config_next).hexdigest(),
                  previous_daemon_sha256=args.daemon_sha256, next_daemon_sha256=hashlib.sha256(daemon_next).hexdigest(),
                  shared_program_unchanged=True, legacy_daemon_restarted=False, timer_enabled=False, backups={})
    if not args.apply:
        return report
    staged = []
    try:
        with open(CONFIG.parent/'deployment.lock', 'a+') as deployment, open(CONFIG.parent/'ptool.lock', 'a+') as cfg_lock, open(CONFIG.parent/'client-local.lock', 'a+') as client_lock:
            for lock in (deployment, cfg_lock, client_lock):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            require(digest(CONFIG) == args.config_sha256 and digest(SHARED) == args.shared_sha256 and digest(DAEMON) == args.daemon_sha256, 'production changed before commit')
            require(not legacy_processes(), 'legacy scheduler started during handoff')
            require(not any(os.path.lexists(p) for p in (TARGET, UNIT, TIMER)), 'deployment destination changed')
            daemon_label = command('stat', '-c', '%C', str(DAEMON))
            for path, body in ((CONFIG, original), (DAEMON, daemon)):
                fd, name = tempfile.mkstemp(prefix=path.name+'.before-qingwa-', dir=CONFIG.parent)
                with os.fdopen(fd, 'wb') as f:
                    f.write(body); f.flush(); os.fsync(f.fileno())
                report['backups'][str(path)] = name
            writes = [(TARGET, args.artifact.read_bytes(), 0o755, label),
                      (CONFIG, config_next, 0o600, None),
                      (DAEMON, daemon_next, stat.S_IMODE(DAEMON.stat().st_mode), daemon_label),
                      (UNIT, args.service.read_bytes(), 0o644, None),
                      (TIMER, args.timer.read_bytes(), 0o644, None)]
            for path, body, mode, context in writes:
                staged.append((path, stage(path, body, mode, context)))
            require(digest(staged[0][1]) == args.artifact_sha256, 'staged binary digest mismatch')
            require(command('getenforce') == 'Enforcing', 'SELinux changed before publish')
            require(digest(CONFIG) == args.config_sha256 and digest(DAEMON) == args.daemon_sha256, 'production changed before rename')
            # Remove the legacy admission paths before activating the new one.
            for path, pending in sorted(staged, key=lambda pair: 0 if pair[0] == DAEMON else 1):
                os.replace(pending, path)
                report['published'] = True
                if path != DAEMON:
                    command('restorecon', str(path))
            for folder in {p.parent for p, _ in staged}:
                fd = os.open(folder, os.O_RDONLY)
                try: os.fsync(fd)
                finally: os.close(fd)
            command('matchpathcon', '-V', str(TARGET))
            require(digest(TARGET) == args.artifact_sha256 and digest(SHARED) == args.shared_sha256, 'published binary verification failed')
            command('systemd-analyze', 'verify', str(UNIT))
            command('systemctl', 'daemon-reload')
            require(command('getenforce') == 'Enforcing', 'SELinux changed during installation')
            report['context'] = command('stat', '-c', '%C', str(TARGET))
            return report
    except Exception as e:
        raise RuntimeError(str(e)+'; partial_report='+json.dumps(report)) from None
    finally:
        for _, pending in staged:
            if pending.exists(): pending.unlink()

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('artifact', type=Path)
    for name in ('config', 'shared', 'daemon', 'artifact'):
        p.add_argument('--'+name+'-sha256', required=True)
    p.add_argument('--service', type=Path, required=True)
    p.add_argument('--timer', type=Path, required=True)
    p.add_argument('--apply', action='store_true')
    print(json.dumps(run(p.parse_args()), ensure_ascii=False))

if __name__ == '__main__':
    main()
