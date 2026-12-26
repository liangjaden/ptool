#!/usr/bin/env python3
"""Publish the dedicated NicePT entry and unit without replacing shared ptool.

Default is read-only preflight. --apply backs up the unit, atomically publishes
both files with verified SELinux labels, and reloads units. It never starts a
cycle, restarts daemons, changes the timer, or operates on qB tasks.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile

TARGET = Path('/usr/local/bin/ptool-nicept-assessment')
SHARED = Path('/home/workplace/ptool')
UNIT = Path('/etc/systemd/system/nicept-assessment.service')
LOCK = Path('/root/.config/ptool/deployment.lock')
BACKUPS = Path('/home/workplace/ptool-backups')
OLD_EXEC = 'ExecStart=/home/workplace/ptool assessment local nicept --timeout 30 --metadata-timeout 60s --lock-wait 5m'
FLAGS = ' assessment local nicept --timeout 30 --metadata-timeout 60s --lock-wait 5m --torrent-max-size 100GiB --free-pool-size 400GiB --max-disk-size 600GiB --max-downloading 1 --max-open-hr 16 --min-ratio 1.2 --priority bonus-bootstrap'

def require(ok, message):
    if not ok:
        raise RuntimeError(message)

def command(*args):
    r = subprocess.run(args, capture_output=True, text=True, timeout=30)
    require(r.returncode == 0, args[0] + ' failed')
    return r.stdout.strip()

def prop(name):
    return command('systemctl', 'show', 'nicept-assessment.service', '--property=' + name, '--value')

def digest(path):
    require(stat.S_ISREG(path.lstat().st_mode), 'Expected regular non-symlink file')
    return hashlib.sha256(path.read_bytes()).hexdigest()

def identity(path):
    s = path.lstat()
    return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_mode)

def fsync(path):
    with path.open('rb') as stream:
        os.fsync(stream.fileno())

def sync_dir(path):
    fd = os.open(str(path), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

def temporary(parent, suffix=''):
    fd, name = tempfile.mkstemp(prefix='.nicept-publish-', suffix=suffix, dir=str(parent))
    os.close(fd)
    return Path(name)

def install(artifact, artifact_sha, shared_sha, unit_sha, apply=False,
            target=TARGET, shared=SHARED, unit=UNIT, lock=LOCK, backups=BACKUPS):
    for value in (artifact_sha, shared_sha, unit_sha):
        require(re.fullmatch('[0-9a-f]{64}', value), 'Invalid expected digest')
    report = {'published': False, 'unit_published': False, 'shared_binary_replaced': False,
              'target': str(target), 'artifact_sha256': artifact_sha,
              'previous_unit_sha256': unit_sha, 'backup': None,
              'manual_live_invoked': False, 'timer_changed': False,
              'ordinary_daemon_restarted': False, 'trial_max_downloading': 1}
    fd = os.open(str(lock), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'r+') as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(command('getenforce') == 'Enforcing', 'SELinux must remain Enforcing')
        require(digest(shared) == shared_sha, 'Shared binary changed; inspect before retry')
        command('matchpathcon', '-V', str(shared))
        require(digest(unit) == unit_sha, 'Service unit changed; inspect before retry')
        original_identity = identity(unit)
        old = unit.read_text()
        require(old.splitlines().count(OLD_EXEC) == 1 and len(re.findall(r'^ExecStart=', old, re.M)) == 1,
                'Unexpected service command')
        require(prop('MainPID') == '0' and prop('DropInPaths') == '', 'Cycle running or unit overridden')
        require(command('systemctl', 'is-active', 'nicept-assessment.timer') == 'active', 'Timer not active')
        require(command('systemctl', 'is-enabled', 'nicept-assessment.timer') == 'enabled', 'Timer not enabled')
        require(digest(artifact) == artifact_sha, 'Artifact checksum mismatch')
        require(not target.exists() and not target.is_symlink(), 'Dedicated target already exists; inspect before update')
        expected = command('matchpathcon', '-n', str(target))
        require(len(expected.split(':')) >= 4 and expected.split(':')[2] == 'bin_t', 'Dedicated executable context not bin_t')
        report.update({'selinux': 'Enforcing', 'expected_context': expected,
                       'previous_shared_sha256': shared_sha})
        if not apply:
            return report
        staged, staged_unit = temporary(target.parent), temporary(unit.parent, '.service')
        try:
            shutil.copyfile(artifact, staged)
            os.chmod(staged, 0o755)
            require(digest(staged) == artifact_sha, 'Staged artifact mismatch')
            command('chcon', expected, str(staged))
            require(command('stat', '-c', '%C', str(staged)) == expected, 'Staged label mismatch')
            fsync(staged)
            new = old.replace(OLD_EXEC, 'ExecStart=' + str(target) + FLAGS)
            staged_unit.write_text(new)
            shutil.copymode(unit, staged_unit)
            fsync(staged_unit)
            backups.mkdir(mode=0o700, exist_ok=True)
            backup = temporary(backups, '.service')
            shutil.copy2(unit, backup)
            require(digest(backup) == unit_sha, 'Unit backup mismatch')
            fsync(backup)
            report['backup'] = str(backup)
            require(identity(unit) == original_identity and digest(unit) == unit_sha,
                    'Service unit changed before publication')
            require(digest(shared) == shared_sha, 'Shared binary changed before publication')
            require(prop('MainPID') == '0' and prop('DropInPaths') == '', 'Cycle started during preparation')
            require(not target.exists(), 'Dedicated target appeared during preparation')
            require(command('getenforce') == 'Enforcing', 'SELinux changed before publication')
            os.replace(staged, target)
            report['published'] = True
            sync_dir(target.parent)
            command('restorecon', str(target))
            command('matchpathcon', '-V', str(target))
            require(command('stat', '-c', '%C', str(target)) == expected, 'Published label mismatch')
            command('systemd-analyze', 'verify', str(staged_unit))
            require(identity(unit) == original_identity and digest(unit) == unit_sha and prop('MainPID') == '0',
                    'Unit changed or cycle started before switch')
            os.replace(staged_unit, unit)
            report['unit_published'] = True
            sync_dir(unit.parent)
            command('restorecon', str(unit))
            command('systemctl', 'daemon-reload')
            loaded = prop('ExecStart')
            require(str(target) in loaded and '--priority bonus-bootstrap' in loaded and '--max-downloading 1' in loaded,
                    'Loaded command does not match trial policy')
            require(digest(target) == artifact_sha and digest(shared) == shared_sha, 'Post-publication checksum mismatch')
            require(command('getenforce') == 'Enforcing', 'SELinux changed after publication')
            require(prop('TimeoutStartUSec') == '15min', 'Cycle timeout changed')
            require(command('systemctl', 'is-active', 'nicept-assessment.timer') == 'active', 'Timer no longer active')
            require(command('systemctl', 'is-enabled', 'nicept-assessment.timer') == 'enabled', 'Timer no longer enabled')
            report['new_unit_sha256'] = digest(unit)
            return report
        except Exception as error:
            raise RuntimeError(str(error) + '; publication=' + json.dumps(report)) from None
        finally:
            for p in (staged, staged_unit):
                if p.exists():
                    p.unlink()

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('artifact', type=Path)
    p.add_argument('--expected-artifact-sha', required=True)
    p.add_argument('--expected-shared-sha', required=True)
    p.add_argument('--expected-unit-sha', required=True)
    p.add_argument('--apply', action='store_true')
    a = p.parse_args()
    try:
        require(os.geteuid() == 0, 'Run as root')
        report = install(a.artifact, a.expected_artifact_sha, a.expected_shared_sha, a.expected_unit_sha, a.apply)
    except Exception as e:
        print(json.dumps({'ok': False, 'error': str(e)}))
        return 1
    print(json.dumps({'ok': True, **report}))
    return 0

if __name__ == '__main__':
    raise SystemExit(main())
