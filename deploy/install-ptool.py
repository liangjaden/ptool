#!/usr/bin/env python3
"""Guarded installer for the shared SELinux-enabled production host.

Run on the server. Default is verification only; --apply publishes the artifact.
It never executes ptool, edits configuration, or starts/stops services.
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


TARGET = Path('/home/workplace/ptool')
LOCK = Path('/root/.config/ptool/deployment.lock')


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def command(*args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=30)
    require(result.returncode == 0, '{} failed'.format(args[0]))
    return result.stdout.strip()


def digest(path):
    require(stat.S_ISREG(path.lstat().st_mode), 'Expected a regular non-symlink file')
    with path.open('rb') as stream:
        value = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(chunk)
        return value.hexdigest()


def identity(path):
    info = path.lstat()
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, info.st_mode, info.st_uid, info.st_gid)


def sync_file(path):
    with path.open('rb') as stream:
        os.fsync(stream.fileno())


def executable_signature(path):
    """Return a Linux executable signature and reject foreign binaries."""
    signature = command('file', '-Lb', str(path))
    require(signature.startswith('ELF '),
            'Executable is not a Linux ELF binary: {}'.format(signature))
    machine = os.uname().machine.lower()
    aliases = {
        'x86_64': ('x86-64', 'x86_64'),
        'amd64': ('x86-64', 'x86_64'),
        'aarch64': ('aarch64', 'ARM aarch64'),
        'arm64': ('aarch64', 'ARM aarch64'),
        'armv7l': ('ARM', 'arm'),
    }.get(machine, (machine,))
    require(any(alias.lower() in signature.lower() for alias in aliases),
            'Executable architecture does not match host {}: {}'.format(machine, signature))
    return signature


def temporary(target, suffix):
    fd, name = tempfile.mkstemp(prefix=target.name + suffix, dir=str(target.parent))
    os.close(fd)
    return Path(name)


def install(source, current_sha, artifact_sha, apply=False, target=TARGET, lock=LOCK,
            expected_context='bin_t'):
    for value in (current_sha, artifact_sha):
        require(re.fullmatch('[0-9a-f]{64}', value), 'Expected a lowercase SHA-256')
    require(re.fullmatch('[A-Za-z0-9_]+', expected_context),
            'Expected a simple SELinux type')
    # A separate lock serializes cooperating deployers without taking the client
    # task lock. The hash/inode checks also detect intervening external installs.
    fd = os.open(str(lock), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'r+') as guard:
        try:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('Another deployment holds the lock') from None

        require(command('getenforce') == 'Enforcing', 'SELinux must remain Enforcing')
        before = identity(target)
        require(digest(target) == current_sha, 'Production SHA changed; review before retrying')
        require(digest(source) == artifact_sha, 'Artifact SHA mismatch')
        target_signature = executable_signature(target)
        artifact_signature = executable_signature(source)
        require(identity(target) == before, 'Production file changed during verification')
        expected = command('matchpathcon', '-n', str(target))
        # Use the target's persistent mapping. Never create/change that mapping
        # here or infer a suitable type from the staging directory.
        require(len(expected.split(':')) >= 4 and expected.split(':')[2] == expected_context,
                'Persistent SELinux context must be reviewed')
        command('matchpathcon', '-V', str(target))
        report = {'target': str(target), 'previous_sha256': current_sha,
                  'artifact_sha256': artifact_sha, 'expected_context': expected,
                  'target_signature': target_signature,
                  'artifact_signature': artifact_signature,
                  'selinux': 'Enforcing', 'published': False, 'backup': None}
        if not apply:
            return report

        pending = temporary(target, '.pending-')
        try:
            shutil.copyfile(str(source), str(pending))
            require(digest(pending) == artifact_sha, 'Staged artifact SHA mismatch')
            info = target.stat()
            os.chown(str(pending), info.st_uid, info.st_gid)
            os.chmod(str(pending), stat.S_IMODE(info.st_mode))
            # Label the new inode BEFORE rename so systemd never sees user_home_t.
            command('chcon', expected, str(pending))
            require(command('stat', '-c', '%C', str(pending)) == expected,
                    'Staged SELinux context mismatch')
            sync_file(pending)

            backup = temporary(target, '.before-')
            report['backup'] = str(backup)
            shutil.copy2(str(target), str(backup))
            require(digest(backup) == current_sha, 'Backup SHA mismatch')
            sync_file(backup)
            require(identity(target) == before and digest(target) == current_sha,
                    'Production changed before publish; installation cancelled')
            require(command('getenforce') == 'Enforcing', 'SELinux enforcement changed')
            require(command('matchpathcon', '-n', str(target)) == expected,
                    'Persistent context changed before publish')
            command('matchpathcon', '-V', str(target))
            os.replace(str(pending), str(target))
            report['published'] = True
            directory_fd = os.open(str(target.parent), os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            command('restorecon', str(target))
            command('matchpathcon', '-V', str(target))
            require(command('stat', '-c', '%C', str(target)) == expected,
                    'Published SELinux context mismatch')
            require(digest(target) == artifact_sha, 'Published SHA mismatch')
            require(command('getenforce') == 'Enforcing', 'SELinux enforcement changed')
            return report
        except Exception as error:
            # Keep the backup and disclose whether rename already happened.
            # Blind rollback could overwrite a concurrent, newer deployment.
            raise RuntimeError('{}; published={}; backup={}'.format(
                error, report['published'], report['backup'])) from None
        finally:
            if pending.exists():
                pending.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifact', type=Path)
    parser.add_argument('--expected-current-sha', required=True)
    parser.add_argument('--expected-artifact-sha', required=True)
    parser.add_argument('--target', type=Path, default=TARGET,
                        help='Executable path to publish (default: shared /home/workplace/ptool)')
    parser.add_argument('--expected-context', default='bin_t',
                        help='SELinux type required at the target (default: bin_t)')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    try:
        require(os.geteuid() == 0, 'Run as root on the production server')
        result = install(args.artifact, args.expected_current_sha,
                         args.expected_artifact_sha, args.apply, target=args.target,
                         expected_context=args.expected_context)
    except Exception as error:
        print(json.dumps({'ok': False, 'error': str(error)}))
        return 1
    print(json.dumps({'ok': True, **result}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
