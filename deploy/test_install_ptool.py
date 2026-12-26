import fcntl
import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    'installer', Path(__file__).with_name('install-ptool.py'))
installer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(installer)


class InstallTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.target = self.root / 'ptool'
        self.target.write_bytes(b'old binary')
        self.target.chmod(0o755)
        self.source = self.root / 'artifact'
        self.source.write_bytes(b'new binary')
        self.lock = self.root / 'deployment.lock'
        self.old_sha = installer.digest(self.target)
        self.new_sha = installer.digest(self.source)
        self.context = 'system_u:object_r:bin_t:s0'
        self.labels = {}
        self.calls = []
        self.commands = patch.object(installer, 'command', side_effect=self.command)
        self.commands.start()
        self.addCleanup(self.commands.stop)

    def command(self, *args):
        self.calls.append(args)
        if args[0] == 'getenforce':
            return 'Enforcing'
        if args[0] == 'file':
            machine = os.uname().machine.lower()
            architecture = 'aarch64' if machine in ('arm64', 'aarch64') else 'x86-64'
            return 'ELF 64-bit LSB executable, {}'.format(architecture)
        if args[:2] == ('matchpathcon', '-n'):
            return self.context
        if args[0] == 'chcon':
            self.labels[Path(args[2]).stat().st_ino] = args[1]
        if args[0] == 'stat':
            return self.labels.get(Path(args[-1]).stat().st_ino, 'user_home_t')
        return ''

    def run_install(self, apply=True, expected_context='bin_t'):
        return installer.install(self.source, self.old_sha, self.new_sha,
                                 apply, self.target, self.lock,
                                 expected_context=expected_context)

    def test_preview_does_not_replace_or_relabel(self):
        result = self.run_install(False)
        self.assertFalse(result['published'])
        self.assertEqual(installer.digest(self.target), self.old_sha)
        self.assertFalse(any(c[0] in ('chcon', 'restorecon') for c in self.calls))
        self.assertFalse(list(self.root.glob('ptool.*')))

    def test_inode_is_labeled_before_publish_and_backup_is_preserved(self):
        replace = os.replace

        def checked_replace(source, target):
            self.assertEqual(self.labels[Path(source).stat().st_ino], self.context)
            self.assertEqual(installer.digest(self.target), self.old_sha)
            replace(source, target)

        with patch.object(installer.os, 'replace', side_effect=checked_replace):
            result = self.run_install()
        self.assertTrue(result['published'])
        self.assertEqual(installer.digest(self.target), self.new_sha)
        self.assertEqual(installer.digest(Path(result['backup'])), self.old_sha)
        self.assertEqual(self.target.stat().st_mode & 0o777, 0o755)
        self.assertIn(('restorecon', str(self.target)), self.calls)
        self.assertFalse(list(self.root.glob('ptool.pending-*')))

    def test_changed_production_sha_refuses_publish(self):
        self.target.write_bytes(b'another deployment')
        with self.assertRaisesRegex(RuntimeError, 'Production SHA changed'):
            self.run_install()
        self.assertEqual(self.target.read_bytes(), b'another deployment')

    def test_wrong_artifact_sha_refuses_publish(self):
        self.source.write_bytes(b'corrupt artifact')
        with self.assertRaisesRegex(RuntimeError, 'Artifact SHA mismatch'):
            self.run_install()
        self.assertEqual(installer.digest(self.target), self.old_sha)

    def test_foreign_executable_format_refuses_publish(self):
        command = self.command

        def foreign_artifact(*args):
            if args[0] == 'file' and args[-1] == str(self.source):
                return 'Mach-O 64-bit arm64 executable'
            return command(*args)

        with patch.object(installer, 'command', side_effect=foreign_artifact):
            with self.assertRaisesRegex(RuntimeError, 'not a Linux ELF'):
                self.run_install()
        self.assertEqual(installer.digest(self.target), self.old_sha)

    def test_failed_label_does_not_publish(self):
        command = self.command

        def failed_label(*args):
            if args[0] == 'chcon':
                raise RuntimeError('chcon failed')
            return command(*args)

        with patch.object(installer, 'command', side_effect=failed_label):
            with self.assertRaisesRegex(RuntimeError, 'published=False'):
                self.run_install()
        self.assertEqual(installer.digest(self.target), self.old_sha)
        self.assertFalse(list(self.root.glob('ptool.pending-*')))

    def test_changed_inode_during_staging_refuses_publish(self):
        command = self.command

        def intervening_deployment(*args):
            if args[0] == 'chcon':
                replacement = self.root / 'another'
                replacement.write_bytes(b'another deployment')
                os.replace(replacement, self.target)
            return command(*args)

        with patch.object(installer, 'command', side_effect=intervening_deployment):
            with self.assertRaisesRegex(RuntimeError, 'Backup SHA mismatch'):
                self.run_install()
        self.assertEqual(self.target.read_bytes(), b'another deployment')

    def test_busy_lock_refuses_publish(self):
        with self.lock.open('w') as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(RuntimeError, 'holds the lock'):
                self.run_install()
        self.assertEqual(installer.digest(self.target), self.old_sha)

    def test_post_publish_failure_reports_backup_without_blind_rollback(self):
        command = self.command

        def failed_restore(*args):
            if args[0] == 'restorecon':
                raise RuntimeError('restorecon failed')
            return command(*args)

        with patch.object(installer, 'command', side_effect=failed_restore):
            with self.assertRaisesRegex(RuntimeError, 'published=True; backup='):
                self.run_install()
        self.assertEqual(installer.digest(self.target), self.new_sha)
        self.assertEqual(self.labels[self.target.stat().st_ino], self.context)
        self.assertEqual(installer.digest(next(self.root.glob('ptool.before-*'))),
                         self.old_sha)

    def test_non_executable_target_can_require_its_persistent_context(self):
        self.context = 'system_u:object_r:lib_t:s0'
        result = self.run_install(expected_context='lib_t')
        self.assertTrue(result['published'])
        self.assertEqual(self.labels[self.target.stat().st_ino], self.context)

    def test_invalid_context_is_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'simple SELinux type'):
            self.run_install(expected_context='bin_t; restorecon /')


if __name__ == '__main__':
    unittest.main()
