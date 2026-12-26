import hashlib
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('nicept_installer', Path(__file__).with_name('install-nicept-assessment.py'))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class NicePTInstallerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.shared, self.unit, self.artifact = [self.root / s for s in ('shared', 'unit.service', 'artifact')]
        self.shared.write_bytes(b'original shared binary')
        self.unit.write_text('[Service]\n' + m.OLD_EXEC + '\nTimeoutStartSec=15min\n')
        self.artifact.write_bytes(b'dedicated artifact')
        self.target = self.root / 'dedicated'
        self.calls = []

    def command(self, *args):
        self.calls.append(args)
        if args[0] == 'getenforce': return 'Enforcing'
        if args[0] == 'matchpathcon' and '-n' in args: return 'system_u:object_r:bin_t:s0'
        if args[0] == 'stat': return 'system_u:object_r:bin_t:s0'
        if args[:2] == ('systemctl', 'show'):
            p = args[3].split('=', 1)[1]
            return {'MainPID':'0','DropInPaths':'','ExecStart':str(self.target)+m.FLAGS,'TimeoutStartUSec':'15min'}[p]
        if args[:2] == ('systemctl', 'is-active'): return 'active'
        if args[:2] == ('systemctl', 'is-enabled'): return 'enabled'
        return ''

    def run_install(self, apply=False, **changes):
        args = dict(artifact=self.artifact, artifact_sha=m.digest(self.artifact), shared_sha=m.digest(self.shared),
                    unit_sha=m.digest(self.unit), apply=apply, target=self.target, shared=self.shared,
                    unit=self.unit, lock=self.root/'lock', backups=self.root/'backups')
        args.update(changes)
        with patch.object(m,'command',side_effect=self.command): return m.install(**args)

    def test_preflight_does_not_publish_or_reload(self):
        before = self.unit.read_bytes()
        r = self.run_install()
        self.assertFalse(r['published'])
        self.assertFalse(self.target.exists())
        self.assertEqual(self.unit.read_bytes(), before)
        self.assertFalse(any(c[0] in ('chcon','restorecon') or 'daemon-reload' in c for c in self.calls))

    def test_apply_labels_before_atomic_publication_and_preserves_shared(self):
        before = self.shared.read_bytes()
        r = self.run_install(True)
        self.assertTrue(r['unit_published'])
        self.assertEqual(self.shared.read_bytes(), before)
        self.assertEqual(self.target.read_bytes(), self.artifact.read_bytes())
        self.assertIn('--max-downloading 1', self.unit.read_text())
        self.assertIn('--free-pool-size 400GiB', self.unit.read_text())
        self.assertIn(m.OLD_EXEC, Path(r['backup']).read_text())
        self.assertFalse(any(c[:2] in [('systemctl','start'),('systemctl','restart')] for c in self.calls))
        self.assertLess(next(i for i,c in enumerate(self.calls) if c[0]=='chcon'),next(i for i,c in enumerate(self.calls) if c[0]=='restorecon'))

    def test_rejects_intervening_shared_deployment_without_publication(self):
        with self.assertRaisesRegex(RuntimeError,'Shared binary changed'):
            self.run_install(True, shared_sha='0'*64)
        self.assertFalse(self.target.exists())
        self.assertIn(m.OLD_EXEC, self.unit.read_text())

    def test_running_cycle_or_existing_target_cannot_be_overwritten(self):
        original = self.command
        def running(*args):
            if '--property=MainPID' in args: return '42'
            return original(*args)
        with patch.object(self,'command',side_effect=running):
            with self.assertRaisesRegex(RuntimeError,'Cycle running'): self.run_install(True)
        self.target.write_bytes(b'some other release')
        with self.assertRaisesRegex(RuntimeError,'already exists'): self.run_install(True)
        self.assertEqual(self.target.read_bytes(),b'some other release')

if __name__ == '__main__': unittest.main()
