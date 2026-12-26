import importlib.util
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('piggo_installer', Path(__file__).with_name('install-piggo-ratio.py'))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


class PiggoInstallerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.paths = {name: self.root / name for name in ('CONFIG', 'SHARED', 'TARGET', 'UNIT', 'TIMER', 'ARCHIVE')}
        self.paths['CONFIG'].write_text('''title = 'other global setting'
[[sites]]
type = 'qingwa'
cookie = 'other private cookie'
[[sites]]
type = 'piggo'
cookie = 'legacy private cookie'
brushTorrentMaxSizeLimit = '2GiB'
brushMaxDiskSize = '1TiB'
brushAllowPaid = false
[[sites]]
type = 'iloli'
assessmentEnabled = true
''')
        self.paths['SHARED'].write_bytes(b'unchanged shared binary')
        self.paths['ARCHIVE'].write_text("[[sites]]\nname = 'piggo'\ntype = 'piggo-api'\nhttpHeaders = [['Authorization', 'Bearer " + 'a' * 32 + "']]\n")
        self.artifact = self.root / 'artifact'
        self.artifact.write_bytes(b'independent artifact')
        self.service = self.root / 'candidate.service'
        self.service.write_text('[Service]\nExecStart=/usr/local/bin/ptool-piggo-ratio\n')
        self.timer = self.root / 'candidate.timer'
        self.timer.write_text('[Timer]\nOnUnitInactiveSec=5min\n')
        self.calls = []
        for name, value in self.paths.items():
            p = patch.object(m, name, value)
            p.start()
            self.addCleanup(p.stop)

    def command(self, *args):
        self.calls.append(args)
        if args == ('getenforce',):
            return 'Enforcing'
        if args[:2] == ('matchpathcon', '-n'):
            return 'system_u:object_r:bin_t:s0'
        return ''

    def install(self, apply=False, **changes):
        values = dict(artifact=self.artifact, artifact_sha256=m.digest(self.artifact),
                      config_sha256=m.digest(m.CONFIG), shared_sha256=m.digest(m.SHARED),
                      service=self.service, timer=self.timer, apply=apply)
        values.update(changes)
        with patch.object(m, 'command', side_effect=self.command):
            return m.run(SimpleNamespace(**values))

    def test_only_piggo_changes_and_bounds_survive(self):
        before = m.tomllib.loads(m.CONFIG.read_text())
        after = m.tomllib.loads(m.proposed(m.CONFIG.read_bytes()).decode())
        self.assertEqual(after['sites'][0], before['sites'][0])
        self.assertEqual(after['sites'][2], before['sites'][2])
        row = m.piggo(after)
        self.assertEqual(row['type'], 'piggo-api')
        self.assertEqual(row['brushAccountMinRatio'], 6.5)
        self.assertEqual(row['brushRatioMaxAdds'], 1)
        self.assertEqual(row['brushMaxDiskSize'], '1TiB')
        self.assertEqual(row['brushTorrentMaxSizeLimit'], '2GiB')
        self.assertFalse(row['brushAllowPaid'])

    def test_preflight_does_not_write_or_reload(self):
        before = m.CONFIG.read_bytes()
        result = self.install()
        self.assertFalse(result['published'])
        self.assertEqual(m.CONFIG.read_bytes(), before)
        self.assertFalse(m.TARGET.exists())
        self.assertEqual(sorted(p.name for p in self.root.iterdir()),
                         sorted(['CONFIG', 'SHARED', 'ARCHIVE', 'artifact', 'candidate.service', 'candidate.timer']))

    def test_apply_preserves_shared_and_disables_timer_until_verification(self):
        before, shared = m.CONFIG.read_bytes(), m.SHARED.read_bytes()
        result = self.install(True)
        self.assertTrue(result['published'])
        self.assertEqual(m.SHARED.read_bytes(), shared)
        self.assertEqual(m.TARGET.read_bytes(), self.artifact.read_bytes())
        self.assertEqual(Path(result['backup']).read_bytes(), before)
        self.assertEqual(m.CONFIG.stat().st_mode & 0o777, 0o600)
        self.assertFalse(result['timer_enabled'])
        self.assertFalse(any(c[:2] in [('systemctl', 'enable'), ('systemctl', 'start')] for c in self.calls))

    def test_conflicting_hashes_fail_before_publication(self):
        for field in ('config_sha256', 'shared_sha256', 'artifact_sha256'):
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                self.install(True, **{field: '0' * 64})
        self.assertFalse(m.TARGET.exists())

    def test_bad_token_assessment_and_existing_target_fail_closed(self):
        original = m.CONFIG.read_text()
        m.CONFIG.write_text(original.replace("type = 'piggo'", "type = 'piggo'\nassessmentEnabled = true"))
        with self.assertRaisesRegex(RuntimeError, 'assessment'):
            self.install(True)
        m.CONFIG.write_text(original)
        m.ARCHIVE.write_text(m.ARCHIVE.read_text().replace('Bearer ', 'invalid '))
        with self.assertRaisesRegex(RuntimeError, 'token'):
            self.install(True)
        m.TARGET.write_bytes(b'existing worker')
        with self.assertRaisesRegex(RuntimeError, 'already exists'):
            self.install(True)
        self.assertEqual(m.TARGET.read_bytes(), b'existing worker')


if __name__ == '__main__':
    unittest.main()
