import importlib.util
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('qingwa_install', Path(__file__).with_name('install-qingwa-retention.py'))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class QingwaInstallerTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.paths = {key: self.root/key for key in ('CONFIG','SHARED','DAEMON','TARGET','UNIT','TIMER')}
        for key, value in self.paths.items():
            p = patch.object(m,key,value); p.start(); self.addCleanup(p.stop)
        m.CONFIG.write_text("""title = 'unchanged global setting'
[[sites]]
type = 'ilolicon'
cookie = 'private other cookie'
[[sites]]
type = 'qingwa'
cookie = 'private Qingwa cookie'
brushMaxDiskSize = '1TiB'
brushTorrentMaxSizeLimit = '1GiB'
brushAllowNoneFree = false
officialSeedingSize = '1TiB'
[[sites]]
type = 'piggo-api'
brushAccountMinRatio = 6.5
""")
        m.SHARED.write_bytes(b'unchanged shared executable')
        m.DAEMON.write_text('''#!/bin/bash
declare -A SEEDING_SCHEDULE=(
    ["qingwa"]="02:00:15:1" # Qingwa
    ["hh"]="14:10:15:2" # must remain
)
BRUSH_SITES=("ilolicon" "zmpt" "qingwa" "piggo" "hh")
echo unchanged
''')
        m.DAEMON.chmod(0o755)
        self.artifact = self.root/'artifact';self.artifact.write_bytes(b'new independent executable')
        self.service = self.root/'candidate-service.txt';self.service.write_text('[Service]\nExecStart=/usr/local/bin/ptool-qingwa-retention\n')
        self.timer = self.root/'candidate-timer.txt';self.timer.write_text('[Timer]\nOnUnitInactiveSec=5min\n')
        self.calls=[]
        p=patch.object(m,'legacy_processes',return_value=[]);p.start();self.addCleanup(p.stop)
        p=patch.object(m,'command',side_effect=self.command);p.start();self.addCleanup(p.stop)

    def command(self,*args):
        self.calls.append(args)
        if args==('getenforce',):return 'Enforcing'
        if args[:2]==('matchpathcon','-n') or args[:3]==('stat','-c','%C'):return 'system_u:object_r:bin_t:s0'
        return ''

    def install(self,apply=False,**kwargs):
        values=dict(artifact=self.artifact,service=self.service,timer=self.timer,
                    config_sha256=m.digest(m.CONFIG),shared_sha256=m.digest(m.SHARED),
                    daemon_sha256=m.digest(m.DAEMON),artifact_sha256=m.digest(self.artifact),apply=apply)
        values.update(kwargs)
        return m.run(SimpleNamespace(**values))

    def test_only_qingwa_opt_in_changes(self):
        before=m.tomllib.loads(m.CONFIG.read_text());after=m.tomllib.loads(m.proposed_config(m.CONFIG.read_bytes()).decode())
        expected=m.copy.deepcopy(before);m.qingwa(expected)['brushQingwaProgress']=True
        self.assertEqual(after,expected)
        self.assertFalse(m.qingwa(after)['brushAllowNoneFree'])
        self.assertEqual(m.qingwa(after)['officialSeedingSize'],'1TiB')

    def test_only_qingwa_legacy_routes_removed(self):
        after=m.proposed_daemon(m.DAEMON.read_bytes()).decode()
        self.assertNotIn('"qingwa"',after)
        self.assertIn('["hh"]="14:10:15:2" # must remain',after)
        self.assertIn('BRUSH_SITES=("ilolicon" "zmpt" "piggo" "hh")',after)
        self.assertIn('echo unchanged',after)

    def test_preflight_has_no_writes_or_service_actions(self):
        before={p:p.read_bytes() for p in (m.CONFIG,m.DAEMON,m.SHARED)}
        report=self.install()
        self.assertFalse(report['published'])
        for p,data in before.items():self.assertEqual(p.read_bytes(),data)
        self.assertFalse(m.TARGET.exists())
        self.assertFalse(any(c[0] in ('chcon','restorecon','systemctl') for c in self.calls))

    def test_apply_preserves_shared_and_installs_disabled_timer(self):
        shared=m.SHARED.read_bytes();daemon=m.DAEMON.read_bytes();config=m.CONFIG.read_bytes()
        report=self.install(True)
        self.assertTrue(report['published'])
        self.assertFalse(report['timer_enabled'])
        self.assertEqual(m.SHARED.read_bytes(),shared)
        self.assertEqual(m.TARGET.read_bytes(),self.artifact.read_bytes())
        self.assertEqual(Path(report['backups'][str(m.CONFIG)]).read_bytes(),config)
        self.assertEqual(Path(report['backups'][str(m.DAEMON)]).read_bytes(),daemon)
        self.assertEqual(m.CONFIG.stat().st_mode&0o777,0o600)
        self.assertEqual(m.DAEMON.stat().st_mode&0o777,0o755)
        self.assertFalse(any(c[:2] in [('systemctl','start'),('systemctl','enable'),('systemctl','restart')] for c in self.calls))

    def test_changed_hashes_fail_before_publish(self):
        for key in ('config_sha256','shared_sha256','daemon_sha256','artifact_sha256'):
            with self.subTest(key=key),self.assertRaises(RuntimeError):self.install(True,**{key:'0'*64})
        self.assertFalse(m.TARGET.exists())

    def test_live_legacy_process_blocks_handoff(self):
        with patch.object(m,'legacy_processes',return_value=[123]),self.assertRaises(RuntimeError):self.install(True)
        self.assertFalse(m.TARGET.exists())

    def test_failed_label_does_not_publish_or_modify_old_config(self):
        before=m.CONFIG.read_bytes();normal=self.command
        def failed(*args):
            if args[0]=='chcon':raise RuntimeError('label failed')
            return normal(*args)
        with patch.object(m,'command',side_effect=failed),self.assertRaises(RuntimeError):self.install(True)
        self.assertEqual(m.CONFIG.read_bytes(),before)
        self.assertFalse(m.TARGET.exists())

if __name__=='__main__':unittest.main()
