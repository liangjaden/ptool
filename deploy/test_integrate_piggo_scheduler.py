import importlib.util,json,subprocess,tempfile,unittest
from pathlib import Path
spec=importlib.util.spec_from_file_location('piggo_scheduler',Path(__file__).with_name('integrate-piggo-scheduler.py'))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)

class PiggoUnifiedSchedulerTest(unittest.TestCase):
    def setUp(self):
        self.original=b'''#!/bin/bash
set -euo pipefail
WORK_DIR=/tmp
PTOOL="${WORK_DIR}/ptool"
BRUSH_SITES=("ilolicon" "zmpt" "piggo" "hh")
run_brush_cycle() {
    if is_seeding_time_approaching; then return 1; fi
    local active_sites=($(get_active_seeding_sites))
    if [ ${#active_sites[@]} -gt 0 ]; then return 1; fi
    log_message "\xf0\x9f\xa7\xb9 \xe5\xbc\x80\xe5\xa7\x8bbrush\xe5\xbe\xaa\xe7\x8e\xaf"
    local sites_list=""
    for brush_site in "${BRUSH_SITES[@]}"; do sites_list="$sites_list $brush_site"; done
    if execute_ptool "$PTOOL brush local${sites_list}" "batch" 600; then return 0; fi
    for brush_site in "${BRUSH_SITES[@]}"; do execute_ptool "$PTOOL brush local $brush_site" "single" 300; done
    return 0
}
'''
    def execute(self,worker_fail=False,batch_fail=False,seeding=False):
        body=m.proposed_daemon(self.original).decode()
        mock='''
log_message() { :; }
is_seeding_time_approaching() { return SEEDING; }
get_active_seeding_sites() { :; }
execute_ptool() {
    echo "$1" >> "$RECORD"
    if [[ "$1" == "$PIGGO_PTOOL "* ]] && [ WORKER_FAIL = 1 ]; then return 1; fi
    if [[ "$1" == *"ilolicon zmpt hh" ]] && [ BATCH_FAIL = 1 ]; then return 1; fi
    return 0
}
if run_brush_cycle; then :; fi
'''.replace('SEEDING','0' if seeding else '1').replace('WORKER_FAIL',str(int(worker_fail))).replace('BATCH_FAIL',str(int(batch_fail)))
        with tempfile.TemporaryDirectory() as directory:
            record=Path(directory)/'record';script=Path(directory)/'test.sh';script.write_text(body+'\nRECORD='+str(record)+'\n'+mock)
            subprocess.run(['bash','-n',str(script)],check=True,capture_output=True)
            subprocess.run(['bash',str(script)],check=True,capture_output=True)
            return record.read_text().splitlines() if record.exists() else []
    def test_piggo_runs_once_sequentially_and_legacy_batch_excludes_it(self):
        commands=self.execute();self.assertEqual(len(commands),2)
        self.assertIn('ptool-piggo-ratio',commands[0]);self.assertIn('--lock-wait 2m',commands[0])
        self.assertEqual(commands[1],'/tmp/ptool brush local ilolicon zmpt hh')
    def test_piggo_failure_does_not_abort_other_sites_or_fallback_to_old_piggo(self):
        commands=self.execute(worker_fail=True);self.assertEqual(len(commands),2);self.assertNotIn('piggo',commands[1])
    def test_legacy_fallback_never_dispatches_piggo_again(self):
        commands=self.execute(batch_fail=True);self.assertEqual(len(commands),5)
        self.assertEqual(sum('ptool-piggo-ratio' in c for c in commands),1)
        self.assertEqual(commands[-3:],['/tmp/ptool brush local ilolicon','/tmp/ptool brush local zmpt','/tmp/ptool brush local hh'])
    def test_seeding_window_blocks_all_brushing(self):self.assertEqual(self.execute(seeding=True),[])
    def test_existing_handoff_or_unknown_array_is_rejected(self):
        updated=m.proposed_daemon(self.original)
        with self.assertRaises(RuntimeError):m.proposed_daemon(updated)
        with self.assertRaises(RuntimeError):m.proposed_daemon(self.original.replace(b'"piggo"',b'"other"'))
if __name__=='__main__':unittest.main()
