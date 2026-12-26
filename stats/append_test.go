package stats

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestAppendPreservesHistory(t *testing.T) {
	p := t.TempDir() + "/history"
	prefix := []byte("prior record\n")
	if err := os.WriteFile(p, prefix, 0600); err != nil {
		t.Fatal(err)
	}
	if err := AppendTorrentStats(p, 33, 1, []*TorrentStat{{Uploaded: 14}}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(p)
	var s Stat
	if err != nil || !bytes.HasPrefix(data, prefix) || json.Unmarshal(data[len(prefix):], &s) != nil || s.Ts != 33 || s.Event != 1 || s.Data.Uploaded != 14 {
		t.Fatal("unexpected history")
	}
}
