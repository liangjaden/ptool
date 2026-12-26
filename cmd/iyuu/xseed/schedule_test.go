package xseed

import (
	"github.com/sagan/ptool/client"
	"testing"
)

func TestScheduledSources(t *testing.T) {
	if out := unseenSources([]string{"a", "b"}, []string{"a", "c"}); len(out) != 1 || out[0] != "b" {
		t.Fatal(out)
	}
	if len(unseenSources([]string{"a"}, []string{"a"})) != 0 {
		t.Fatal("unchanged query")
	}
}
func TestManagedPending(t *testing.T) {
	x := &client.Torrent{Category: "_iyuu", Tags: []string{"_xseed", "_xseed_pending", "iyuu-managed"}, LowLevelState: "stoppedUP"}
	if !managedPending(x) {
		t.Fatal("managed reference not recognized")
	}
	x.Downloaded = 1
	if managedPending(x) {
		t.Fatal("downloaded bytes")
	}
	x.Downloaded = 0
	x.LowLevelState = "checkingDL"
	if managedPending(x) {
		t.Fatal("already checking")
	}
	x.LowLevelState = "stoppedDL"
	x.Tags = x.Tags[:2]
	if managedPending(x) {
		t.Fatal("foreign task")
	}
}
