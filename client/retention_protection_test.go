package client

import "testing"

func TestRetentionPoolProtectionIndependentOfNoDel(t *testing.T) {
	pool := &Torrent{Category: "_brush", Tags: []string{"site:ilolicon", RetentionTag}}
	if !pool.IsBrushProtected() {
		t.Fatal("retention marker must protect a pool member without nodel")
	}
	ordinary := &Torrent{Category: "_brush", Tags: []string{"site:ilolicon"}}
	if ordinary.IsBrushProtected() {
		t.Fatal("ordinary Iloli torrents must retain ordinary brush behavior")
	}
}
