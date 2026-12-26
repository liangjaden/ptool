package qbittorrent

import "testing"

func TestXseedOmittedSeed(t *testing.T) {
	yes, no := true, false
	f := []apiTorrentContent{{Is_seed: &yes, Progress: 1, Priority: 1, Piece_range: []int64{0, 1}}, {Progress: 1, Priority: 1, Piece_range: []int64{1, 2}}}
	all := []int{2, 2, 2}
	if !completePieces(f, all) || fileComplete(f[1], false, true) || !fileComplete(f[1], true, true) {
		t.Fatal("missing flag handling")
	}
	for _, states := range [][]int{nil, {2, 2}, {2, 1, 2}, {2, 2, 2, 2}} {
		if completePieces(f, states) {
			t.Fatal("invalid evidence")
		}
	}
	for _, change := range []func(*apiTorrentContent){func(x *apiTorrentContent) { x.Is_seed = &no }, func(x *apiTorrentContent) { x.Progress = .99 }, func(x *apiTorrentContent) { x.Priority = 0 }, func(x *apiTorrentContent) { x.Piece_range = nil }} {
		copyFiles := append([]apiTorrentContent(nil), f...)
		change(&copyFiles[1])
		if completePieces(copyFiles, all) {
			t.Fatal("accepted incomplete file")
		}
	}
}
