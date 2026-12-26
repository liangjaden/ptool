package nexusphp

import (
	"testing"
	"time"
)

func TestTorrentActivityStatePreservesExplicitUniqueEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, badges, wantState string
		active, current         bool
	}{
		{"seeding", `<img title="seeding: 100%">`, "seeding", true, true},
		{"leeching", `<img title="leeching: 20%">`, "leeching", true, true},
		{"downloading", `<span title="downloading">20%</span>`, "downloading", true, true},
		{"uploading is not seeding", `<span title="uploading">20%</span>`, "uploading", true, true},
		{"inactive", `<img title="inactivity">`, "inactivity", true, false},
		{"conflicting active states", `<img title="seeding"><img title="leeching">`, "", true, true},
		{"conflicting active and inactive", `<img title="seeding"><img title="inactivity">`, "", true, true},
		{"duplicate identical state", `<img title="seeding"><span title="seeding: 100%">100%</span>`, "seeding", true, true},
		{"unknown", `<img title="unknown">`, "", false, false},
		{"no evidence", "", "", false, false},
		{"legacy current selector", `<span class="current">100%</span>`, "", true, true},
		{"legacy active selector", `<span class="active">100%</span>`, "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := iloliCandidatePage(iloliCandidateRow("42", "405", tc.badges))
			torrents, err := parseTorrents(iloliDoc(t, page), &TorrentsParserOption{
				location: time.UTC, siteurl: "https://example.invalid/",
				selectorTorrentCurrentActive: ".current", selectorTorrentActive: ".active",
			}, time.Now().Unix(), "fixture")
			if err != nil || len(torrents) != 1 {
				t.Fatalf("parse returned %d torrents, err=%v", len(torrents), err)
			}
			got := torrents[0]
			if got.ActivityState != tc.wantState || got.IsActive != tc.active || got.IsCurrentActive != tc.current {
				t.Fatalf("state=%q active=%v current=%v; want state=%q active=%v current=%v",
					got.ActivityState, got.IsActive, got.IsCurrentActive, tc.wantState, tc.active, tc.current)
			}
		})
	}
}
