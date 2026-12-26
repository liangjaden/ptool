package reclaim

import (
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/iyuu"
)

func TestSelectCandidatesUsesLowestValueAndStopsAtDemand(t *testing.T) {
	items := []candidate{
		{binding: iyuu.Binding{Key: "high"}, torrent: &client.Torrent{InfoHash: "high", Size: 8}, freeBytes: 8, valueScore: 5},
		{binding: iyuu.Binding{Key: "low-small"}, torrent: &client.Torrent{InfoHash: "low-small", Size: 3}, freeBytes: 3, valueScore: 1},
		{binding: iyuu.Binding{Key: "low-large"}, torrent: &client.Torrent{InfoHash: "low-large", Size: 5}, freeBytes: 5, valueScore: 1},
	}
	selected := selectCandidates(items, 8, 8)
	if len(selected) != 2 || selected[0].binding.Key != "low-small" || selected[1].binding.Key != "low-large" {
		t.Fatalf("unexpected selection: %+v", selected)
	}
}

func TestSelectCandidatesRefusesLogicalOnlyItemsForPhysicalDemand(t *testing.T) {
	items := []candidate{{binding: iyuu.Binding{Key: "shared"}, torrent: &client.Torrent{InfoHash: "shared", Size: 10}, freeBytes: 0, shared: true}}
	if selected := selectCandidates(items, 1, 8); selected != nil {
		t.Fatalf("shared-only candidate must not satisfy physical demand: %+v", selected)
	}
}

func TestSelectCandidatesKeepsSiteFloorAcrossGroupedBindings(t *testing.T) {
	items := []candidate{
		{binding: iyuu.Binding{Key: "a", SiteName: "alpha"}, bindings: []iyuu.Binding{{Key: "a", SiteName: "alpha"}},
			torrent: &client.Torrent{InfoHash: "a", Size: 5}, freeBytes: 5, siteCounts: map[string]int{"alpha": 2}},
		{binding: iyuu.Binding{Key: "b", SiteName: "alpha"}, bindings: []iyuu.Binding{{Key: "b", SiteName: "alpha"}},
			torrent: &client.Torrent{InfoHash: "b", Size: 5}, freeBytes: 5, siteCounts: map[string]int{"alpha": 2}},
	}
	selected := selectCandidatesWithFloor(items, 5, 8, 1)
	if len(selected) != 1 || selected[0].binding.Key != "a" {
		t.Fatalf("selection violated site floor: %+v", selected)
	}
}

func TestSelectCandidatesTreatsOneTorrentWithMultipleSiteBindingsAsOneDelete(t *testing.T) {
	items := []candidate{{
		binding:  iyuu.Binding{Key: "shared-a", SiteName: "alpha"},
		bindings: []iyuu.Binding{{Key: "shared-a", SiteName: "alpha"}, {Key: "shared-b", SiteName: "beta"}},
		torrent:  &client.Torrent{InfoHash: "shared", Size: 10}, freeBytes: 10,
		valueScore: 1, siteCounts: map[string]int{"alpha": 2, "beta": 2},
	}}
	selected := selectCandidatesWithFloor(items, 10, 2, 1)
	if len(selected) != 1 || len(selected[0].bindings) != 2 {
		t.Fatalf("expected grouped bindings to be one physical candidate: %+v", selected)
	}
}

func TestExactBindingSiteTagsRejectUnrecordedSiteBinding(t *testing.T) {
	torrent := &client.Torrent{Tags: []string{"_xseed", "site:alpha", "site:beta"}}
	bindings := []iyuu.Binding{{SiteName: "alpha"}}
	if hasExactBindingSiteTags(torrent, bindings) {
		t.Fatal("unrecorded site tag must block physical reclaim")
	}
}

func TestExactBindingSiteTagsAllowsAllRecordedSitesAndIgnoresAllMarker(t *testing.T) {
	torrent := &client.Torrent{Tags: []string{"_xseed", "site:alpha", "site:beta", "site:_all"}}
	bindings := []iyuu.Binding{{SiteName: "alpha"}, {SiteName: "beta"}}
	if !hasExactBindingSiteTags(torrent, bindings) {
		t.Fatal("matching binding and site tag sets should be reclaimable")
	}
}
