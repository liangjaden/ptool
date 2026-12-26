package nexusphp

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestIloliObservationTargetUsesVerifiedTitleSearchAndExactID(t *testing.T) {
	const badge = `<span title="精选种子，有做种积分。">精选</span>`
	const locator = `different local title & seeders_end=0`
	requests := 0
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		q := r.URL.Query()
		if r.URL.Path != "/torrents.php" || q.Get("search") != locator || q.Get("search_area") != "0" || q.Get("search_mode") != "2" || q.Get("page") != "0" {
			t.Errorf("target did not use the verified bounded search form")
		}
		if q.Has("seeders_end") || q.Has("seeders_begin") || q.Get("tag_id") != "25" || q.Get("spstate") != "0" || q.Get("incldead") != "0" {
			t.Error("locator escaped query value or admission filters leaked into observation")
		}
		io.WriteString(w, iloliCandidatePage(iloliCandidateRow("12", "405", badge)+iloliCandidateRow("11", "405", badge+`<span title="seeding"></span>`)))
	})
	row, err := si.GetIloliRetentionObservationTarget("11", locator)
	if err != nil || row == nil || row.Id != "ilolicon.11" || row.ActivityState != "seeding" || !row.HasTag("精选") || !row.HasTag("iloli-category:405") || requests != 1 {
		t.Fatalf("target evidence not preserved: row=%v err=%v requests=%d", row, err, requests)
	}
}

func TestIloliObservationTargetDoesNotInventFeaturedOrSeedingEvidence(t *testing.T) {
	const badge = `<span title="精选种子，有做种积分。">精选</span>`
	for _, tc := range []struct {
		name, row string
		wantRow   bool
		activity  string
	}{
		{"wrong ID", iloliCandidateRow("12", "405", badge), false, ""},
		{"wrong category", iloliCandidateRow("11", "419", badge), false, ""},
		{"plain unverified badge", iloliCandidateRow("11", "405", `<span>精选</span>`), false, ""},
		{"zero credit badge", iloliCandidateRow("11", "405", badge+`<span title="零魔">零魔</span>`), false, ""},
		{"uploading distinct", iloliCandidateRow("11", "405", badge+`<span title="uploading"></span>`), true, "uploading"},
		{"ambiguous activity", iloliCandidateRow("11", "405", badge+`<span title="seeding"></span><span title="leeching"></span>`), true, ""},
		{"title link is not activity", strings.Replace(iloliCandidateRow("11", "405", badge), `details.php?id=11"`, `details.php?id=11" title="seeding: 100%"`, 1), true, ""},
		{"nested resource title is not activity", iloliCandidateRow("11", "405", badge+`<a href="details.php?id=11"><span title="seeding">resource</span></a>`), true, ""},
		{"word prefix is not status", iloliCandidateRow("11", "405", badge+`<span title="seeding a garden">resource</span>`), true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, iloliCandidatePage(tc.row)) })
			row, err := si.GetIloliRetentionObservationTarget("11", "locator")
			if err != nil || (row != nil) != tc.wantRow || (row != nil && row.ActivityState != tc.activity) {
				t.Fatalf("unverified evidence accepted: row=%v err=%v", row, err)
			}
		})
	}
}

func TestIloliObservationTargetRejectsConflictingDuplicates(t *testing.T) {
	const badge = `<span title="精选种子，有做种积分。">精选</span>`
	row := iloliCandidateRow("11", "405", badge+`<span title="seeding"></span>`)
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, iloliCandidatePage(row+strings.Replace(row, `title="seeding"`, `title="uploading"`, 1)))
	})
	got, err := si.GetIloliRetentionObservationTarget("11", "locator")
	if err == nil || got != nil {
		t.Fatal("conflicting target snapshots were accepted")
	}
}

func TestIloliObservationTargetRejectsInvalidInputWithoutNetwork(t *testing.T) {
	requests := 0
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) { requests++ })
	for _, tc := range []struct{ id, title string }{
		{"0", "a"}, {"01", "a"}, {"-1", "a"}, {"11&search=x", "a"},
		{"11", ""}, {"11", "a\nb"}, {"11", strings.Repeat("x", 2049)},
	} {
		if _, err := si.GetIloliRetentionObservationTarget(tc.id, tc.title); err == nil {
			t.Fatal("invalid target request accepted")
		}
	}
	if requests != 0 {
		t.Fatal("invalid input made a network request")
	}
}
