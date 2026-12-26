package nexusphp

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

func newIloliCandidateTestSite(t *testing.T, handler http.HandlerFunc) *Site {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	instance, err := NewSite("ilolicon", &config.SiteConfigStruct{Type: "ilolicon", Url: server.URL + "/", UserAgent: "iloli-test"}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	si := instance.(*Site)
	si.HttpClient = azuretls.NewSession()
	si.HttpClient.SetTimeout(2 * time.Second)
	t.Cleanup(si.HttpClient.Close)
	return si
}

func TestIloliBudgetedCandidatesExplicitlyIncludeChargedRows(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	var rows string
	for _, tc := range []struct {
		id, promotion, category string
		seeders                 int
	}{
		{"11", `<img alt="Free">`, "405", 1},
		{"12", "", "405", 1},
		{"13", `<img alt="50%">`, "405", 1},
		{"14", `<span title="优惠">优惠</span>`, "405", 5},
		{"20", `<img alt="H&amp;R">`, "405", 1},
		{"21", `<span title="Paid torrent">paid</span>`, "405", 1},
		{"22", `<img alt="Neutral">`, "405", 1},
		{"23", `<img alt="Free"><span title=" nEuTrAl ">neutral</span>`, "405", 1},
		{"24", `<img class="pro_nl">`, "405", 1},
		{"25", `<span title="中性种子">中性种子</span>`, "405", 1},
		{"26", `<span class="s-tag-neutral">badge</span>`, "405", 1},
		{"27", "", "405", 0},
		{"28", "", "405", 6},
		{"29", "", "419", 1},
		{"30", `<span title="分集">分集</span>`, "405", 1},
		{"31", `<span title="零魔">零魔</span>`, "405", 1},
		{"32", `<img alt="LOLI">`, "405", 1},
		{"33", `<img alt="R18">`, "405", 1},
	} {
		row := iloliCandidateRow(tc.id, tc.category, featured)
		row = strings.Replace(row, `<img alt="Free">`, tc.promotion, 1)
		row = strings.Replace(row, "<td>1</td>", fmt.Sprintf("<td>%d</td>", tc.seeders), 1)
		rows += row
	}
	requests := 0
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/torrents.php" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		for key, want := range map[string]string{"cat405": "1", "tag_id": "25,-21,-17,-11", "spstate": "0", "incldead": "1", "seeders_begin": "1", "seeders_end": "5", "sort": "7", "type": "asc", "page": "0"} {
			if r.URL.Query().Get(key) != want {
				t.Errorf("query %s=%q want %q", key, r.URL.Query().Get(key), want)
			}
		}
		io.WriteString(w, iloliCandidatePage(rows))
	})
	candidates, err := si.GetIloliRetentionBudgetedCandidates(1)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, torrent := range candidates {
		ids = append(ids, torrent.Id)
		wantMultiplier := 1.0
		if torrent.Id == "ilolicon.11" {
			wantMultiplier = 0
		}
		if torrent.DownloadMultiplier != wantMultiplier {
			t.Errorf("candidate %s multiplier=%g want %g", torrent.Id, torrent.DownloadMultiplier, wantMultiplier)
		}
		if !strings.Contains(strings.Join(torrent.Tags, " "), "iloli-category:405") {
			t.Errorf("candidate %s lost verified category", torrent.Id)
		}
	}
	if !reflect.DeepEqual(ids, []string{"ilolicon.11", "ilolicon.12", "ilolicon.13", "ilolicon.14"}) || requests != 1 {
		t.Fatalf("candidate IDs=%v requests=%d", ids, requests)
	}
	if si.torrentsParserOption.selectorTorrentNeutral != "" {
		t.Fatal("budgeted scan changed the shared parser configuration")
	}
}

func TestIloliBudgetedEligibilityRejectsUnsafeNumericAndPurchaseState(t *testing.T) {
	original := site.Torrent{Seeders: 1, DownloadMultiplier: 1, UploadMultiplier: 1}
	for _, multiplier := range []float64{0, 0.3, 0.5, 1} {
		torrent := original
		torrent.DownloadMultiplier = multiplier
		if !iloliBudgetedCandidateEligible(&torrent, 1) {
			t.Errorf("valid download multiplier %g rejected", multiplier)
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*site.Torrent)
	}{
		{"HR", func(t *site.Torrent) { t.HasHnR = true }},
		{"paid", func(t *site.Torrent) { t.Paid = true }},
		{"bought", func(t *site.Torrent) { t.Bought = true }},
		{"neutral", func(t *site.Torrent) { t.Neutral = true }},
		{"no sources", func(t *site.Torrent) { t.Seeders = 0 }},
		{"many sources", func(t *site.Torrent) { t.Seeders = 6 }},
		{"negative download", func(t *site.Torrent) { t.DownloadMultiplier = -1 }},
		{"excess download", func(t *site.Torrent) { t.DownloadMultiplier = 1.01 }},
		{"NaN download", func(t *site.Torrent) { t.DownloadMultiplier = math.NaN() }},
		{"infinite download", func(t *site.Torrent) { t.DownloadMultiplier = math.Inf(1) }},
		{"no upload", func(t *site.Torrent) { t.UploadMultiplier = 0 }},
		{"negative upload", func(t *site.Torrent) { t.UploadMultiplier = -1 }},
		{"NaN upload", func(t *site.Torrent) { t.UploadMultiplier = math.NaN() }},
		{"infinite upload", func(t *site.Torrent) { t.UploadMultiplier = math.Inf(1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			torrent := original
			tc.mutate(&torrent)
			if iloliBudgetedCandidateEligible(&torrent, 1) {
				t.Fatal("unsafe candidate accepted")
			}
		})
	}
	if iloliBudgetedCandidateEligible(nil, 1) {
		t.Fatal("nil candidate accepted")
	}
}

func TestIloliBudgetedCandidatesRejectConflictsBeforeFiltering(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, conflict := range []string{"neutral", "HR", "paid", "seeders", "free", "fetch"} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reverse=%t", conflict, reverse), func(t *testing.T) {
				si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
					changed := r.URL.Query().Get("page") == "1"
					if reverse {
						changed = !changed
					}
					row := iloliCandidateRow("11", "405", featured)
					if changed {
						switch conflict {
						case "neutral":
							row = strings.Replace(row, `<img alt="Free">`, `<img alt="Free"><img alt="Neutral">`, 1)
						case "HR":
							row = strings.Replace(row, `<img alt="Free">`, `<img alt="H&amp;R">`, 1)
						case "paid":
							row = strings.Replace(row, `<img alt="Free">`, `<span title="收费种子">paid</span>`, 1)
						case "seeders":
							row = strings.Replace(row, "<td>1</td>", "<td>6</td>", 1)
						case "free":
							row = strings.Replace(row, `<img alt="Free">`, "", 1)
						case "fetch":
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
					}
					io.WriteString(w, iloliCandidatePage(row))
				})
				candidates, err := si.GetIloliRetentionBudgetedCandidates(2)
				if err == nil || candidates != nil {
					t.Fatalf("conflicting or incomplete scan returned candidates: %v err=%v", candidates, err)
				}
			})
		}
	}
}

func TestIloliCandidatePromotionScopeIsExplicit(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	var scopes []string
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		scopes = append(scopes, r.URL.Query().Get("spstate"))
		row := iloliCandidateRow("11", "405", featured)
		if r.URL.Query().Get("spstate") == "0" {
			row = strings.Replace(row, `<img alt="Free">`, "", 1)
		}
		io.WriteString(w, iloliCandidatePage(row))
	})
	for _, get := range []func(int) ([]*site.Torrent, error){si.GetIloliRetentionCandidates, si.GetIloliRetentionValidationCandidates, si.GetIloliRetentionBudgetedCandidates, si.GetIloliRetentionCandidates} {
		candidates, err := get(1)
		if err != nil || len(candidates) != 1 {
			t.Fatalf("candidate scan failed: %v err=%v", candidates, err)
		}
		wantMultiplier := 0.0
		if scopes[len(scopes)-1] == "0" {
			wantMultiplier = 1
		}
		if candidates[0].DownloadMultiplier != wantMultiplier {
			t.Fatalf("multiplier=%g want %g", candidates[0].DownloadMultiplier, wantMultiplier)
		}
	}
	if !reflect.DeepEqual(scopes, []string{"2", "2", "0", "2"}) {
		t.Fatalf("promotion scopes=%v", scopes)
	}
	for _, pages := range []int{-1, 0, 11} {
		if candidates, err := si.GetIloliRetentionBudgetedCandidates(pages); err == nil || candidates != nil {
			t.Fatalf("unbounded page count %d accepted", pages)
		}
	}
	if len(scopes) != 4 {
		t.Fatal("invalid page bound caused a request")
	}
	if _, err := (&Site{SiteConfig: &config.SiteConfigStruct{Type: "nexusphp"}}).GetIloliRetentionBudgetedCandidates(1); err == nil {
		t.Fatal("unrelated site accepted")
	}
}

func TestIloliBudgetedCandidatesRejectSamePageNeutralConflict(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	ordinary := iloliCandidateRow("11", "405", featured)
	neutral := iloliCandidateRow("11", "405", featured+`<img alt="Neutral">`)
	for _, rows := range []string{ordinary + neutral, neutral + ordinary} {
		si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, iloliCandidatePage(rows))
		})
		candidates, err := si.GetIloliRetentionBudgetedCandidates(1)
		if err == nil || candidates != nil {
			t.Fatalf("same-page neutral conflict was hidden: %v err=%v", candidates, err)
		}
	}
}

func iloliBudgetedSeederRow(id string, seeders int64) string {
	row := iloliCandidateRow(id, "405", `<span title="精选种子，有做种积分。">精选</span>`)
	return strings.Replace(row, "<td>1</td>", fmt.Sprintf("<td>%d</td>", seeders), 1)
}

func TestIloliBudgetedMinimumSeedersControlsQueryAndLocalBounds(t *testing.T) {
	for minSeeders := int64(1); minSeeders <= 5; minSeeders++ {
		t.Run(fmt.Sprint(minSeeders), func(t *testing.T) {
			var rows string
			for seeders := int64(0); seeders <= 6; seeders++ {
				rows += iloliBudgetedSeederRow(fmt.Sprint(10+seeders), seeders)
			}
			requests := 0
			si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.URL.Path != "/torrents.php" {
					t.Errorf("unexpected path %q", r.URL.Path)
				}
				for key, want := range map[string]string{"cat405": "1", "tag_id": "25,-21,-17,-11", "spstate": "0", "incldead": "1", "seeders_begin": fmt.Sprint(minSeeders), "seeders_end": "5", "sort": "7", "type": "asc", "page": "0"} {
					if got := r.URL.Query().Get(key); got != want {
						t.Errorf("query %s=%q want %q", key, got, want)
					}
				}
				// Deliberately return rows outside the requested range: the
				// adapter must enforce both bounds even if the site ignores it.
				io.WriteString(w, iloliCandidatePage(rows))
			})
			candidates, err := si.GetIloliRetentionBudgetedCandidatesWithMinSeeders(1, minSeeders)
			if err != nil {
				t.Fatal(err)
			}
			var got, want []int64
			for _, torrent := range candidates {
				got = append(got, torrent.Seeders)
			}
			for seeders := minSeeders; seeders <= 5; seeders++ {
				want = append(want, seeders)
			}
			if !reflect.DeepEqual(got, want) || requests != 1 {
				t.Fatalf("minimum=%d sources=%v want=%v requests=%d", minSeeders, got, want, requests)
			}
		})
	}
}

func TestIloliBudgetedMinimumSeedersRejectsInvalidBoundsWithoutRequests(t *testing.T) {
	requests := 0
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		io.WriteString(w, iloliCandidatePage(iloliBudgetedSeederRow("11", 1)))
	})
	for _, tc := range []struct {
		pages      int
		minSeeders int64
	}{
		{1, -1}, {1, 0}, {1, 6}, {1, math.MaxInt64},
		{-1, 1}, {0, 1}, {11, 1},
	} {
		candidates, err := si.GetIloliRetentionBudgetedCandidatesWithMinSeeders(tc.pages, tc.minSeeders)
		if err == nil || candidates != nil {
			t.Fatalf("invalid bound accepted: pages=%d minimum=%d candidates=%v err=%v", tc.pages, tc.minSeeders, candidates, err)
		}
		failure, ok := err.(*iloliRetentionEvidenceError)
		if !ok || failure.phase != "candidate_request" {
			t.Fatalf("invalid bounds did not fail before candidate requests: %v", err)
		}
	}
	if requests != 0 {
		t.Fatalf("invalid bounds caused %d requests", requests)
	}
}

func TestIloliBudgetedMinimumSeedersLeavesDefaultEntryPointUnchanged(t *testing.T) {
	var floors []string
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		floors = append(floors, r.URL.Query().Get("seeders_begin"))
		io.WriteString(w, iloliCandidatePage(iloliBudgetedSeederRow("11", 1)))
	})
	if candidates, err := si.GetIloliRetentionBudgetedCandidatesWithMinSeeders(1, 3); err != nil || len(candidates) != 0 {
		t.Fatalf("configured minimum accepted one seeder: %v err=%v", candidates, err)
	}
	for _, get := range []func(int) ([]*site.Torrent, error){
		si.GetIloliRetentionBudgetedCandidates,
		func(pages int) ([]*site.Torrent, error) {
			return si.GetIloliRetentionBudgetedCandidatesWithMinSeeders(pages, 1)
		},
	} {
		candidates, err := get(1)
		if err != nil || len(candidates) != 1 || candidates[0].Id != "ilolicon.11" || candidates[0].Seeders != 1 {
			t.Fatalf("default minimum changed after a stricter scan: %v err=%v", candidates, err)
		}
	}
	if !reflect.DeepEqual(floors, []string{"3", "1", "1"}) {
		t.Fatalf("minimum leaked across calls: %v", floors)
	}
}

func TestIloliBudgetedMinimumSeedersCannotHideDuplicateConflicts(t *testing.T) {
	for _, conflict := range []string{"crosses floor", "both below floor", "promotion below floor"} {
		for _, samePage := range []bool{false, true} {
			for _, reverse := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/samePage=%t/reverse=%t", conflict, samePage, reverse), func(t *testing.T) {
					first, second := iloliBudgetedSeederRow("11", 3), iloliBudgetedSeederRow("11", 2)
					if conflict == "both below floor" {
						first = iloliBudgetedSeederRow("11", 1)
					} else if conflict == "promotion below floor" {
						first = iloliBudgetedSeederRow("11", 2)
						second = strings.Replace(first, `<img alt="Free">`, "", 1)
					}
					if reverse {
						first, second = second, first
					}
					requests := 0
					si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
						requests++
						rows := first
						if samePage {
							rows += second
						} else if r.URL.Query().Get("page") == "1" {
							rows = second
						}
						io.WriteString(w, iloliCandidatePage(rows))
					})
					pages := 2
					if samePage {
						pages = 1
					}
					candidates, err := si.GetIloliRetentionBudgetedCandidatesWithMinSeeders(pages, 3)
					if err == nil || candidates != nil || requests != pages {
						t.Fatalf("minimum hid conflicting scan: candidates=%v requests=%d err=%v", candidates, requests, err)
					}
					failure, ok := err.(*iloliRetentionEvidenceError)
					if !ok || failure.phase != "candidate_deduplicate" || failure.category != "candidate_snapshot_changed" {
						t.Fatalf("conflict did not reach duplicate validation: %v", err)
					}
				})
			}
		}
	}
}
