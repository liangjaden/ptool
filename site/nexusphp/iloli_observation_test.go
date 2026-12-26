package nexusphp

import (
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestIloliObservationRowsRemainVisibleOutsideAdmissionPolicy(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, smallFirst := range []bool{false, true} {
		t.Run(fmt.Sprint(smallFirst), func(t *testing.T) {
			var rows string
			for _, tc := range []struct {
				id, promotion, activity string
				seeders                 int
			}{
				{"11", "", "leeching", 0},
				{"12", "", "seeding", 6},
				{"13", `<img alt="50%">`, "seeding", 21},
				{"14", `<img alt="H&amp;R">`, "seeding", 1},
				{"15", `<span title="Paid torrent">paid</span>`, "uploading", 1},
				{"16", `<img class="pro_nl">`, "seeding", 1},
			} {
				row := iloliCandidateRow(tc.id, "405", featured+`<span title="`+tc.activity+`"></span>`)
				row = strings.Replace(row, `<img alt="Free">`, tc.promotion, 1)
				row = strings.Replace(row, "<td>1</td>", fmt.Sprintf("<td>%d</td>", tc.seeders), 1)
				rows += row
			}
			// A query match alone is still not explicit featured evidence.
			rows += iloliCandidateRow("90", "405", `<span>精选</span>`)
			rows += iloliCandidateRow("91", "419", featured)
			rows += iloliCandidateRow("92", "405", featured+`<span title="零魔">零魔</span>`)
			requests := 0
			si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.URL.Path != "/torrents.php" {
					t.Errorf("unexpected request path %q", r.URL.Path)
				}
				q := r.URL.Query()
				wantSort := "7"
				if smallFirst {
					wantSort = "5"
				}
				for key, want := range map[string]string{"cat405": "1", "tag_id": "25", "spstate": "0", "incldead": "0", "sort": wantSort, "type": "asc", "page": "0"} {
					if q.Get(key) != want {
						t.Errorf("query %s=%q want %q", key, q.Get(key), want)
					}
				}
				if q.Has("seeders_begin") || q.Has("seeders_end") {
					t.Error("observation request retained admission source limits")
				}
				io.WriteString(w, iloliCandidatePage(rows))
			})
			observed, err := si.GetIloliRetentionObservationRows(1, smallFirst)
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, row := range observed {
				ids = append(ids, row.Id)
				if !row.HasTag("精选") {
					t.Fatal("verified featured evidence was lost")
				}
			}
			if !reflect.DeepEqual(ids, []string{"ilolicon.11", "ilolicon.12", "ilolicon.13", "ilolicon.14", "ilolicon.15", "ilolicon.16"}) || requests != 1 {
				t.Fatalf("existing tasks were filtered by admission policy: IDs=%v requests=%d", ids, requests)
			}
			if observed[0].Seeders != 0 || observed[0].ActivityState != "leeching" || observed[1].Seeders != 6 || observed[2].Seeders != 21 || observed[4].ActivityState != "uploading" || !observed[5].Neutral {
				t.Fatal("observation changed current source, activity or neutral evidence")
			}
		})
	}
}

func TestIloliObservationPagingRejectsConflictsAndRemainsBounded(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, conflict := range []string{"none", "seeders", "activity", "featured", "neutral"} {
		t.Run(conflict, func(t *testing.T) {
			var pages []string
			si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				page := r.URL.Query().Get("page")
				pages = append(pages, page)
				row := iloliCandidateRow("11", "405", featured+`<span title="seeding"></span>`)
				if page == "1" {
					switch conflict {
					case "seeders":
						row = strings.Replace(row, "<td>1</td>", "<td>6</td>", 1)
					case "activity":
						row = strings.Replace(row, `title="seeding"`, `title="uploading"`, 1)
					case "featured":
						row = strings.Replace(row, featured, "", 1)
					case "neutral":
						row = strings.Replace(row, `<img alt="Free">`, `<img class="pro_nl">`, 1)
					}
				}
				io.WriteString(w, iloliCandidatePage(row))
			})
			rows, err := si.GetIloliRetentionObservationRows(2, false)
			if conflict == "none" {
				if err != nil || len(rows) != 1 {
					t.Fatalf("consistent duplicate rejected: rows=%v err=%v", rows, err)
				}
			} else if err == nil || rows != nil {
				t.Fatalf("conflicting existing-task evidence accepted: rows=%v err=%v", rows, err)
			}
			if !reflect.DeepEqual(pages, []string{"0", "1"}) {
				t.Fatalf("scan exceeded its page bound: %v", pages)
			}
			for _, bound := range []int{0, 11} {
				if _, err := si.GetIloliRetentionObservationRows(bound, false); err == nil {
					t.Fatalf("invalid bound %d accepted", bound)
				}
			}
			if len(pages) != 2 {
				t.Fatal("invalid page bound caused a request")
			}
		})
	}
}
