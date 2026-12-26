package nexusphp

import (
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/sagan/ptool/site"
)

func TestIloliSeederRangeControlsQueryAndLocalBounds(t *testing.T) {
	for _, budgeted := range []bool{false, true} {
		for _, bounds := range [][2]int64{{1, 5}, {2, 3}, {4, 5}} {
			t.Run(fmt.Sprintf("budgeted=%v/%d-%d", budgeted, bounds[0], bounds[1]), func(t *testing.T) {
				var rows string
				for count := int64(0); count <= 6; count++ {
					rows += iloliBudgetedSeederRow(fmt.Sprint(count+10), count)
				}
				requests := 0
				si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
					requests++
					q := r.URL.Query()
					promotion := "2"
					if budgeted {
						promotion = "0"
					}
					if q.Get("seeders_begin") != fmt.Sprint(bounds[0]) || q.Get("seeders_end") != fmt.Sprint(bounds[1]) || q.Get("spstate") != promotion {
						t.Errorf("source range/promotion query lost: %v", q)
					}
					io.WriteString(w, iloliCandidatePage(rows))
				})
				get := si.GetIloliRetentionCandidatesWithSeederRange
				if budgeted {
					get = si.GetIloliRetentionBudgetedCandidatesWithSeederRange
				}
				candidates, err := get(1, bounds[0], bounds[1])
				if err != nil || requests != 1 || len(candidates) != int(bounds[1]-bounds[0]+1) {
					t.Fatalf("unexpected range result: candidates=%d requests=%d err=%v", len(candidates), requests, err)
				}
				for _, row := range candidates {
					if row.Seeders < bounds[0] || row.Seeders > bounds[1] {
						t.Fatal("server ignored query and unsafe source count passed local check")
					}
				}
			})
		}
	}
}

func TestIloliSeederRangeRejectsInvalidBoundsWithoutRequests(t *testing.T) {
	si := newIloliCandidateTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid source bounds caused a request")
	})
	for _, get := range []func(int, int64, int64) ([]*site.Torrent, error){si.GetIloliRetentionCandidatesWithSeederRange, si.GetIloliRetentionBudgetedCandidatesWithSeederRange} {
		for _, bounds := range [][2]int64{{0, 5}, {1, 6}, {4, 3}, {-1, 0}} {
			if rows, err := get(1, bounds[0], bounds[1]); err == nil || rows != nil {
				t.Fatalf("invalid range accepted: %v", bounds)
			}
		}
	}
}
