package retention

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/sagan/ptool/site"
)

type budgetedSeederQuery struct {
	pages      int
	minSeeders int64
}

type minimumSeedersSite struct {
	*fakeSite
	queries []budgetedSeederQuery
}

func (p *minimumSeedersSite) GetIloliRetentionBudgetedCandidatesWithMinSeeders(pages int, minSeeders int64) ([]*site.Torrent, error) {
	p.queries = append(p.queries, budgetedSeederQuery{pages, minSeeders})
	// Deliberately return unfiltered rows: local admission must still enforce
	// the requested range even if the server ignores its query parameters.
	return p.fakeSite.GetIloliRetentionCandidates(pages)
}

func TestOrdinaryMinimumSeedersIsBoundedAndDefaultsToOne(t *testing.T) {
	if o := defaultOptions(); o.MinSeeders != 1 {
		t.Fatalf("default minimum seeders changed: %d", o.MinSeeders)
	}
	flag := command.Flags().Lookup("min-seeders")
	if flag == nil || flag.DefValue != "1" {
		t.Fatal("ordinary CLI minimum-seeders flag is missing or has the wrong default")
	}
	for _, minimum := range []int64{-1, 0, 1, 2, 3, 4, 5, 6} {
		o := defaultOptions()
		o.MinSeeders = minimum
		if got := o.validate() == nil; got != (minimum >= 1 && minimum <= 5) {
			t.Fatalf("minimum seeders %d validation accepted=%v", minimum, got)
		}
	}
}

func TestMinimumSeedersCannotOverrideFastValidation(t *testing.T) {
	for _, minimum := range []int64{2, 5} {
		o := fastOptions()
		o.MinSeeders = minimum
		if o.validate() == nil {
			t.Fatalf("ordinary source floor changed the fast profile: %d", minimum)
		}
	}
	// Explicit CLI use is rejected even when the supplied value is the ordinary
	// default, rather than silently ignoring a user-requested source limit.
	oldCLI := cli
	defer func() { cli = oldCLI }()
	for _, value := range []string{"1", "2", "5"} {
		cli = fastOptions()
		c := &cobra.Command{}
		c.Flags().Int64("min-seeders", 1, "")
		if err := c.Flags().Set("min-seeders", value); err != nil {
			t.Fatal(err)
		}
		err := run(c, []string{"unused-client", "unused-site"})
		if err == nil || !strings.Contains(err.Error(), "--min-seeders cannot be combined with --fast-validation") {
			t.Fatalf("ambiguous fast CLI source floor was accepted: %v", err)
		}
	}
}

func TestOrdinaryMinimumSeedersFiltersPreviewWithoutChangingUpperBoundOrOrder(t *testing.T) {
	for _, charged := range []bool{false, true} {
		for _, tc := range []struct {
			minimum int64
			wantIDs []string
			rejects int
		}{
			{1, []string{"1", "2"}, 1},
			{2, []string{"2", "5"}, 2},
			{5, []string{"5"}, 3},
		} {
			t.Run(fmt.Sprintf("charged_%v_min_%d", charged, tc.minimum), func(t *testing.T) {
				f, p, o := fixture()
				if charged {
					o = chargedOptions()
					chargedCredit(p, o, 200*gib)
				}
				o.MinSeeders = tc.minimum
				for _, seeders := range []int64{1, 2, 5, 6} {
					row := candidate(int(seeders), 8*gib)
					row.Seeders = seeders
					if charged {
						row.DownloadMultiplier = 1
					}
					p.candidates = append(p.candidates, row)
				}
				provider := &minimumSeedersSite{fakeSite: p}
				r, err := execute(context.Background(), f, provider, provider, o)
				if err != nil {
					t.Fatal(err)
				}
				var ids []string
				for _, c := range r.Candidates {
					ids = append(ids, c.ID)
				}
				if !slices.Equal(ids, tc.wantIDs) || r.Rejected["seeder_range"] != tc.rejects {
					t.Fatalf("source bounds or ordinary ranking changed: ids=%v rejected=%v", ids, r.Rejected)
				}
				if f.adds != 0 || p.metadataCalls != 0 {
					t.Fatal("source-filtered preview requested metadata or added a task")
				}
				var wantQueries []budgetedSeederQuery
				if charged {
					wantQueries = []budgetedSeederQuery{{o.Pages, tc.minimum}}
				}
				if !slices.Equal(provider.queries, wantQueries) {
					t.Fatalf("preview query did not preserve its page/source bounds: got=%v want=%v", provider.queries, wantQueries)
				}
			})
		}
	}
}

func TestOrdinaryMinimumSeedersRecheckedImmediatelyBeforeSubmission(t *testing.T) {
	for _, charged := range []bool{false, true} {
		for _, tc := range []struct {
			name           string
			initial, fresh int64
			wantAdd        int
			wantMetadata   int
			wantReads      int
		}{
			{"initially below minimum", 1, 2, 0, 0, 1},
			{"falls below minimum", 2, 1, 0, 1, 2},
			{"retains required sources", 2, 2, 1, 1, 2},
			{"rises above fixed maximum", 5, 6, 0, 1, 2},
		} {
			t.Run(fmt.Sprintf("charged_%v_%s", charged, tc.name), func(t *testing.T) {
				f, p, o := fixture()
				if charged {
					o = chargedOptions()
					chargedCredit(p, o, 200*gib)
				}
				o.Apply, o.MinSeeders, o.MaxAdd = true, 2, 1
				addCandidate(t, p, 42, 8*gib, 8*gib, true)
				p.candidates[0].Seeders = tc.initial
				if charged {
					p.candidates[0].DownloadMultiplier = 1
				}
				p.onCandidates = func(call int, rows []*site.Torrent) []*site.Torrent {
					if call == 2 {
						fresh := *rows[0]
						fresh.Seeders = tc.fresh
						return []*site.Torrent{&fresh}
					}
					return rows
				}
				provider := &minimumSeedersSite{fakeSite: p}
				r, err := execute(context.Background(), f, provider, provider, o)
				if err != nil || f.adds != tc.wantAdd || p.metadataCalls != tc.wantMetadata || p.candidateCalls != tc.wantReads {
					t.Fatalf("unexpected bounded admission: adds=%d metadata=%d reads=%d report=%+v err=%v", f.adds, p.metadataCalls, p.candidateCalls, r, err)
				}
				if tc.wantAdd == 0 && r.Rejected["seeder_range"] != 1 {
					t.Fatalf("source change was not rejected by the selected floor/ceiling: %+v", r)
				}
				if tc.wantAdd == 1 && (len(r.Candidates) != 1 || r.Candidates[0].Seeders != tc.fresh || !r.Candidates[0].Added) {
					t.Fatal("successful addition did not use the freshly observed source count")
				}
				var wantQueries []budgetedSeederQuery
				if charged {
					for i := 0; i < tc.wantReads; i++ {
						wantQueries = append(wantQueries, budgetedSeederQuery{o.Pages, o.MinSeeders})
					}
				}
				if !slices.Equal(provider.queries, wantQueries) {
					t.Fatalf("initial/fresh query changed its page/source bounds: got=%v want=%v", provider.queries, wantQueries)
				}
			})
		}
	}
}

func TestBudgetedMinimumSeedersCannotFallBackToUnfilteredAdapter(t *testing.T) {
	_, p, _ := fixture()
	o := chargedOptions()
	o.MinSeeders = 2
	if _, err := readCandidates(p, o); err == nil || !strings.Contains(err.Error(), "minimum-seeders") {
		t.Fatalf("explicit source floor silently used the old adapter: %v", err)
	}
	if p.candidateCalls != 0 {
		t.Fatal("unsupported source floor made an unfiltered listing request")
	}
	o.MinSeeders = 1
	if _, err := readCandidates(p, o); err != nil || p.candidateCalls != 1 {
		t.Fatalf("default source floor lost legacy adapter compatibility: calls=%d err=%v", p.candidateCalls, err)
	}
}

func TestFastValidationDoesNotUseBudgetedSeederQuery(t *testing.T) {
	_, p, _ := fixture()
	provider := &minimumSeedersSite{fakeSite: p}
	if _, err := readCandidates(provider, fastOptions()); err != nil {
		t.Fatal(err)
	}
	if p.candidateCalls != 1 || len(provider.queries) != 0 {
		t.Fatal("ordinary query floor changed fast-validation candidate reads")
	}
}
