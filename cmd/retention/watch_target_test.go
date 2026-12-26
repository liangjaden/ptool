package retention

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

type targetWatchSite struct {
	*fakeSite
	targetCalls       []string
	titles            []string
	targetRows        map[string]*site.Torrent
	targetErr         error
	listCallsAtTarget []int
	onTarget          func()
}

func (p *targetWatchSite) GetIloliRetentionObservationTarget(id, title string) (*site.Torrent, error) {
	if p.onTarget != nil {
		p.onTarget()
	}
	p.targetCalls = append(p.targetCalls, id)
	p.titles = append(p.titles, title)
	p.listCallsAtTarget = append(p.listCallsAtTarget, p.candidateCalls)
	return p.targetRows[id], p.targetErr
}

func TestWatchTargetFallbackOnlyForProtectedCompleteExplicitMissingIDs(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1", "2", "3", "4")
	for _, tor := range fc.torrents {
		tor.Name = "query title__meta.id_1"
	}
	// 1 is missing and completed, 2 will be covered by the later list, 3 incomplete,
	// 4 protected and completed but not explicitly registered for fallback.
	p.candidates = []*site.Torrent{p.candidates[1]}
	s.Tasks["3"].Complete = false
	fc.torrents[2].SizeCompleted, fc.torrents[2].State = 0, "downloading"
	row := candidate(1, gib)
	row.ActivityState = "seeding"
	row.Tags = append(row.Tags, "iloli-category:405")
	tp := &targetWatchSite{fakeSite: p, targetRows: map[string]*site.Torrent{"1": row}}
	if err := observeWatch(context.Background(), fc, tp, tp, s, watchOptions{Pages: 1, ObserveIDs: []string{"1", "2", "3", "99"}}, time.Now); err != nil {
		t.Fatal(err)
	}
	if len(tp.targetCalls) != 1 || tp.targetCalls[0] != "1" || len(tp.titles) != 1 || tp.titles[0] != "query title" || tp.listCallsAtTarget[0] != 1 {
		t.Fatalf("fallback scope or metadata stripping failed: calls=%v titles=%v", tp.targetCalls, tp.titles)
	}
	if !s.Tasks["1"].SiteSeeding || s.Tasks["1"].SiteObservedAt == 0 || s.Tasks["4"].SiteSeeding || fc.pauses != 0 {
		t.Fatal("fallback changed an unrelated task or failed to retain verified observation")
	}
}

func TestWatchCompletedTargetsPrecedeUnrelatedListsAndAreNotOverwritten(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1", "2")
	for _, tor := range fc.torrents {
		tor.Name = "query title"
	}
	row := candidate(1, gib)
	row.ActivityState = "seeding"
	row.Tags = append(row.Tags, "iloli-category:405")
	p.candidates[0].ActivityState = "uploading"
	tp := &targetWatchSite{fakeSite: p, targetRows: map[string]*site.Torrent{"1": row}}
	if err := observeWatch(context.Background(), fc, tp, tp, s, watchOptions{Pages: 1, ObserveIDs: []string{"1", "2"}}, time.Now); err != nil {
		t.Fatal(err)
	}
	if len(tp.targetCalls) != 2 || tp.listCallsAtTarget[0] != 0 || tp.listCallsAtTarget[1] != 0 || !s.Tasks["1"].SiteSeeding {
		t.Fatal("old list delayed or overwrote the completed new sample evidence")
	}
}

func TestWatchFreePromotionSafetyActsBeforeTargetLookup(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1", "2")
	for _, tor := range fc.torrents {
		tor.Name = "query title"
	}
	fc.torrents[1].SizeCompleted, fc.torrents[1].State = 0, "downloading"
	s.Tasks["2"].Complete = false
	p.candidates = p.candidates[1:]
	p.candidates[0].DownloadMultiplier = 1
	tp := &targetWatchSite{fakeSite: p}
	tp.onTarget = func() {
		if s.Tasks["2"].PauseReason != "free_promotion_ended" {
			t.Fatal("target lookup ran before free promotion safety action")
		}
	}
	if err := observeWatch(context.Background(), fc, tp, tp, s, watchOptions{Pages: 1, ObserveIDs: []string{"1"}}, time.Now); err != nil {
		t.Fatal(err)
	}
	if len(tp.targetCalls) != 1 || tp.listCallsAtTarget[0] != 1 || fc.pauses != 0 {
		t.Fatal("read-only test exceeded its authority or safety ordering was lost")
	}
}

func TestWatchEarlierFreeDeadlineActsBeforeTargetLookup(t *testing.T) {
	fc, p, s, now := watchCompletedFixture("1", "2")
	for _, tor := range fc.torrents {
		tor.Name = "query title"
	}
	fc.torrents[1].SizeCompleted, fc.torrents[1].State = 0, "downloading"
	s.Tasks["2"].Complete = false
	p.candidates = p.candidates[1:]
	p.candidates[0].DownloadMultiplier = 0
	p.candidates[0].DiscountEndTime = now + 3600
	tp := &targetWatchSite{fakeSite: p}
	tp.onTarget = func() {
		if s.Tasks["2"].Deadline != now+3600 || s.Tasks["2"].PauseReason != "free_deadline_within_two_hours" {
			t.Fatal("target lookup preceded the newly shortened free deadline guard")
		}
	}
	if err := observeWatch(context.Background(), fc, tp, tp, s, watchOptions{Pages: 1, ObserveIDs: []string{"1"}}, func() time.Time { return time.Unix(now, 0) }); err != nil {
		t.Fatal(err)
	}
	if len(tp.targetCalls) != 1 || tp.listCallsAtTarget[0] != 1 || fc.pauses != 0 {
		t.Fatal("read-only test exceeded its authority or earlier deadline safety ordering was lost")
	}
}

func TestWatchCurrentFormulaUsesCurrentNAndResetsMissingEvidence(t *testing.T) {
	fc, p, s, now := watchCompletedFixture("1")
	row := p.candidates[0]
	row.Seeders = 3
	row.Time = now - 7*86400
	row.Size = 2 * gib
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, func() time.Time { return time.Unix(now, 0) }); err != nil {
		t.Fatal(err)
	}
	w := s.Tasks["1"]
	g, _ := nexusphp.IloliSeedAgeFactor(1)
	f, _ := nexusphp.IloliSeedSizeFactor(float64(w.Size) / float64(gib))
	h, _ := nexusphp.IloliSeederFactor(3)
	if w.SiteSeedersCurrent == nil || *w.SiteSeedersCurrent != 3 || w.SiteAgeWeeksCurrent == nil || *w.SiteAgeWeeksCurrent != 1 || w.FormulaAContributionCurrent == nil || math.Abs(*w.FormulaAContributionCurrent-g*f*h) > 1e-9 || w.SiteModelObservedAt != now {
		t.Fatal("current model did not use known full size and N already including self")
	}
	row.ActivityState = "uploading"
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, func() time.Time { return time.Unix(now+1, 0) }); err != nil {
		t.Fatal(err)
	}
	if w.SiteSeedersCurrent != nil || w.SiteAgeWeeksCurrent != nil || w.FormulaAContributionCurrent != nil || w.SiteModelObservedAt != 0 {
		t.Fatal("stale model survived missing explicit own seeding evidence")
	}
}

func TestWatchTargetFailureHistoryRecoversAndRetires(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1")
	fc.torrents[0].Name = "query title"
	s.Failures["target_observation:1"] = 3
	s.Failures["target_observation:9"] = 3
	tp := &targetWatchSite{fakeSite: p, targetErr: errors.New("temporary transport")}
	if err := observeWatch(context.Background(), fc, tp, tp, s, watchOptions{Pages: 1, ObserveIDs: []string{"1"}}, time.Now); err != nil {
		t.Fatal(err)
	}
	if !s.Tasks["1"].SiteSeeding || s.Failures["target_observation:1"] != 0 {
		t.Fatal("valid ordinary evidence did not recover target coverage")
	}
	if _, ok := s.Failures["target_observation:9"]; ok {
		t.Fatal("retired target failure persisted")
	}
}

func TestWatchTargetParseFailureRequiresImmediateAttention(t *testing.T) {
	for _, phase := range []string{"target_parse", "target_deduplicate"} {
		s := newWatchState("local")
		s.ErrorDetails = map[string]string{"target_observation:1": "phase=" + phase + " category=evidence_invalid"}
		if watchAttentionError(s) == nil {
			t.Fatal("explicit target parse failure did not require attention")
		}
	}
}

func TestWatchTargetFallbackRejectsWrongIdentityFeaturedAndExactSize(t *testing.T) {
	for _, mode := range []string{"wrong_id", "wrong_hash", "exact_size", "missing_featured", "missing_category", "uploading", "empty", "failure"} {
		t.Run(mode, func(t *testing.T) {
			fc, p, s, _ := watchCompletedFixture("1")
			p.candidates = nil
			fc.torrents[0].Name = "query title"
			row := candidate(1, gib)
			row.ActivityState = "seeding"
			row.Tags = append(row.Tags, "iloli-category:405")
			tp := &targetWatchSite{fakeSite: p, targetRows: map[string]*site.Torrent{"1": row}}
			switch mode {
			case "wrong_id":
				row.Id = "ilolicon.2"
			case "wrong_hash":
				row.InfoHash = strings.Repeat("f", 40)
			case "exact_size":
				row.IsSizeAccurate = true
				row.Size++
			case "missing_featured":
				row.Tags = []string{"iloli-category:405"}
			case "missing_category":
				row.Tags = []string{"精选"}
			case "uploading":
				row.ActivityState = "uploading"
			case "empty":
				tp.targetRows = nil
			case "failure":
				tp.targetErr = errors.New("transport unavailable")
			}
			if err := observeWatch(context.Background(), fc, tp, tp, s, watchOptions{Pages: 1, ObserveIDs: []string{"1"}}, time.Now); err != nil {
				t.Fatal(err)
			}
			if s.Tasks["1"].SiteSeeding || len(tp.targetCalls) != 1 || fc.pauses != 0 {
				t.Fatal("invalid fallback became qualified evidence or changed client")
			}
		})
	}
}

func TestWatchTargetFallbackStopsAtContextBudget(t *testing.T) {
	_, p, s, _ := watchCompletedFixture("1")
	tor, _ := watchFixture("1")
	tor.SizeCompleted, tor.State, tor.Name = tor.Size, "seeding", "query title"
	w := s.Tasks["1"]
	w.ProtectionOK = true
	w.Complete = true
	tp := &targetWatchSite{fakeSite: p}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := supplementWatchObservationTargets(ctx, tp, []string{"1"}, map[string]*client.Torrent{"1": tor}, s, map[string]*site.Torrent{}, map[string]int64{}, time.Now); err != nil {
		t.Fatal(err)
	}
	if len(tp.targetCalls) != 0 {
		t.Fatal("exhausted command budget made a target request")
	}
}

func TestWatchObservationIDsAreBoundedAndUnique(t *testing.T) {
	for _, ids := range [][]string{{"0"}, {"01"}, {"1", "1"}, {"1", "2", "3", "4", "5"}, {"1&x=y"}} {
		if validateWatchObservationIDs(ids) == nil {
			t.Fatalf("invalid targets accepted: %v", ids)
		}
	}
	if err := validateWatchObservationIDs([]string{"1", "2", "3", "4"}); err != nil {
		t.Fatal(err)
	}
}
