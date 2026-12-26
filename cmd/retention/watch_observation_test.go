package retention

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sagan/ptool/site"
)

type observationOnlySite struct {
	*fakeSite
	observationOrders []bool
	admissionReads    int
}

func (p *observationOnlySite) GetIloliRetentionObservationRows(_ int, smallFirst bool) ([]*site.Torrent, error) {
	p.observationOrders = append(p.observationOrders, smallFirst)
	return p.candidates, nil
}

func (p *observationOnlySite) GetIloliRetentionCandidates(int) ([]*site.Torrent, error) {
	p.admissionReads++
	return nil, errors.New("existing tasks are outside the admission list")
}

func (p *observationOnlySite) GetIloliRetentionValidationCandidates(pages int) ([]*site.Torrent, error) {
	return p.GetIloliRetentionCandidates(pages)
}

func (p *observationOnlySite) GetIloliRetentionBudgetedCandidates(pages int) ([]*site.Torrent, error) {
	return p.GetIloliRetentionCandidates(pages)
}

func TestWatchObservesExistingTasksWithoutAdmissionFilters(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1", "2", "3", "4")
	for _, id := range []string{"1", "2"} {
		s.Tasks[id].Fast = false
	}
	markChargedWatch(fc.torrents[1], s.Tasks["2"])
	fc.torrents[0].SizeCompleted, fc.torrents[0].State = 0, "downloading"
	s.Tasks["1"].Complete = false
	p.account.Rank, p.account.UploadedBytes = "高级魔法少女", 40*1024*gib
	p.candidates[0].Seeders, p.candidates[0].ActivityState = 0, "leeching"
	p.candidates[1].Seeders, p.candidates[1].DownloadMultiplier = 6, 1
	p.candidates[2].Seeders, p.candidates[2].HasHnR = 21, true
	p.candidates[3].Paid, p.candidates[3].ActivityState = true, "uploading"
	for _, oldSource := range []string{"ordinary_candidates", "budgeted_candidates", "fast_candidates"} {
		s.Failures[oldSource] = 3
	}
	observer := &observationOnlySite{fakeSite: p}
	if err := observeWatch(context.Background(), fc, observer, observer, s, watchOptions{Pages: 1, Charged: chargedWatchPolicy()}, time.Now); err != nil {
		t.Fatal(err)
	}
	if observer.admissionReads != 0 || len(observer.observationOrders) != 2 || observer.observationOrders[0] || !observer.observationOrders[1] {
		t.Fatalf("watch reused admission filters or lost its bounded ordering: reads=%d orders=%v", observer.admissionReads, observer.observationOrders)
	}
	for id, w := range s.Tasks {
		if w.CoverageGap != 0 || w.SiteObservedAt == 0 {
			t.Fatalf("existing task %s was filtered out: %+v", id, w)
		}
	}
	if s.Tasks["1"].SiteSeeding || !s.Tasks["2"].SiteSeeding || !s.Tasks["3"].SiteSeeding || s.Tasks["4"].SiteSeeding || s.FullPassed {
		t.Fatal("observability substituted for explicit completed featured-seeding evidence")
	}
	if fc.adds != 0 || fc.pauses != 0 || p.metadataCalls != 0 {
		t.Fatal("observation fetched metadata or mutated client tasks")
	}
}
