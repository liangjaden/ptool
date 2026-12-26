package assessment

import (
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
)

func TestChargedAdmissionReservesCurrentFreeRemainder(t *testing.T) {
	for _, state := range []string{"downloading", "paused", "error", "unknown promotion", "expired promotion"} {
		t.Run(state, func(t *testing.T) {
			s := planTestSnapshot()
			s.Account.UserUploaded, s.Account.UserDownloaded = 24*GiB, 10*GiB
			free := planTestRetained(s, 90, 8*GiB, 3*GiB, false)
			free.State = state
			if state == "expired promotion" {
				free.Meta["dcet"] = s.Now - 3600
			}
			s.Torrents = []*client.Torrent{free}
			p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", 10*GiB, true), planTestCandidate("2", 5*GiB, true)}, niceptTestOptions(), 0)
			if p.Pool.FreeRemaining != 5*GiB || p.PendingCharged != 5*GiB || p.ChargedBudget != 5*GiB ||
				len(p.Candidates) != 1 || p.Candidates[0].Size != 5*GiB {
				t.Fatalf("free exposure must consume credit before charged admission: %+v", p)
			}
		})
	}
}

func TestFreeExposureAddsToUnreportedCompletedChargedCommitment(t *testing.T) {
	s := planTestSnapshot()
	s.Account.UserUploaded, s.Account.UserDownloaded = 24*GiB, 10*GiB
	free := planTestRetained(s, 90, 5*GiB, 0, false)
	charged := planTestRetained(s, 91, 4*GiB, 4*GiB, true)
	charged.Meta["aend"], charged.Meta["dend"] = 4*GiB, 14*GiB
	s.Torrents = []*client.Torrent{free, charged}
	p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", 2*GiB, true)}, niceptTestOptions(), 0)
	if p.PendingCharged != 9*GiB || p.ChargedBudget != GiB || len(p.Candidates) != 0 {
		t.Fatalf("disjoint free exposure and charged reporting lag must both be reserved: %+v", p)
	}
	free.SizeCompleted = free.Size
	p = requirePlan(t, s, []*site.Torrent{planTestCandidate("1", 5*GiB, true)}, niceptTestOptions(), 0)
	if p.Pool.FreeRemaining != 0 || p.PendingCharged != 4*GiB || p.ChargedBudget != 6*GiB || len(p.Candidates) != 1 {
		t.Fatalf("completed free contents no longer reserve future bytes: %+v", p)
	}
}

// Free startup intentionally remains available without prior upload credit.
// It still depends on the live promotion and subsequent monitoring: this
// policy does not promise an absolute lifetime ratio when that promotion ends.
func TestFreeStartupRemainsExplicitDespiteNoChargedBudget(t *testing.T) {
	s := planTestSnapshot()
	p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, false)}, niceptTestOptions(), 0)
	if p.ChargedBudget != 0 || len(p.Candidates) != 1 {
		t.Fatalf("bounded initial free startup was lost: %+v", p)
	}
}
