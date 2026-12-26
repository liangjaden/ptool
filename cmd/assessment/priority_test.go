package assessment

import (
	"testing"

	"github.com/sagan/ptool/site"
)

func aggressiveOptions() Options {
	o := niceptTestOptions()
	o.TorrentMaxSize, o.FreePoolSize, o.MaxDiskSize = 100*GiB, 400*GiB, 600*GiB
	o.Priority = PriorityBonusBootstrap
	return o
}

func matureFree(s Snapshot, id string, gib, seeders int64) *site.Torrent {
	t := planTestCandidate(id, gib*GiB, false)
	t.Time, t.Seeders, t.Leechers = s.Now-200*7*24*3600, seeders, 0
	return t
}

func TestBonusBootstrapRanksScarceFreeBeforeCountedAndChoosesSmallerProbe(t *testing.T) {
	s := planTestSnapshot()
	s.Account.UserUploaded = 100 * GiB
	o := aggressiveOptions()
	o.MaxDownloading = 1
	paid := planTestCandidate("1", GiB, true)
	paid.Leechers = 100
	candidates := []*site.Torrent{paid, matureFree(s, "2", 88, 1), matureFree(s, "3", 53, 1), matureFree(s, "4", 22, 27)}
	p := requirePlan(t, s, candidates, o, 50*GiB)
	if len(p.Candidates) != 1 || p.Candidates[0].Id != "nicept.3" {
		t.Fatalf("unexpected first probe: %+v", p.Candidates)
	}
	o.Priority = PriorityCounted
	p = requirePlan(t, s, candidates, o, 50*GiB)
	if len(p.Candidates) != 1 || p.Candidates[0] != paid {
		t.Fatal("default counted priority changed")
	}
}

func TestBonusBootstrapReturnsToCountedWhenBonusMetOrFreeQuotaFull(t *testing.T) {
	for _, mode := range []string{"bonus met", "free quota full"} {
		t.Run(mode, func(t *testing.T) {
			s := planTestSnapshot()
			s.Account.UserUploaded = 100 * GiB
			o := aggressiveOptions()
			o.MaxDownloading = 1
			if mode == "bonus met" {
				s.Assessment.Bonus = s.Assessment.BonusRequired
			} else {
				s.Torrents = append(s.Torrents, planTestRetained(s, 99, 400*GiB, 400*GiB, false))
			}
			paid := planTestCandidate("1", GiB, true)
			p := requirePlan(t, s, []*site.Torrent{matureFree(s, "2", 53, 1), paid}, o, 50*GiB)
			if len(p.Candidates) != 1 || p.Candidates[0] != paid {
				t.Fatal("counted work did not resume")
			}
		})
	}
}

func TestBonusBootstrapPreservesAdmissionGuards(t *testing.T) {
	for _, mode := range []string{"unmet hr", "two downloads", "expired promotion", "paid", "over size", "retained quota", "ratio budget"} {
		t.Run(mode, func(t *testing.T) {
			s := planTestSnapshot()
			o := aggressiveOptions()
			c := matureFree(s, "1", 53, 1)
			switch mode {
			case "unmet hr":
				s.HnR.Unreached = 1
			case "two downloads":
				s.Torrents = append(s.Torrents, planTestRetained(s, 2, GiB, 0, false), planTestRetained(s, 3, GiB, 0, false))
			case "expired promotion":
				c.DiscountEndTime = s.Now + 23*3600
			case "paid":
				c.Paid = true
			case "over size":
				c.Size = 101 * GiB
			case "retained quota":
				s.Torrents = append(s.Torrents, planTestRetained(s, 2, 590*GiB, 590*GiB, true))
			case "ratio budget":
				c.DownloadMultiplier = 1
			}
			p := requirePlan(t, s, []*site.Torrent{c}, o, 50*GiB)
			if len(p.Candidates) != 0 {
				t.Fatalf("guard bypassed: %s", mode)
			}
		})
	}
}

func TestBonusBootstrapKeepsAllClientCommitmentsAndRequiresActualReclaim(t *testing.T) {
	s := planTestSnapshot()
	o := aggressiveOptions()
	o.MaxDownloading = 1
	s.Client.FreeSpaceOnDisk = 120 * GiB
	s.Client.UnfinishedSize = 30 * GiB
	p := requirePlan(t, s, []*site.Torrent{matureFree(s, "1", 53, 1)}, o, 50*GiB)
	if p.AvailableSpace != 40*GiB || len(p.Candidates) != 1 {
		t.Fatal("client commitments lost or pressure-reclaim path changed")
	}
	// Planning can select one pressure candidate; it does not credit a byte of
	// proposed deletion. Executor tests verify the real-space refresh boundary.
	if s.Client.FreeSpaceOnDisk != 120*GiB || s.Client.UnfinishedSize != 30*GiB {
		t.Fatal("planner mutated disk state")
	}
}

func TestBonusBootstrapRejectsUnknownPriorityAndOtherSites(t *testing.T) {
	o := aggressiveOptions()
	o.Priority = "unknown"
	if o.Validate() == nil {
		t.Fatal("unknown priority accepted")
	}
	o.Priority = PriorityBonusBootstrap
	s := planTestSnapshot()
	s.SiteName = "another"
	if _, err := BuildPlan(s, nil, o, 0); err == nil {
		t.Fatal("NicePT priority enabled on another site")
	}
	if bonusDensity(&site.Torrent{Time: s.Now + 1, Seeders: 1}, s.Now) != 0 {
		t.Fatal("future age guessed")
	}
}
