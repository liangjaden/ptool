package assessment

import (
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"testing"
)

func TestExplicitPhysicalSpaceModeCanCompleteGoalBeyondOldQuota(t *testing.T) {
	s := planTestSnapshot()
	s.Assessment.Downloaded = 195 * GiB
	s.Account.UserUploaded = 2000 * GiB
	s.Account.UserDownloaded = 195 * GiB
	s.Torrents = []*client.Torrent{planTestRetained(s, 90, 601*GiB, 601*GiB, false)}
	o := niceptTestOptions()
	o.FreePoolSize = 400 * GiB
	o.MaxDiskSize = 0
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	candidates := []*site.Torrent{planTestCandidate("1", 6*GiB, true)}
	large := planTestCandidate("2", 9*GiB, true)
	large.Leechers = 1000
	candidates = append(candidates, large)
	p := requirePlan(t, s, candidates, o, 50*GiB)
	if len(p.Candidates) != 1 || p.Candidates[0].Size != 6*GiB || p.RemainingTarget != 5*GiB {
		t.Fatalf("arbitrary retained cap blocked real deficit: %+v", p)
	}
	o.MaxDiskSize = 600 * GiB
	requireStoppedPlan(t, requirePlan(t, s, candidates, o, 50*GiB), "retained disk quota")
	o.MaxDiskSize = 0
	s.HnR.Unreached = 1
	requireStoppedPlan(t, requirePlan(t, s, candidates, o, 50*GiB), "unmet H&R")
	s.HnR.Unreached = 0
	s.Account.UserUploaded = 200 * GiB
	if len(requirePlan(t, s, candidates, o, 50*GiB).Candidates) != 0 {
		t.Fatal("ratio budget bypassed")
	}
	s.Account.UserUploaded = 2000 * GiB
	s.Client.FreeSpaceOnDisk = -1
	requireStoppedPlan(t, requirePlan(t, s, candidates, o, 50*GiB), "unknown")
	s.Client.FreeSpaceOnDisk = 55 * GiB
	s.Client.UnfinishedSize = 10 * GiB
	if requirePlan(t, s, candidates, o, 50*GiB).AvailableSpace != 0 {
		t.Fatal("all-client commitments or reserve bypassed")
	}
	s.Assessment.Downloaded = 200 * GiB
	if len(requirePlan(t, s, candidates, o, 50*GiB).Candidates) != 0 {
		t.Fatal("counted candidate accepted after download goal met")
	}
}
