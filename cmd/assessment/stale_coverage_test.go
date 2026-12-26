package assessment

import (
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"testing"
)

func TestNicePTStaleCompletedCoverageKeepsRatioReservation(t *testing.T) {
	for _, age := range []int64{2*3600 - 1, 2 * 3600} {
		s := planTestSnapshot()
		s.Account.UserUploaded = 1000 * GiB
		t1 := planTestRetained(s, 90, 200*GiB, 200*GiB, true)
		t1.Ctime = s.Now - age
		t1.Meta["aend"] = 200 * GiB
		t1.Meta["dend"] = 200 * GiB
		s.Torrents = []*client.Torrent{t1}
		p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, true)}, niceptTestOptions(), 0)
		if p.PendingCharged != 200*GiB {
			t.Fatalf("ratio reservation released: %+v", p)
		}
		if age < 2*3600 && p.RemainingTarget != 0 {
			t.Fatalf("fresh reservation lost: %+v", p)
		}
		if age >= 2*3600 && (p.RemainingTarget != 200*GiB || len(p.Candidates) != 1) {
			t.Fatalf("stale completion still hides site deficit: %+v", p)
		}
		s.Account.UserUploaded = 200 * GiB
		p = requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, true)}, niceptTestOptions(), 0)
		if len(p.Candidates) != 0 {
			t.Fatal("replacement spent reserved ratio budget")
		}
	}
}

func TestNicePTStaleCoverageIntervals(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		site, oldEnd, newEnd, want int64
		overlap                    bool
	}{
		{"credited old preserves pending new", 100, 100, 200, 0, false},
		{"uncredited old expires only own interval", 0, 100, 200, 100, false},
		{"partial old credit", 50, 100, 200, 50, false},
		{"overlap counted once", 0, 100, 200, 100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := planTestSnapshot()
			s.Assessment.Downloaded = tc.site * GiB
			s.Account.UserDownloaded = tc.site * GiB
			s.Account.UserUploaded = 1000 * GiB
			old := planTestRetained(s, 90, 100*GiB, 100*GiB, true)
			old.Meta["aend"] = tc.oldEnd * GiB
			old.Meta["dend"] = tc.oldEnd * GiB
			old.Ctime = s.Now - 2*3600
			fresh := planTestRetained(s, 91, 100*GiB, 0, true)
			fresh.Meta["aend"] = tc.newEnd * GiB
			fresh.Meta["dend"] = tc.newEnd * GiB
			s.Torrents = []*client.Torrent{old, fresh}
			if tc.overlap {
				dupe := *old
				s.Torrents = append(s.Torrents, &dupe)
			}
			p := requirePlan(t, s, nil, niceptTestOptions(), 0)
			if p.RemainingTarget != tc.want*GiB {
				t.Fatalf("coverage mismatch: %+v", p)
			}
			if p.PendingCharged != (tc.newEnd-tc.site)*GiB {
				t.Fatalf("ratio reserve changed: %+v", p)
			}
		})
	}
}
