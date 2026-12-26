package common

import (
	"context"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

func TestSeedingExecutionRejectsExistingContentRootBeforeReclaim(t *testing.T) {
	c, s, p := seedingFixture(20, 1)
	plannedSeedingDeletion(c, &p, 100)
	c.torrents["protected"] = &client.Torrent{InfoHash: "protected", Category: "manual", Tags: []string{client.RetentionTag},
		Size: 20, SizeTotal: 20, SizeCompleted: 20, ContentPath: "/data/1"}
	if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil || c.adds != 0 || c.deletes != 0 {
		t.Fatalf("a different hash must not replace existing protected contents: adds=%d deletes=%d err=%v", c.adds, c.deletes, err)
	}
}

func TestSeedingExecutionReservesContentRootsAcrossSubmissions(t *testing.T) {
	c, s, p := seedingFixture(20, 2)
	// Two different hashes with the same single-file name must not overwrite
	// one another, including while content paths have not appeared in qB yet.
	s.contents["2"] = []byte("d4:infod6:lengthi21e4:name1:112:piece lengthi1024e6:pieces20:01234567890123456789ee")
	if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil || c.adds != 1 {
		t.Fatalf("submitted content root was reused: adds=%d err=%v", c.adds, err)
	}
}

func TestSeedingExecutionRechecksPromotionBeforeAnyWrite(t *testing.T) {
	for _, deadline := range []int64{1, util.Now() + 3599, util.Now() + 3600} {
		c, s, p := seedingFixture(20, 1)
		p.MinPromotionSeconds = 3600
		p.Candidates[0].DiscountEndTime = deadline
		plannedSeedingDeletion(c, &p, 100)
		if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil || c.adds != 0 || c.deletes != 0 {
			t.Fatalf("expired/near-end candidate caused a mutation: adds=%d deletes=%d err=%v", c.adds, c.deletes, err)
		}
	}
	c, s, p := seedingFixture(20, 1)
	p.Candidates[0].DiscountEndTime = util.Now() + 7200
	plannedSeedingDeletion(c, &p, 100)
	c.onShared = func(*seedingClient) { p.Candidates[0].DiscountEndTime = 1 }
	if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil || c.deletes != 0 || c.adds != 0 {
		t.Fatalf("promotion ending during shared-file inspection must revoke deletion: err=%v", err)
	}
}

func TestSeedingExecutionPreservesConfiguredDiskReserve(t *testing.T) {
	for _, test := range []struct {
		free, reserve int64
		wantAdds      int
	}{{29, 10, 0}, {30, 10, 1}, {20, 0, 1}, {20, -1, 1}} {
		c, s, p := seedingFixture(20, 1)
		c.status.FreeSpaceOnDisk, c.config.BrushMinDiskSpaceValue = test.free, test.reserve
		_, err := ExecuteSeeding(context.Background(), c, s, p)
		if c.adds != test.wantAdds || (err != nil) != (test.wantAdds == 0) || c.config.BrushMinDiskSpaceValue != test.reserve {
			t.Fatalf("reserve=%d free=%d adds=%d err=%v", test.reserve, test.free, c.adds, err)
		}
	}
}

func TestSeedingExecutionRejectsInconsistentAccounting(t *testing.T) {
	for _, name := range []string{"completed exceeds selected", "total below selected", "total unknown", "negative total"} {
		t.Run(name, func(t *testing.T) {
			c, s, p := seedingFixture(20, 1)
			external := &client.Torrent{InfoHash: "external", Category: "manual", Size: 20, SizeTotal: 20, SizeCompleted: 10}
			switch name {
			case "completed exceeds selected":
				external.SizeCompleted = 21
			case "total below selected":
				external.SizeTotal = 19
			case "total unknown":
				external.SizeTotal = 0
			case "negative total":
				external.SizeTotal = -1
			}
			c.torrents[external.InfoHash] = external
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil || c.adds != 0 || c.deletes != 0 {
				t.Fatalf("invalid accounting caused mutation: err=%v", err)
			}
		})
	}
}

func TestSeedingExecutionRechecksNoDelAndStrategyAfterSharedInspection(t *testing.T) {
	for _, name := range []string{"NoDel", "NoAdd", "seeders", "paused", "protection", "path", "unknown disk"} {
		t.Run(name, func(t *testing.T) {
			c, s, p := seedingFixture(20, 1)
			old := plannedSeedingDeletion(c, &p, 100)
			old.Seeders = 10
			p.CanReclaim = func(current *client.Torrent, _ *site.Torrent, _ int64) bool { return current.Seeders >= 4 }
			c.onShared = func(*seedingClient) {
				switch name {
				case "NoDel":
					c.status.NoDel = true
				case "NoAdd":
					c.status.NoAdd = true
				case "seeders":
					old.Seeders = 1
				case "paused":
					old.State = "paused"
				case "protection":
					old.Tags = append(old.Tags, client.RetentionTag)
				case "path":
					old.ContentPath = "/data/moved"
				case "unknown disk":
					c.status.FreeSpaceOnDisk = -1
				}
			}
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil || c.deletes != 0 || c.adds != 0 {
				t.Fatalf("late %s change did not revoke mutation: adds=%d deletes=%d err=%v", name, c.adds, c.deletes, err)
			}
		})
	}
}
