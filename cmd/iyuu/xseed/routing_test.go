package xseed

import (
	"context"
	"github.com/glebarez/sqlite"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
	"gorm.io/gorm"
	"testing"
)

func TestMetadataRetry(t *testing.T) {
	for _, r := range []common.XseedResult{{NeedsCheck: true, RouteReason: "export-unavailable"}, {NeedsCheck: true, RouteReason: "piece-length"}, {NeedsCheck: true, RouteReason: "invalid-export", Pending: true}, {Conflict: true}} {
		n := 0
		out, err := routeWithRetry(context.Background(), "test", func() (common.XseedResult, error) {
			n++
			if n == 1 {
				return r, nil
			}
			return common.XseedResult{MatchedPieces: true, Verified: true}, nil
		})
		if err != nil || out.Verified != (r.RouteReason == "export-unavailable") || n > 2 {
			t.Fatal(out, n, err)
		}
	}
}
func TestMismatchPair(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&iyuu.Meta{}); err != nil {
		t.Fatal(err)
	}
	if saveMismatch(db, "a", "s", "d", common.XseedResult{Pending: true}) == nil {
		t.Fatal("ambiguous saved")
	}
	for _, r := range []common.XseedResult{{Conflict: true}, {IncompleteStopped: true}} {
		if err := saveMismatch(db, "a", "s", "d", r); err != nil {
			t.Fatal(err)
		}
		held, err := loadMismatches(db, "a")
		if err != nil || !held[mismatchKey("a", "s", "d")] || held[mismatchKey("a", "new", "d")] || len(held) != 1 {
			t.Fatal(held, err)
		}
	}
}
