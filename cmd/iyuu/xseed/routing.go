package xseed

import (
	"context"
	"fmt"
	"time"

	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
	"gorm.io/gorm"
)

// Never retry an ambiguous mutation. A fast-only handoff returns with the
// client lock released and no new torrent submitted.
func routeWithRetry(ctx context.Context, dest string, run func() (common.XseedResult, error)) (common.XseedResult, error) {
	r, err := run()
	if err != nil || !r.NeedsCheck || r.Pending || r.Added || r.Resumed {
		return r, err
	}
	switch r.RouteReason {
	case "export-unavailable", "invalid-export", "files-unavailable":
	default:
		return r, nil
	}
	fmt.Printf("RouteRetry %s reason=%s\n", dest, r.RouteReason)
	select {
	case <-ctx.Done():
		return r, ctx.Err()
	case <-time.After(250 * time.Millisecond):
	}
	next, err := run()
	next.LockWait += r.LockWait
	if err == nil && next.Verified && next.MatchedPieces {
		fmt.Printf("RetryRecovered %s\n", dest)
	}
	return next, err
}

// Only suppress the specific pair. A replacement source or target remains eligible.
func mismatchKey(name, source, target string) string {
	return "xseed-mismatch:" + name + ":" + source + ":" + target
}
func loadMismatches(db *gorm.DB, name string) (map[string]bool, error) {
	var keys []string
	if err := db.Model(&iyuu.Meta{}).Where("key LIKE ?", "xseed-mismatch:"+name+":%").Pluck("key", &keys).Error; err != nil {
		return nil, err
	}
	held := map[string]bool{}
	for _, key := range keys {
		held[key] = true
	}
	return held, nil
}
func saveMismatch(db *gorm.DB, name, source, target string, r common.XseedResult) error {
	reason := "digest-conflict"
	if r.IncompleteStopped {
		reason = "incomplete-stopped"
	} else if !r.Conflict {
		return fmt.Errorf("unconfirmed mismatch")
	}
	return db.Save(&iyuu.Meta{Key: mismatchKey(name, source, target), Value: reason}).Error
}
