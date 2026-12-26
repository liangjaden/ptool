package xseed

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
	"gorm.io/gorm"
)

const mismatchRetryInterval = 24 * time.Hour

type mismatchRecord struct {
	Reason    string `json:"reason"`
	NextRetry int64  `json:"next_retry"`
}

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
func loadMismatches(db *gorm.DB, name string) (map[string]mismatchRecord, error) {
	var rows []iyuu.Meta
	if err := db.Where("key LIKE ?", "xseed-mismatch:"+name+":%").Find(&rows).Error; err != nil {
		return nil, err
	}
	held := map[string]mismatchRecord{}
	for _, row := range rows {
		record := mismatchRecord{Reason: row.Value}
		if err := json.Unmarshal([]byte(row.Value), &record); err != nil || record.Reason == "" {
			record = mismatchRecord{Reason: row.Value}
		}
		held[row.Key] = record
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
	record, err := json.Marshal(mismatchRecord{
		Reason:    reason,
		NextRetry: time.Now().Add(mismatchRetryInterval).Unix(),
	})
	if err != nil {
		return err
	}
	return db.Save(&iyuu.Meta{Key: mismatchKey(name, source, target), Value: string(record)}).Error
}

func clearMismatch(db *gorm.DB, name, source, target string) error {
	return db.Where("key = ?", mismatchKey(name, source, target)).Delete(&iyuu.Meta{}).Error
}
