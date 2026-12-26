package xseed

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/util"
	"gorm.io/gorm/clause"
)

var scheduledScan string
var pendingOnly bool

func unseenSources(all, previous []string) []string {
	old := make(map[string]bool, len(previous))
	for _, h := range previous {
		old[h] = true
	}
	var result []string
	for _, h := range all {
		if !old[h] {
			result = append(result, h)
		}
	}
	return result
}

// Only discovery is incremental. Cached failed candidates remain eligible for retry.
func scanScheduled(mode string, hashes, names []string, scope string, allowed func(string) bool) error {
	key := "scheduledSources:" + util.Sha1String(strings.Join(names, ","))
	var last iyuu.Meta
	if err := iyuu.Db().Where("key = ?", key).Find(&last).Error; err != nil {
		return err
	}
	var previous []string
	if last.Value != "" && mode == "delta" {
		if err := json.Unmarshal([]byte(last.Value), &previous); err != nil {
			return err
		}
	}
	query := unseenSources(hashes, previous)
	fmt.Printf("Discovery %s sources=%d query=%d\n", mode, len(hashes), len(query))
	if len(query) > 0 {
		if err := updateIyuuDatabase(config.Get().IyuuToken, query, scope, allowed); err != nil {
			return err
		}
	}
	data, err := json.Marshal(hashes)
	if err != nil {
		return err
	}
	return iyuu.Db().Clauses(clause.OnConflict{UpdateAll: true}).Create(&iyuu.Meta{Key: key, Value: string(data)}).Error
}

func managedPending(t *client.Torrent) bool {
	if t == nil || t.Category != "_iyuu" || !t.HasTag(client.XseedPendingTag) || !t.HasTag(config.XSEED_TAG) || t.Downloaded != 0 || (t.LowLevelState != "stoppedUP" && t.LowLevelState != "stoppedDL") {
		return false
	}
	return t.HasAnyTag("iyuu-managed,iyuu-20261223-200,iyuu-full-20261223")
}

// Never fetch new metadata or submit a missing task from the maintenance path.
func reviewPending(ctx context.Context, ci client.Client, name string, torrents []*client.Torrent) error {
	held, err := loadMismatches(iyuu.Db(), name)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	heldReviewAttempted := false
	// Handle newer stopped uploads first. Never overlap another full payload check.
	sort.SliceStable(torrents, func(i, j int) bool { return torrents[i].Atime > torrents[j].Atime })
	for _, t := range torrents {
		if !managedPending(t) {
			continue
		}
		var row iyuu.Torrent
		if err := iyuu.Db().Where("info_hash = ?", t.InfoHash).Find(&row).Error; err != nil {
			return err
		}
		if row.TargetInfoHash == "" {
			continue
		}
		if record, ok := held[mismatchKey(name, row.TargetInfoHash, t.InfoHash)]; ok {
			if record.NextRetry > now {
				fmt.Printf("Pending held: prior mismatch cooldown=%ds\n", record.NextRetry-now)
				continue
			}
			if heldReviewAttempted {
				fmt.Println("Pending held: prior mismatch")
				continue
			}
			heldReviewAttempted = true
			fmt.Println("Pending rechecking prior mismatch")
		}
		data, err := ci.ExportTorrentFile(t.InfoHash)
		if err != nil {
			fmt.Println("ReviewDeferred metadata")
			continue
		}
		guard, e := config.LockConfigDirFileContext(ctx, "iyuu-check-"+name+".lock", time.Second)
		if e != nil {
			fmt.Printf("ReviewDeferred lock=%v\n", e)
			continue
		}
		fmt.Printf("ReviewChecking size=%d\n", t.Size)
		result, err := common.AddXseedSafely(ctx, ci, common.XseedRequest{ClientName: name, SourceHash: row.TargetInfoHash, ExpectedHash: t.InfoHash, Contents: data, CheckWait: 2 * time.Hour, RecheckPending: true, PendingOnly: true, TrustMatchingPieces: true, SkipConflict: true})
		guard.Unlock()
		if err != nil && !result.Pending {
			fmt.Printf("ReviewDeferred stage=%s\n", result.Stage)
			continue
		}
		if err != nil {
			fmt.Printf("ReviewDeferred stage=%s\n", result.Stage)
			continue
		}
		if result.Conflict || result.IncompleteStopped {
			if err := saveMismatch(iyuu.Db(), name, row.TargetInfoHash, t.InfoHash, result); err != nil {
				return err
			}
			fmt.Println("Pending held: confirmed mismatch")
			continue
		}
		fmt.Printf("Pending review verified=%t resumed=%t\n", result.Verified, result.Resumed)
		if result.Isolated {
			fmt.Println("ReviewDeferred stopped")
			continue
		}
		if result.Pending && !result.IncompleteStopped {
			fmt.Printf("ReviewDeferred unresolved stage=%s\n", result.Stage)
			continue
		}
		if result.Verified && !result.Pending {
			if err := clearMismatch(iyuu.Db(), name, row.TargetInfoHash, t.InfoHash); err != nil {
				return err
			}
		}
	}
	return nil
}
