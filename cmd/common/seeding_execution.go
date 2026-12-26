package common

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

// SeedingPlan limits execution to the candidate and reclaim sets approved by a
// strategy. Pool accounting includes every task in Category, regardless of tags.
type SeedingPlan struct {
	Category, SourceTag     string
	Quota, MinSize, MaxSize int64
	MaxUnfinished           int
	Candidates              []*site.Torrent
	Reclaim                 []*client.Torrent
	Option                  *client.TorrentOption
	RecordOriginalSeeders   bool
	MinPromotionSeconds     int64
	CanReclaim              func(current *client.Torrent, candidate *site.Torrent, now int64) bool
}

type SeedingExecution struct {
	AddedHashes []string
	DeletedIDs  []string
}

// SeedingPoolUsage counts paused, protected and otherwise unclassified tasks.
// Saturation keeps malformed or exceptionally large snapshots fail-closed.
func SeedingPoolUsage(torrents []*client.Torrent, category string) (size int64, unfinished int) {
	for _, torrent := range torrents {
		if torrent == nil || torrent.Category != category {
			continue
		}
		size = seedingSizeSum(size, max(int64(0), torrent.Size))
		if torrent.Size <= 0 || !torrent.IsComplete() {
			unfinished++
		}
	}
	return
}

func seedingSizeSum(a, b int64) int64 {
	if b > math.MaxInt64-a {
		return math.MaxInt64
	}
	return a + b
}

type seedingSnapshot struct {
	status       *client.Status
	torrents     map[string]*client.Torrent
	poolSize     int64
	unfinished   int
	pendingSpace int64
}

func refreshSeedingSnapshot(instance client.Client, plan SeedingPlan, submitted map[string]int64) (*seedingSnapshot, error) {
	instance.PurgeCache()
	torrents, err := instance.GetTorrents("", "", true)
	if err != nil {
		return nil, fmt.Errorf("refresh all client torrents: %w", err)
	}
	status, err := instance.GetStatus()
	if err != nil {
		return nil, fmt.Errorf("refresh client status: %w", err)
	}
	if status == nil {
		return nil, fmt.Errorf("client status is unavailable")
	}
	copyStatus := *status
	snapshot := &seedingSnapshot{status: &copyStatus, torrents: map[string]*client.Torrent{}}
	snapshot.poolSize, snapshot.unfinished = SeedingPoolUsage(torrents, plan.Category)
	var remaining int64
	for _, torrent := range torrents {
		if torrent == nil || torrent.InfoHash == "" || torrent.Size < 0 || torrent.SizeCompleted < 0 ||
			torrent.SizeCompleted > torrent.Size || torrent.SizeTotal < torrent.Size {
			return nil, fmt.Errorf("client returned incomplete torrent accounting")
		}
		if _, exists := snapshot.torrents[torrent.InfoHash]; exists {
			return nil, fmt.Errorf("duplicate client torrent identity")
		}
		if torrent.Size == 0 && submitted[torrent.InfoHash] == 0 {
			return nil, fmt.Errorf("torrent %s has unknown size; cannot reserve its remaining download", torrent.InfoHash)
		}
		snapshot.torrents[torrent.InfoHash] = torrent
		remaining = seedingSizeSum(remaining, max(int64(0), torrent.Size-torrent.SizeCompleted))
	}
	copyStatus.UnfinishedSize = max(copyStatus.UnfinishedSize, remaining)
	for hash, size := range submitted {
		torrent := snapshot.torrents[hash]
		if torrent == nil {
			snapshot.poolSize = seedingSizeSum(snapshot.poolSize, size)
			snapshot.unfinished++
			snapshot.pendingSpace = seedingSizeSum(snapshot.pendingSpace, size)
			continue
		}
		if torrent.Category != plan.Category || !torrent.HasTag(plan.SourceTag) {
			return nil, fmt.Errorf("submitted torrent %s changed pool or source", hash)
		}
		// A newly accepted task can appear before its size has been populated.
		if size > torrent.Size {
			snapshot.poolSize = seedingSizeSum(snapshot.poolSize, size-torrent.Size)
			snapshot.pendingSpace = seedingSizeSum(snapshot.pendingSpace,
				max(int64(0), size-torrent.SizeCompleted)-max(int64(0), torrent.Size-torrent.SizeCompleted))
			if torrent.Size > 0 && torrent.IsComplete() && torrent.SizeCompleted < size {
				snapshot.unfinished++
			}
		}
	}
	return snapshot, nil
}

// ExecuteSeeding refreshes physical space and all unfinished commitments before
// each write. Only already planned, same-pool, same-source tasks may be removed.
// A successful deletion never supplies projected space: the next snapshot must
// show enough actual free bytes. Ambiguous writes stop the run without replay.
func ExecuteSeeding(ctx context.Context, instance client.Client, source site.Site, plan SeedingPlan) (result SeedingExecution, err error) {
	if plan.Category == "" || plan.SourceTag == "" || plan.Quota <= 0 || plan.MaxUnfinished <= 0 || plan.Option == nil ||
		plan.MinPromotionSeconds < 0 || len(plan.Reclaim) > 0 && plan.CanReclaim == nil {
		return result, fmt.Errorf("invalid seeding execution limits")
	}
	cfg := instance.GetClientConfig()
	if cfg == nil {
		return result, fmt.Errorf("client disk reserve configuration is unavailable")
	}
	reserve := max(int64(0), cfg.BrushMinDiskSpaceValue)
	submitted := map[string]int64{}
	submittedRoots := map[string]bool{}
	reclaimIndex := 0
	for _, candidate := range plan.Candidates {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if candidate == nil {
			return result, fmt.Errorf("nil seeding candidate")
		}
		id := candidate.Id
		if id == "" {
			id = candidate.DownloadUrl
		}
		contents, _, _, err := source.DownloadTorrent(id)
		if err != nil {
			return result, fmt.Errorf("download seeding candidate: %w", err)
		}
		metadata, err := torrentutil.ParseTorrent(contents)
		if err != nil {
			return result, fmt.Errorf("parse seeding candidate: %w", err)
		}
		if metadata.Size <= 0 || metadata.Size > plan.Quota ||
			(plan.MaxSize > 0 && metadata.Size > plan.MaxSize) || (plan.MinSize > 0 && metadata.Size < plan.MinSize) {
			return result, fmt.Errorf("torrent %s actual size %d violates seeding size limits", metadata.InfoHash, metadata.Size)
		}
		for {
			snapshot, err := refreshSeedingSnapshot(instance, plan, submitted)
			if err != nil {
				return result, err
			}
			if snapshot.status.NoAdd {
				return result, fmt.Errorf("client forbids adding torrents")
			}
			if snapshot.torrents[metadata.InfoHash] != nil || submitted[metadata.InfoHash] > 0 {
				break
			}
			for _, root := range metadata.RootFiles() {
				if submittedRoots[root] || instance.TorrentRootPathExists(root) {
					return result, fmt.Errorf("seeding content root already exists; no contents replaced")
				}
			}
			if !seedingPromotionValid(candidate, plan, util.Now()) {
				return result, fmt.Errorf("candidate promotion expired or entered its safety margin")
			}
			if snapshot.unfinished >= plan.MaxUnfinished {
				return result, fmt.Errorf("seeding unfinished task limit reached (%d)", plan.MaxUnfinished)
			}
			quotaFits := snapshot.poolSize <= plan.Quota-metadata.Size
			spaceFits := metadata.Size <= client.DownloadSpaceAvailable(snapshot.status, seedingSizeSum(reserve, snapshot.pendingSpace))
			if quotaFits && spaceFits {
				option := *plan.Option
				option.Category = plan.Category
				option.Name = candidate.Name
				option.Tags = append([]string(nil), plan.Option.Tags...)
				if !slices.Contains(option.Tags, plan.SourceTag) {
					option.Tags = append(option.Tags, plan.SourceTag)
				}
				if metadata.IsPrivate() {
					option.Tags = append(option.Tags, config.PRIVATE_TAG)
				} else {
					option.Tags = append(option.Tags, config.PUBLIC_TAG)
				}
				if plan.RecordOriginalSeeders && candidate.SeedersAtAdd > 0 {
					option.Tags = append(option.Tags, client.GenerateTorrentTagFromMetadata("oseeders", candidate.SeedersAtAdd))
				}
				meta := map[string]int64{}
				if candidate.Id != "" {
					if id := util.ParseInt(candidate.ID()); id != 0 {
						meta["id"] = id
					}
				}
				if err := ctx.Err(); err != nil {
					return result, err
				}
				if !seedingPromotionValid(candidate, plan, util.Now()) {
					return result, fmt.Errorf("candidate promotion ended before submission")
				}
				if err := instance.AddTorrent(contents, &option, meta); err != nil {
					return result, fmt.Errorf("add %s failed; outcome may be unknown, stopping: %w", metadata.InfoHash, err)
				}
				submitted[metadata.InfoHash] = metadata.Size
				for _, root := range metadata.RootFiles() {
					submittedRoots[root] = true
				}
				if err := confirmSeedingAddition(ctx, instance, plan, metadata.InfoHash); err != nil {
					return result, err
				}
				result.AddedHashes = append(result.AddedHashes, metadata.InfoHash)
				break
			}
			if snapshot.status.NoDel {
				return result, fmt.Errorf("insufficient seeding capacity and client forbids deletion")
			}
			if snapshot.status.FreeSpaceOnDisk < 0 {
				return result, fmt.Errorf("physical free space is unknown")
			}
			if reclaimIndex >= len(plan.Reclaim) {
				return result, fmt.Errorf("insufficient verified seeding capacity")
			}
			planned := plan.Reclaim[reclaimIndex]
			reclaimIndex++
			if planned == nil || planned.InfoHash == "" {
				return result, fmt.Errorf("invalid planned deletion")
			}
			current, err := client.ReadTorrentFresh(instance, planned.InfoHash)
			if err != nil {
				return result, fmt.Errorf("verify deletion candidate: %w", err)
			}
			if current == nil {
				continue
			}
			if !seedingReclaimAllowed(current, planned.InfoHash, candidate, plan) {
				return result, fmt.Errorf("deletion candidate %s changed pool, source, or protection", planned.InfoHash)
			}
			// Preserve shared files and unknown paths. Never infer reclaimed bytes.
			checkedPath := current.ContentPath
			deleteFiles := current.ContentPath != ""
			if deleteFiles {
				shared, err := instance.GetTorrentsByContentPath(current.ContentPath)
				if err != nil {
					return result, fmt.Errorf("check shared files: %w", err)
				}
				for _, other := range shared {
					if other == nil || other.InfoHash != current.InfoHash {
						deleteFiles = false
						break
					}
				}
			}
			if err := ctx.Err(); err != nil {
				return result, err
			}
			// Shared-file inspection can be slow. Re-read status and target after
			// it, so a newly set NoDel or changed strategy protection wins.
			final, err := refreshSeedingSnapshot(instance, plan, submitted)
			if err != nil {
				return result, err
			}
			if final.status.NoDel || final.status.NoAdd {
				return result, fmt.Errorf("client forbids seeding mutations before deletion")
			}
			if final.status.FreeSpaceOnDisk < 0 || final.unfinished >= plan.MaxUnfinished {
				return result, fmt.Errorf("seeding capacity changed before deletion")
			}
			latest := final.torrents[planned.InfoHash]
			if latest == nil {
				continue
			}
			if !seedingReclaimAllowed(latest, planned.InfoHash, candidate, plan) || latest.ContentPath != checkedPath {
				return result, fmt.Errorf("deletion candidate changed during shared-file inspection")
			}
			if !seedingPromotionValid(candidate, plan, util.Now()) {
				return result, fmt.Errorf("candidate promotion ended before reclamation")
			}
			for _, other := range final.torrents {
				if other.InfoHash != current.InfoHash && other.ContentPath == current.ContentPath {
					deleteFiles = false
				}
			}
			if final.poolSize <= plan.Quota-metadata.Size &&
				metadata.Size <= client.DownloadSpaceAvailable(final.status, seedingSizeSum(reserve, final.pendingSpace)) {
				continue // external changes already supplied enough capacity
			}
			if err := ctx.Err(); err != nil {
				return result, err
			}
			if err := instance.DeleteTorrents([]string{current.InfoHash}, deleteFiles); err != nil {
				return result, fmt.Errorf("delete %s failed; stopping: %w", current.InfoHash, err)
			}
			after, err := refreshSeedingSnapshot(instance, plan, submitted)
			if err != nil {
				return result, err
			}
			if after.torrents[current.InfoHash] != nil {
				return result, fmt.Errorf("deletion of %s is unconfirmed; stopping", current.InfoHash)
			}
			if current.Meta["id"] > 0 {
				result.DeletedIDs = append(result.DeletedIDs, fmt.Sprint(current.Meta["id"]))
			}
		}
	}
	return result, nil
}

func seedingPromotionValid(candidate *site.Torrent, plan SeedingPlan, now int64) bool {
	return candidate.DiscountEndTime <= 0 || candidate.DiscountEndTime-now > plan.MinPromotionSeconds
}

func seedingReclaimAllowed(current *client.Torrent, hash string, candidate *site.Torrent, plan SeedingPlan) bool {
	return current != nil && current.InfoHash == hash && current.Category == plan.Category &&
		current.HasTag(plan.SourceTag) && !current.IsBrushProtected() && current.State != "paused" &&
		current.Size > 0 && current.SizeTotal >= current.Size && current.SizeCompleted >= 0 && current.SizeCompleted <= current.Size &&
		plan.CanReclaim != nil && plan.CanReclaim(current, candidate, util.Now())
}

func confirmSeedingAddition(ctx context.Context, instance client.Client, plan SeedingPlan, hash string) error {
	for attempt := 0; attempt < 3; attempt++ {
		torrent, err := client.ReadTorrentFresh(instance, hash)
		if err != nil {
			return fmt.Errorf("addition of %s is unconfirmed; stopping: %w", hash, err)
		}
		if torrent != nil {
			if torrent.InfoHash != hash || torrent.Category != plan.Category || !torrent.HasTag(plan.SourceTag) {
				return fmt.Errorf("addition of %s has unexpected pool or source; stopping", hash)
			}
			if torrent.Size < 0 || torrent.SizeCompleted < 0 || torrent.SizeCompleted > torrent.Size || torrent.SizeTotal < torrent.Size {
				return fmt.Errorf("addition of %s has inconsistent sizes; stopping", hash)
			}
			return nil
		}
		if attempt < 2 {
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("addition of %s is unconfirmed; stopping", hash)
}
