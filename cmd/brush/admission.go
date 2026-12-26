package brush

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

// verifyBrushAddition runs after metadata and any site verification, immediately
// before AddTorrent. Listing sizes and planned deletions never fund this check.
func verifyBrushAddition(ci client.Client, pending map[string]int64, pendingSites map[string]string, roots map[string]bool,
	info *torrentutil.TorrentMeta, meta map[string]int64, so *strategy.BrushSiteOptionStruct,
	co *strategy.BrushClientOptionStruct, siteMax int64, forceNoAdd bool) (*client.Status, error) {
	status, torrents, available, err := refreshBrushAdditionSpace(ci, pending, co.MinDiskSpace)
	if err != nil {
		return nil, fmt.Errorf("cannot refresh final brush admission: %w", err)
	}
	if !forceNoAdd && status.NoAdd {
		return status, fmt.Errorf("client entered NoAdd before submission")
	}
	if info == nil || info.Size <= 0 || info.Size < so.TorrentMinSizeLimit || info.Size > so.TorrentMaxSizeLimit {
		return status, fmt.Errorf("actual torrent size is outside the site's individual size limits")
	}
	if pending[info.InfoHash] > 0 || slices.ContainsFunc(torrents, func(t *client.Torrent) bool {
		return t != nil && t.InfoHash == info.InfoHash
	}) {
		return status, fmt.Errorf("torrent already exists or was submitted in this batch")
	}
	if brushContentRootExists(ci, roots, info) {
		return status, fmt.Errorf("torrent root path already exists")
	}
	if !strategy.PromotionAllowsDownload(meta["dcet"], util.Now(), info.Size, status.DownloadSpeedLimit) {
		return status, fmt.Errorf("known promotion cannot cover download time and the stop margin")
	}
	var count, siteCount, downloading, siteSize, unfinished int64
	seen := map[string]bool{}
	for _, t := range torrents {
		if t == nil {
			continue
		}
		seen[t.InfoHash] = true
		ownsSite := t.GetSiteFromTag() == so.SiteName || pendingSites[t.InfoHash] == so.SiteName
		if t.Size <= 0 || t.SizeTotal < t.Size || t.SizeCompleted < 0 || t.SizeCompleted > t.Size {
			return status, fmt.Errorf("client torrent sizes are unavailable or inconsistent")
		}
		if t.Size > t.SizeCompleted && !addBrushSize(&unfinished, t.Size-t.SizeCompleted) {
			return status, fmt.Errorf("unfinished client size exceeds supported limits")
		}
		// Site quota uses selected contents (Size), including every tagged
		// category. SizeTotal validates metadata but does not charge deselected
		// files to this reservation; actual free disk separately covers bytes
		// left on disk. This preserves the existing partial-selection policy.
		if ownsSite && !addBrushSize(&siteSize, t.Size) {
			return status, fmt.Errorf("site contents size exceeds supported limits")
		}
		if t.Category == config.BRUSH_CAT || pendingSites[t.InfoHash] != "" {
			count++
			if ownsSite {
				siteCount++
			}
			if !t.IsComplete() {
				downloading++ // paused/protected jobs still reserve a download slot
			}
		}
	}
	for hash, size := range pending {
		if seen[hash] {
			continue
		}
		count++
		downloading++
		if pendingSites[hash] == so.SiteName {
			siteCount++
			if !addBrushSize(&siteSize, size) {
				return status, fmt.Errorf("pending site contents exceed supported limits")
			}
		}
	}
	if count >= co.MaxTorrents || siteCount >= siteMax || downloading >= co.MaxDownloadingTorrents {
		return status, fmt.Errorf("final brush torrent-count or download-concurrency limit reached")
	}
	if so.SiteQuotaLimit > 0 && (siteSize > so.SiteQuotaLimit || info.Size > so.SiteQuotaLimit-siteSize) {
		return status, fmt.Errorf("actual torrent size exceeds the remaining site quota")
	}
	// The all-task snapshot may have advanced since GetStatus. Reserve the
	// larger unfinished commitment without crediting any anticipated deletion.
	if unfinished > status.UnfinishedSize {
		available = max(int64(0), available-(unfinished-max(int64(0), status.UnfinishedSize)))
	}
	if info.Size > available {
		return status, fmt.Errorf("actual torrent size exceeds confirmed available client space")
	}
	return status, nil
}

// A single-file torrent has an empty RootDir; RootFiles includes its filename
// and also handles multi-file torrents without a containing root directory.
func brushContentRootExists(ci client.Client, roots map[string]bool, info *torrentutil.TorrentMeta) bool {
	for _, root := range info.RootFiles() {
		if roots[root] || ci.TorrentRootPathExists(root) {
			return true
		}
	}
	return false
}

func addBrushSize(total *int64, size int64) bool {
	if size < 0 || size > math.MaxInt64-*total {
		return false
	}
	*total += size
	return true
}

func pauseBrushPromotions(ci client.Client, planned []strategy.AlgorithmOperationTorrent) error {
	for _, op := range planned {
		t, err := client.ReadTorrentFresh(ci, op.InfoHash)
		if err != nil {
			return fmt.Errorf("cannot refresh promotion pause target: %w", err)
		}
		if t != nil && t.InfoHash == op.InfoHash && t.Category == config.BRUSH_CAT && strategy.CanPauseForPromotion(t, util.Now()) {
			if err := ci.PauseTorrents([]string{op.InfoHash}); err != nil {
				return err
			}
			if err := confirmBrushPromotionPause(ci, op.InfoHash, 200*time.Millisecond); err != nil {
				return err
			}
		}
	}
	return nil
}

// Pause acknowledgement is not proof of state. Read back only; a task that
// completes during this boundary must continue seeding without another pause.
func confirmBrushPromotionPause(ci client.Client, hash string, interval time.Duration) error {
	for attempt := 0; attempt < 3; attempt++ {
		t, err := client.ReadTorrentFresh(ci, hash)
		if err == nil && t != nil && t.InfoHash == hash &&
			(t.State == "paused" || t.Size > 0 && t.IsComplete()) {
			return nil
		}
		if attempt < 2 && interval > 0 {
			time.Sleep(interval)
		}
	}
	return fmt.Errorf("promotion pause remains unconfirmed; stop applying the brush plan")
}
