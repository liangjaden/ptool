package assessment

import (
	"context"
	"fmt"
	"io"
	"slices"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/stats"
)

// Unlike DownloadSpaceAvailable, this preserves a reserve shortfall when no
// new task is requested. Subtraction avoids overflowing reserve+commitments.
func needsBrushSpace(status *client.Status, reserve, required int64) bool {
	if status == nil || status.FreeSpaceOnDisk < 0 {
		return false // unknown space never authorizes a deletion
	}
	space := status.FreeSpaceOnDisk - max(int64(0), status.UnfinishedSize)
	reserve = max(int64(0), reserve)
	return space < reserve || space-reserve < max(int64(0), required)
}

// Called only while the assessment command owns the shared client lock. Reuse
// brush's quality rules directly; starting a brush process here would contend
// for that same lock. Never execute its pause, resume, add or modify actions.
func reclaimBrushSpace(ctx context.Context, ci client.Client, si site.Site, s Snapshot, required int64, w io.Writer) error {
	minDisk := ci.GetClientConfig().BrushMinDiskSpaceValue
	// Bound work to the initial snapshot, even if external clients add tasks.
	limit := len(s.Torrents)
	for removed := 0; removed < limit; removed++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := refreshClientSnapshot(ci, &s); err != nil {
			return err
		}
		if s.Client.NoDel || !needsBrushSpace(s.Client, minDisk, required) {
			return nil
		}
		ordinary := make([]*client.Torrent, 0, len(s.Torrents))
		for _, t := range s.Torrents {
			if t != nil && t.Category == config.BRUSH_CAT && !strategy.IsBrushProtected(t) &&
				!strategy.PromotionHold(t, s.Now) && !poolOwnsTorrent(t, si.GetName(), s.MatchesTracker) {
				ordinary = append(ordinary, t)
			}
		}
		// Re-evaluate quality, not just protection: a formerly slow torrent may
		// have recovered while metadata or site requests were in flight.
		plan := strategy.PlanSpaceReclaim(s.Client, ordinary,
			strategy.GetBrushSiteOptions(si, s.Now), strategy.GetBrushClientOptions(ci), required)
		if len(plan.DeleteTorrents) == 0 {
			fmt.Fprintln(w, "Hold space reclamation: no eligible low-quality ordinary brush tasks")
			return nil
		}
		op := plan.DeleteTorrents[0]
		index := slices.IndexFunc(ordinary, func(t *client.Torrent) bool { return t.InfoHash == op.InfoHash })
		if index < 0 {
			return fmt.Errorf("ordinary brush reclamation target unavailable")
		}
		t := ordinary[index]
		before := s.Client.FreeSpaceOnDisk - max(int64(0), s.Client.UnfinishedSize)
		if err := ctx.Err(); err != nil {
			return err
		}
		// Preserve cross-seeded files. Their logical size is never credited as
		// freed space; only the following client refresh can establish progress.
		if err := client.DeleteTorrentsAuto(ci, []string{t.InfoHash}); err != nil {
			return fmt.Errorf("ordinary brush space reclamation failed; no new assessment torrent added")
		}
		if config.Get().BrushEnableStats {
			if db, err := stats.NewDb(config.ConfigDir + "/" + config.STATS_FILENAME); err == nil {
				db.AddTorrentStats(s.Now, 1, []*stats.TorrentStat{{
					Client: ci.GetName(), Site: t.GetSiteFromTag(), InfoHash: t.InfoHash,
					Category: t.Category, Name: t.Name, Atime: t.Atime, Size: t.Size,
					Uploaded: t.Uploaded, Downloaded: t.Downloaded, Msg: "assessment space reclamation: " + op.Msg,
				}})
			}
		}
		fmt.Fprintln(w, "Requested removal of one eligible ordinary brush task; verifying actual space")
		if err := refreshClientSnapshot(ci, &s); err != nil {
			return err
		}
		if s.Client.FreeSpaceOnDisk < 0 ||
			slices.ContainsFunc(s.Torrents, func(current *client.Torrent) bool { return current != nil && current.InfoHash == t.InfoHash }) ||
			s.Client.FreeSpaceOnDisk-max(int64(0), s.Client.UnfinishedSize) <= before {
			fmt.Fprintln(w, "Hold space reclamation: actual release not yet verified; no further removals this cycle")
			return nil
		}
		if !needsBrushSpace(s.Client, minDisk, required) {
			fmt.Fprintln(w, "Disk requirement satisfied after ordinary brush reclamation")
			return nil
		}
	}
	return nil
}
