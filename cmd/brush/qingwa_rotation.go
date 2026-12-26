package brush

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
)

// A budget shortfall pauses only our unfinished jobs. Complete contents keep
// seeding for cumulative points and the upload needed to restore the budget.
func holdQingwaProgressPending(ctx context.Context, ci client.Client, si site.Site, r *QingwaProgressReport) error {
	c := &qingwaBrushController{ctx: ctx, ci: ci, si: si}
	for _, t := range r.torrents {
		if !c.managed(t) || t.IsComplete() || qingwaTaskStopped(t) || r.ledger.Records[t.InfoHash] == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		fresh, err := client.ReadTorrentFresh(ci, t.InfoHash)
		if err != nil {
			return err
		}
		if !c.managed(fresh) || fresh.IsComplete() || qingwaTaskStopped(fresh) {
			continue
		}
		if err = ci.AddTagsToTorrents([]string{t.InfoHash}, []string{client.QingwaRatioHoldTag}); err != nil {
			return err
		}
		fresh, err = client.ReadTorrentFresh(ci, t.InfoHash)
		if err != nil {
			return err
		}
		if !c.managed(fresh) || fresh.IsComplete() {
			continue
		}
		if err = ci.PauseTorrents([]string{t.InfoHash}); err != nil {
			return err
		}
		if err = c.confirmState(t.InfoHash, true); err != nil {
			return err
		}
	}
	return nil
}

// Only this controller's completed, reviewed resources can rotate. One
// replacement cannot remove more mature point-bearing bytes than it adds.
// Keep at least 24h after first confirmed completion; no new H&R is accepted.
// A logical removal never credits physical space until it is read back.
func rotateQingwaProgress(ctx context.Context, ci client.Client, si site.Site, source site.QingwaProgressSource, path string, state *qingwaProgressLedger, r *QingwaProgressReport, newSize int64) (bool, error) {
	if r.Plan.Mode != "counted-download" || r.status.NoDel || r.NoAdd {
		return false, nil
	}
	needed := max(newSize-r.Available, max(int64(0), r.PoolBytes+newSize-r.QuotaBytes))
	if needed <= 0 {
		return false, nil
	}
	c := &qingwaBrushController{ctx: ctx, ci: ci, si: si}
	var choices []*client.Torrent
	for _, t := range r.torrents {
		record := state.Records[t.InfoHash]
		if record == nil || record.Stage != "accepted" || record.CompletedAt <= 0 || r.ObservedAt-record.CompletedAt < 24*3600 || !c.managed(t) || !t.IsComplete() || t.State != "seeding" && !(qingwaTaskStopped(t) && t.HasTag(client.QingwaRatioHoldTag)) ||
			!t.HasTag(client.QingwaProgressTag) || t.Size < needed || t.Size > newSize || t.UploadSpeed > 0 {
			continue
		}
		choices = append(choices, t)
	}
	sort.Slice(choices, func(i, j int) bool { return choices[i].Size < choices[j].Size })
	for _, t := range choices[:min(3, len(choices))] {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		record := state.Records[t.InfoHash]
		freshPolicy, err := source.RefreshQingwaProgressCandidate(record.Candidate)
		if err != nil {
			continue
		}
		if freshPolicy.AccountFingerprint != state.Account || freshPolicy.Torrent.HasHnR || freshPolicy.Torrent.PolicyUnknown || freshPolicy.Torrent.Paid {
			continue
		}
		latest, err := readQingwaProgress(ctx, ci, si, source, state)
		if err != nil {
			return false, err
		}
		if latest.status.NoDel || latest.NoAdd || latest.Plan.Mode != "counted-download" || latest.Plan.DownloadBudget < newSize {
			return false, nil
		}
		fresh, err := client.ReadTorrentFresh(ci, t.InfoHash)
		if err != nil {
			return false, err
		}
		if !c.managed(fresh) || !fresh.IsComplete() || fresh.State != "seeding" && !(qingwaTaskStopped(fresh) && fresh.HasTag(client.QingwaRatioHoldTag)) || fresh.UploadSpeed > 0 || fresh.Size != record.Size {
			return false, nil
		}
		beforeFree := latest.status.FreeSpaceOnDisk
		if err = client.DeleteTorrentsAuto(ci, []string{fresh.InfoHash}); err != nil {
			return false, fmt.Errorf("Qingwa owned rotation failed; stop before adding")
		}
		ci.PurgeCache()
		status, err := ci.GetStatus()
		if err != nil || status == nil {
			return false, fmt.Errorf("cannot verify physical disk after Qingwa rotation")
		}
		all, err := ci.GetTorrents("", "", true)
		if err != nil {
			return false, err
		}
		if slices.ContainsFunc(all, func(t *client.Torrent) bool { return t != nil && t.InfoHash == fresh.InfoHash }) {
			return false, fmt.Errorf("Qingwa rotation target is still visible; no further deletion or addition")
		}
		record.Stage = "rotated"
		if err = writeQingwaJSON(path, state); err != nil {
			return false, err
		}
		if status.FreeSpaceOnDisk <= beforeFree && newSize > latest.Available {
			return false, nil
		}
		return true, nil
	}
	return false, nil
}
