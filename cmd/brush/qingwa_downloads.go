package brush

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

const qingwaSlowBytesPerSecond = 16 << 10

// A deferred task is retried with an exponential cooldown. Repeated retries
// without any new content indicate a dead or unusable source, so retain its
// accounted download reservation but remove its partial files after six failed
// deferrals. The reservation remains in the ledger because the site has
// already counted the admitted download exposure.
const qingwaDeferredRetireAfter = 6

// Deferred jobs still consume their full account reservation, pool quota,
// unfinished disk commitments and global task limits. Only a confirmed stop
// made by this controller releases a Qingwa active download slot.
func qingwaDeferredStopped(t *client.Torrent, rec *qingwaProgressRecord, si site.Site) bool {
	c := &qingwaBrushController{si: si}
	return rec != nil && rec.Stage == "deferred" && t != nil && !t.IsComplete() &&
		c.managed(t) && t.HasTag(client.QingwaDeferredTag) && qingwaTaskStopped(t)
}

func qingwaSlowDownload(t *client.Torrent, rec *qingwaProgressRecord, now int64) string {
	if rec == nil || rec.Stage != "accepted" || rec.AwaitingStart || t == nil || t.IsComplete() ||
		t.State != "downloading" || t.UploadSpeed > 0 || t.DownloadSpeed >= qingwaSlowBytesPerSecond {
		return ""
	}
	start, completed := rec.RunStartedAt, rec.RunCompleted
	if start == 0 {
		start, completed = rec.AdmittedAt, 0
	}
	age, gained := now-start, t.SizeCompleted-completed
	if age <= 0 || gained < 0 {
		return ""
	}
	if rec.Deferrals > 0 && age >= 2*3600 && gained == 0 {
		return "retry received no new content for two hours"
	}
	if rec.Deferrals == 0 && t.SizeCompleted == 0 && t.Downloaded == 0 && age >= 30*60 {
		return "no content received for 30 minutes"
	}
	minimum := int64(2 * 3600)
	if rec.Deferrals == 0 {
		minimum = 30 * 60
	}
	if age < minimum {
		return ""
	}
	rate := float64(gained) / float64(age)
	if rate < qingwaSlowBytesPerSecond && (rate == 0 || float64(t.Size-t.SizeCompleted)/rate > 2*3600) {
		return "sustained slow transfer with more than two hours remaining"
	}
	return ""
}

func qingwaRetryDelay(attempts int) int64 {
	return min(int64(24*3600), int64(3600)<<min(max(attempts-1, 0), 5))
}

func qingwaDeferredRetirementReason(t *client.Torrent, rec *qingwaProgressRecord) string {
	if t == nil || rec == nil || rec.Stage != "deferred" || rec.Deferrals < qingwaDeferredRetireAfter ||
		t.IsComplete() || !qingwaTaskStopped(t) || t.SizeCompleted > rec.RunCompleted {
		return ""
	}
	return fmt.Sprintf("no content after %d deferred retries", rec.Deferrals)
}

func qingwaLifecycleAllowed(r *QingwaProgressReport) bool {
	return r != nil && !r.NoAdd && r.Plan.DownloadBudget >= 0 && r.Plan.Mode != "hold" && r.Plan.Mode != "wait-rank"
}

func qingwaLifecycleTask(t *client.Torrent, rec *qingwaProgressRecord, si site.Site) bool {
	c := &qingwaBrushController{si: si}
	return t != nil && rec != nil && c.managed(t) && t.Category == client.QingwaProgressCategory &&
		t.HasTag(client.QingwaProgressTag) && t.Size == rec.Size && t.SizeTotal == rec.Size && t.SeedingLimits.Disabled()
}

func qingwaDeferralPolicy(source site.QingwaProgressSource, rec *qingwaProgressRecord, account string) error {
	p, err := source.RefreshQingwaProgressCandidate(rec.Candidate)
	if err != nil || p == nil || p.Torrent == nil || p.AccountFingerprint != account || p.Torrent.ID() != rec.ID ||
		p.ObservedAt <= 0 || util.Now()-p.ObservedAt > 60 || p.ObservedAt > util.Now()+5 ||
		p.Torrent.HasHnR || p.Torrent.PolicyUnknown || p.Torrent.Paid {
		return fmt.Errorf("Qingwa slow task policy is unavailable or protected; keep its slot and reservation")
	}
	return nil
}

// Persist the pause intent before touching the client, and confirm the stop
// before declaring the slot free. An interrupted operation is reconciled by
// the same scheduled command; no separate cleanup worker or data deletion.
func deferQingwaDownload(ctx context.Context, ci client.Client, si site.Site, source site.QingwaProgressSource,
	path string, state *qingwaProgressLedger, planned *client.Torrent, rec *qingwaProgressRecord, reason string) (bool, error) {
	if err := qingwaDeferralPolicy(source, rec, state.Account); err != nil {
		return false, err
	}
	r, err := readQingwaProgress(ctx, ci, si, source, state)
	if err != nil || !qingwaLifecycleAllowed(r) {
		return false, err
	}
	fresh, err := client.ReadTorrentFresh(ci, planned.InfoHash)
	if err != nil || !qingwaLifecycleTask(fresh, rec, si) || fresh.IsComplete() || fresh.UploadSpeed > 0 {
		return false, err
	}
	if rec.Stage != "deferring" && qingwaSlowDownload(fresh, rec, util.Now()) == "" {
		return false, nil
	}
	if rec.Stage != "deferring" {
		rec.Stage, rec.DeferReason = "deferring", reason
		rec.DeferredAt, rec.Deferrals = util.Now(), rec.Deferrals+1
		rec.RetryAt = rec.DeferredAt + qingwaRetryDelay(rec.Deferrals)
		if err = writeQingwaJSON(path, state); err != nil {
			return false, err
		}
	}
	if !fresh.HasTag(client.QingwaDeferredTag) {
		if err = ctx.Err(); err != nil {
			return false, err
		}
		if err = ci.AddTagsToTorrents([]string{fresh.InfoHash}, []string{client.QingwaDeferredTag}); err != nil {
			return false, err
		}
	}
	fresh, err = client.ReadTorrentFresh(ci, planned.InfoHash)
	if err != nil || !qingwaLifecycleTask(fresh, rec, si) || fresh.IsComplete() || fresh.UploadSpeed > 0 {
		return false, err
	}
	if !qingwaTaskStopped(fresh) {
		if err = ctx.Err(); err != nil {
			return false, err
		}
		if err = ci.PauseTorrents([]string{fresh.InfoHash}); err != nil {
			return false, err
		}
	}
	if err = confirmQingwaProgressTask(ctx, ci, si.GetName(), fresh.InfoHash, rec.Size, true); err != nil {
		return false, err
	}
	confirmed, err := client.ReadTorrentFresh(ci, fresh.InfoHash)
	if err != nil || !qingwaLifecycleTask(confirmed, rec, si) || !qingwaTaskStopped(confirmed) || !confirmed.HasTag(client.QingwaDeferredTag) {
		return false, fmt.Errorf("Qingwa deferred stop/protection is unconfirmed; slot stays occupied")
	}
	if confirmed.IsComplete() {
		rec.Stage, rec.AwaitingStart = "accepted", true
	} else {
		rec.Stage = "deferred"
	}
	if err = writeQingwaJSON(path, state); err != nil {
		return false, err
	}
	return true, nil
}

func maintainQingwaDownloads(ctx context.Context, ci client.Client, si site.Site, source site.QingwaProgressSource,
	path string, state *qingwaProgressLedger, r *QingwaProgressReport) ([]string, error) {
	actions := []string{}
	changed := false
	if !qingwaLifecycleAllowed(r) {
		return actions, nil
	}
	// A completed job or a user's explicit restart ends its deferral. Never
	// undo user categories, protection or a manually stopped unmarked task.
	for _, t := range r.torrents {
		rec := state.Records[t.InfoHash]
		if rec == nil || (rec.Stage != "deferred" && rec.Stage != "deferring") || !qingwaLifecycleTask(t, rec, si) {
			continue
		}
		if t.IsComplete() || rec.Stage == "deferred" && !qingwaTaskStopped(t) {
			changed = true
			rec.Stage, rec.AwaitingStart = "accepted", t.IsComplete() && qingwaTaskStopped(t) && t.HasTag(client.QingwaDeferredTag)
			rec.RunStartedAt, rec.RunCompleted = util.Now(), t.SizeCompleted
			if err := writeQingwaJSON(path, state); err != nil {
				return actions, err
			}
			if t.HasTag(client.QingwaDeferredTag) && !rec.AwaitingStart {
				if err := ci.RemoveTagsFromTorrents([]string{t.InfoHash}, []string{client.QingwaDeferredTag}); err != nil {
					return actions, err
				}
			}
		}
	}
	choices := append([]*client.Torrent{}, r.torrents...)
	sort.SliceStable(choices, func(i, j int) bool { return choices[i].SizeCompleted < choices[j].SizeCompleted })
	for _, t := range choices {
		rec := state.Records[t.InfoHash]
		if !qingwaLifecycleTask(t, rec, si) || t.IsComplete() {
			continue
		}
		reason := qingwaSlowDownload(t, rec, util.Now())
		if rec.Stage == "deferring" {
			reason = rec.DeferReason
		}
		if reason == "" {
			continue
		}
		paused, err := deferQingwaDownload(ctx, ci, si, source, path, state, t, rec, reason)
		if err != nil {
			return actions, err
		}
		if paused {
			changed = true
			actions = append(actions, fmt.Sprintf("deferred Qingwa %s: %s; retained all data and full download reservation; retry after %d", rec.ID, reason, rec.RetryAt))
			break // At most one new slow-job deferral per complete cycle.
		}
	}
	if changed {
		var err error
		r, err = readQingwaProgressClient(ctx, ci, si, state, r.Account)
		if err != nil {
			return actions, err
		}
	}
	// Retire one repeatedly dead deferred task per cycle. This keeps the
	// account reservation conservative while returning its partial files to the
	// global disk pool. A fresh policy read and a final client read protect HR,
	// paid, changed-account and manually protected tasks from deletion.
	retired := 0
	for _, t := range r.torrents {
		rec := state.Records[t.InfoHash]
		reason := qingwaDeferredRetirementReason(t, rec)
		if reason == "" || !qingwaLifecycleTask(t, rec, si) || !t.HasTag(client.QingwaDeferredTag) {
			continue
		}
		if err := qingwaDeferralPolicy(source, rec, state.Account); err != nil {
			continue
		}
		fresh, err := client.ReadTorrentFresh(ci, t.InfoHash)
		if err != nil || qingwaDeferredRetirementReason(fresh, rec) == "" || !qingwaLifecycleTask(fresh, rec, si) || !fresh.HasTag(client.QingwaDeferredTag) {
			continue
		}
		if err = client.DeleteTorrentsAuto(ci, []string{fresh.InfoHash}); err != nil {
			return actions, fmt.Errorf("Qingwa dead deferred task cleanup failed: %w", err)
		}
		ci.PurgeCache()
		all, err := ci.GetTorrents("", "", true)
		if err != nil {
			return actions, fmt.Errorf("cannot verify Qingwa dead deferred task cleanup: %w", err)
		}
		if slices.ContainsFunc(all, func(row *client.Torrent) bool { return row != nil && row.InfoHash == fresh.InfoHash }) {
			return actions, fmt.Errorf("Qingwa dead deferred task cleanup remained visible")
		}
		rec.Stage, rec.AwaitingStart = "rotated", false
		if err = writeQingwaJSON(path, state); err != nil {
			return actions, err
		}
		actions = append(actions, fmt.Sprintf("retired Qingwa %s: %s; retained account reservation", rec.ID, reason))
		retired++
		if retired >= 1 {
			break
		}
	}
	if !qingwaLifecycleAllowed(r) || r.SlotsUsed >= qingwaProgressDownloadLimit(ci) {
		return actions, nil
	}
	// Retry at most one old job, leaving the other slot for fresh candidates.
	// Retry traffic uses the existing reservation; failed source review cannot
	// block the healthy-candidate lane or silently resume a changed policy.
	for _, t := range r.torrents {
		rec := state.Records[t.InfoHash]
		if !qingwaDeferredStopped(t, rec, si) || rec.RetryAt > util.Now() {
			continue
		}
		policy, policyErr := source.RefreshQingwaProgressCandidate(rec.Candidate)
		if policyErr == nil {
			_, policyErr = site.QingwaCandidatePointsPerHour(r.Account, policy, util.Now())
			if policy != nil && (policy.AccountFingerprint != state.Account || policy.Torrent == nil || policy.Torrent.ID() != rec.ID) {
				policyErr = fmt.Errorf("Qingwa deferred retry account changed")
			}
		}
		if policyErr != nil {
			rec.RetryAt = util.Now() + qingwaRetryDelay(rec.Deferrals)
			if err := writeQingwaJSON(path, state); err != nil {
				return actions, err
			}
			actions = append(actions, "deferred retry policy/source unavailable; keep paused and continue candidate selection")
			continue
		}
		fresh, err := client.ReadTorrentFresh(ci, t.InfoHash)
		if err != nil {
			return actions, err
		}
		if !qingwaDeferredStopped(fresh, rec, si) || !qingwaLifecycleTask(fresh, rec, si) {
			continue
		}
		rec.Stage, rec.AwaitingStart = "accepted", true
		if err = writeQingwaJSON(path, state); err != nil {
			return actions, err
		}
		actions = append(actions, fmt.Sprintf("scheduled one cooled-down Qingwa retry %s; leave a slot for fresh candidates", rec.ID))
		break
	}
	return actions, nil
}
