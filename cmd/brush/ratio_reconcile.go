package brush

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	log "github.com/sirupsen/logrus"
)

var ratioObservationTimeout = 12 * time.Second
var ratioObservationInterval = 250 * time.Millisecond

const ratioStartRetrySeconds int64 = 300

func ratioTaskVerified(task *client.Torrent, name, hash string, size int64) bool {
	return task != nil && task.InfoHash == hash && task.Size == size && task.SizeTotal == size &&
		task.Category == config.BRUSH_CAT && task.HasTag("site:"+name) && task.HasTag(client.RatioBrushTag) &&
		task.HasTag(client.BrushHRPendingTag) && task.HasTag(config.HR_TAG) && task.HasTag(config.TORRENT_NODEL_TAG) && task.SeedingLimits.Disabled()
}
func ratioTaskPaused(task *client.Torrent) bool {
	return task.State == "paused" || task.State == "completed"
}
func ratioTaskActive(task *client.Torrent) bool {
	switch task.LowLevelState {
	case "checkingResumeData", "checkingDL", "checkingUP", "allocating", "metaDL":
		return false
	}
	return task.State == "downloading" || task.State == "seeding"
}

// Unknown submissions still reserve disk, quota and concurrency even when a
// successful asynchronous Add has not appeared in the all-task snapshot yet.
func ratioUnseenReservations(state *ratioLedger, tasks []*client.Torrent, clientName, siteName string) (map[string]int64, map[string]string) {
	seen := map[string]bool{}
	for _, task := range tasks {
		if task != nil {
			seen[task.InfoHash] = true
		}
	}
	pending, sites := map[string]int64{}, map[string]string{}
	for hash, record := range state.Reservations {
		if record.Client == clientName && !seen[hash] && (record.Stage != "accepted" || record.StartPending) {
			pending[hash], sites[hash] = record.Size, siteName
		}
	}
	return pending, sites
}

func ratioDiskRemaining(status *client.Status, tasks []*client.Torrent, state *ratioLedger, clientName string, reserve int64) (int64, error) {
	if status == nil || status.FreeSpaceOnDisk < 0 || status.UnfinishedSize < 0 || reserve < 0 {
		return 0, fmt.Errorf("client disk snapshot unavailable")
	}
	var remaining int64
	for _, task := range tasks {
		if task == nil || task.Size < 0 || task.SizeCompleted < 0 || task.SizeCompleted > task.Size {
			return 0, fmt.Errorf("client unfinished task size unavailable")
		}
		if !addBrushSize(&remaining, task.Size-task.SizeCompleted) {
			return 0, fmt.Errorf("client unfinished size overflow")
		}
	}
	remaining = max(remaining, status.UnfinishedSize)
	pending, _ := ratioUnseenReservations(state, tasks, clientName, "")
	for _, size := range pending {
		if !addBrushSize(&remaining, size) {
			return 0, fmt.Errorf("pending disk reservation overflow")
		}
	}
	if !addBrushSize(&remaining, reserve) {
		return 0, fmt.Errorf("disk reservation overflow")
	}
	return status.FreeSpaceOnDisk - remaining, nil
}

func reconcileRatioReservations(ctx context.Context, ci client.Client, source site.RatioBrushSource, policy *site.RatioBrushPolicy, state *ratioLedger, path, accountID string, options cycleOptions) error {
	keys := make([]string, 0, len(state.Reservations))
	for hash := range state.Reservations {
		keys = append(keys, hash)
	}
	sort.Strings(keys)
	observed, started, unresolved, attempts := 0, 0, 0, int64(0)
	for _, hash := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		record := state.Reservations[hash]
		if record.Client != ci.GetName() || record.Stage == "accepted" && !record.StartPending {
			continue
		}
		if record.Stage == "review" {
			unresolved++
			continue
		}
		task, err := client.ReadTorrentFresh(ci, hash)
		if err != nil || !ratioTaskVerified(task, source.GetName(), hash, record.Size) {
			unresolved++
			log.Warnf("Ratio brush %s pending id=%s: identity/protection observation incomplete; isolate task and retain its full reservation", source.GetName(), record.ID)
			continue
		}
		if !ratioTaskPaused(task) && !ratioTaskActive(task) {
			unresolved++
			continue
		}
		observed++
		if options.DryRun {
			log.Printf("Ratio brush preview %s recovery: id=%s state=%s start_policy=%s; no changes", source.GetName(), record.ID, task.State, record.StartPolicy)
			continue
		}
		if record.StartPolicy == "" {
			record.StartPolicy, record.StartPending = "hold", false
		}
		if record.StartPolicy == "hold" && !ratioTaskPaused(task) {
			unresolved++
			continue
		}
		record.Stage = "accepted"
		if ratioTaskActive(task) {
			record.StartPending = false
		}
		state.Reservations[hash] = record
		if err := saveRatioLedger(path, state); err != nil {
			return fmt.Errorf("cannot persist task observation")
		}
		if !record.StartPending || options.AddPaused {
			continue
		}
		if attempts >= policy.MaxAdds {
			unresolved++
			continue
		}
		ok, attempted, err := startRatioReservation(ctx, ci, source, policy, state, path, hash, accountID, options)
		if attempted {
			attempts++
		}
		if err != nil {
			return err
		}
		if ok {
			started++
		} else {
			unresolved++
		}
	}
	log.Printf("Ratio brush %s recovery: observed=%d started=%d pending=%d; H&R retention remains independent", source.GetName(), observed, started, unresolved)
	return nil
}

// Starting a known task does not issue another download link or add it again.
// Its full cost remains in the account ledger before and after reconciliation.
func startRatioReservation(ctx context.Context, ci client.Client, source site.RatioBrushSource, policy *site.RatioBrushPolicy, state *ratioLedger, path, hash, accountID string, options cycleOptions) (bool, bool, error) {
	record := state.Reservations[hash]
	if options.DryRun || options.AddPaused || record.StartPolicy != "resume" || !record.StartPending {
		return false, false, nil
	}
	if record.LastStartAttempt > 0 && util.Now()-record.LastStartAttempt < ratioStartRetrySeconds {
		return false, false, nil
	}
	var fresh *site.RatioBrushSnapshot
	var snapErr error
	if lockErr := common.SiteRead(ctx, func() { fresh, snapErr = source.GetRatioBrushSnapshot() }); lockErr != nil {
		return false, false, lockErr
	}
	if snapErr != nil {
		return false, false, fmt.Errorf("startup account snapshot: %w", snapErr)
	}
	if fresh == nil || fresh.AccountID != accountID {
		return false, false, fmt.Errorf("account changed before task startup")
	}
	ci.PurgeCache()
	status, err := ci.GetStatus()
	if err != nil || status == nil {
		return false, false, fmt.Errorf("client status unavailable before task startup")
	}
	if status.NoAdd && !options.Force || status.UploadSpeedLimit > 0 && float64(status.UploadSpeed) >= float64(status.UploadSpeedLimit)*strategy.BANDWIDTH_FULL_PERCENT {
		return false, false, nil
	}
	tasks, err := ci.GetTorrents("", "", true)
	if err != nil {
		return false, false, err
	}
	co := strategy.GetBrushClientOptions(ci)
	disk, err := ratioDiskRemaining(status, tasks, state, ci.GetName(), co.MinDiskSpace)
	if err != nil {
		return false, false, err
	}
	if disk < 0 {
		log.Printf("Ratio brush %s pending id=%s: disk obligations do not fit yet", source.GetName(), record.ID)
		return false, false, nil
	}
	budget, err := ratioDownloadBudget(fresh, policy, state, tasks, source.GetName(), util.Now())
	if err != nil {
		return false, false, err
	}
	if budget < 0 {
		log.Printf("Ratio brush %s pending id=%s: account obligations do not fit yet", source.GetName(), record.ID)
		return false, false, nil
	}
	// A narrow fresh read is the last identity/protection boundary before Start.
	task, err := client.ReadTorrentFresh(ci, hash)
	if err != nil || !ratioTaskVerified(task, source.GetName(), hash, record.Size) {
		return false, false, nil
	}
	if ratioTaskActive(task) {
		record.StartPending = false
		state.Reservations[hash] = record
		if err := saveRatioLedger(path, state); err != nil {
			return false, false, fmt.Errorf("cannot persist already active task")
		}
		return true, false, nil
	}
	if !ratioTaskPaused(task) {
		return false, false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, false, err
	}
	record.LastStartAttempt = util.Now()
	state.Reservations[hash] = record
	if err := saveRatioLedger(path, state); err != nil {
		return false, false, fmt.Errorf("cannot persist task startup intent")
	}
	startErr := ci.ResumeTorrents([]string{hash})
	observeErr := confirmRatioAdmission(ctx, ci, source.GetName(), hash, record.Size, false)
	if observeErr != nil {
		if ctx.Err() != nil {
			return false, true, ctx.Err()
		}
		log.Warnf("Ratio brush %s pending id=%s: startup observation remains unsettled; keep reservation and recheck next cycle (request_acknowledged=%t)", source.GetName(), record.ID, startErr == nil)
		return false, true, nil
	}
	record.StartPending = false
	state.Reservations[hash] = record
	if err := saveRatioLedger(path, state); err != nil {
		return false, true, fmt.Errorf("cannot persist active task observation")
	}
	log.Printf("Ratio brush %s recovered startup id=%s; H&R pending/nodel retained", source.GetName(), record.ID)
	return true, true, nil
}
