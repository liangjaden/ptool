package brush

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
	log "github.com/sirupsen/logrus"
)

type ratioReservation struct {
	ID               string `json:"id"`
	Client           string `json:"client"`
	Size             int64  `json:"size"`
	Stage            string `json:"stage"`                  // prepared/review/accepted describe this task only
	StartPolicy      string `json:"start_policy,omitempty"` // resume/hold; legacy empty intent stays held
	StartPending     bool   `json:"start_pending,omitempty"`
	LastStartAttempt int64  `json:"last_start_attempt,omitempty"`
}

type ratioLedger struct {
	Version      int                         `json:"version"`
	Account      string                      `json:"account"`
	Reservations map[string]ratioReservation `json:"reservations"`
}

func loadRatioLedger(path, account string) (*ratioLedger, error) {
	state := &ratioLedger{Version: 1, Account: account, Reservations: map[string]ratioReservation{}}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return state, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("account-ratio ledger is not a regular file")
	}
	body, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(body, state) != nil || state.Version != 1 || state.Account != account || state.Reservations == nil {
		return nil, fmt.Errorf("account-ratio ledger is invalid or belongs to another account")
	}
	for hash, r := range state.Reservations {
		if !regexp.MustCompile(`^[a-f0-9]{40,64}$`).MatchString(hash) || r.ID == "" || r.Client == "" || r.Size <= 0 || (r.Stage != "accepted" && r.Stage != "prepared" && r.Stage != "review") {
			return nil, fmt.Errorf("invalid account download reservation")
		}
		if (r.StartPolicy != "" && r.StartPolicy != "resume" && r.StartPolicy != "hold") || r.LastStartAttempt < 0 || (r.StartPending && r.StartPolicy != "resume") {
			return nil, fmt.Errorf("invalid task startup intent")
		}
	}
	return state, nil
}

func saveRatioLedger(path string, state *ratioLedger) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	body, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	stream, err := os.CreateTemp(filepath.Dir(path), "ratio-pending-*")
	if err != nil {
		return err
	}
	name := stream.Name()
	defer os.Remove(name)
	if err = stream.Chmod(0o600); err == nil {
		_, err = stream.Write(body)
	}
	if err == nil {
		err = stream.Sync()
	}
	closeErr := stream.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// Reservations are deliberately not expired on completion, disappearance, zero
// unread HR mail or local seed time. With no per-torrent credited counters in
// the API, reported download + the full admitted exposure is a conservative
// bound; it can count posted traffic twice. Manual settlement is separate.
func ratioDownloadBudget(snapshot *site.RatioBrushSnapshot, policy *site.RatioBrushPolicy, state *ratioLedger,
	torrents []*client.Torrent, siteName string, now int64) (int64, error) {
	if err := policy.Validate(); err != nil {
		return 0, err
	}
	if state == nil || state.Reservations == nil {
		return 0, fmt.Errorf("account reservation state is unavailable")
	}
	if snapshot == nil || snapshot.AccountID == "" || snapshot.UploadedLowerBound < 0 || snapshot.DownloadedUpperBound < 0 ||
		snapshot.HRUnread < 0 || snapshot.ObservedAt <= 0 || now-snapshot.ObservedAt > 60 || snapshot.ObservedAt > now+5 {
		return 0, fmt.Errorf("account snapshot is invalid or stale")
	}
	if snapshot.HRUnread > 0 {
		return 0, fmt.Errorf("unread H&R notification requires website review; no new downloads")
	}
	reserved := policy.DownloadReserve
	if !addBrushSize(&reserved, snapshot.DownloadedUpperBound) {
		return 0, fmt.Errorf("account download budget overflow")
	}
	for _, r := range state.Reservations {
		if !addBrushSize(&reserved, r.Size) {
			return 0, fmt.Errorf("reservation overflow")
		}
	}
	for _, task := range torrents {
		if task == nil {
			return 0, fmt.Errorf("client task unavailable")
		}
		_, recorded := state.Reservations[task.InfoHash]
		if task.HasTag(client.RatioBrushTag) && !recorded {
			return 0, fmt.Errorf("API brush task is missing its persistent reservation")
		}
		owns := task.GetSiteFromTag() == siteName || task.TrackerBaseDomain == "piggo.me"
		if recorded || !owns || task.IsComplete() {
			continue
		}
		if task.SizeTotal <= 0 || task.Size < 0 || task.SizeCompleted < 0 || task.SizeCompleted > task.Size {
			return 0, fmt.Errorf("unfinished site task has unknown size")
		}
		if !addBrushSize(&reserved, task.SizeTotal) {
			return 0, fmt.Errorf("unfinished site exposure overflow")
		}
	}
	ratio := new(big.Rat).SetFloat64(policy.MinRatio)
	capacity := new(big.Rat).Quo(new(big.Rat).SetInt64(snapshot.UploadedLowerBound), ratio)
	integer := new(big.Int).Quo(capacity.Num(), capacity.Denom())
	if !integer.IsInt64() {
		return 0, fmt.Errorf("account ratio capacity overflow")
	}
	return integer.Int64() - reserved, nil
}

func runRatioBrush(ctx context.Context, ci client.Client, source site.RatioBrushSource, options cycleOptions) (int, error) {
	if source.GetSiteConfig().UsesAssessment() {
		return 0, fmt.Errorf("API ratio brushing cannot execute or bypass a new-user assessment")
	}
	policy, err := source.GetRatioBrushPolicy()
	if err != nil {
		return 0, err
	}
	if err = policy.Validate(); err != nil {
		return 0, err
	}
	if contextual, ok := source.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(ctx)
	}
	var initial *site.RatioBrushSnapshot
	if lockErr := common.SiteRead(ctx, func() { initial, err = source.GetRatioBrushSnapshot() }); lockErr != nil {
		return 0, lockErr
	}
	if err != nil {
		return 0, fmt.Errorf("account snapshot: %w", err)
	}
	if initial == nil || initial.AccountID == "" {
		return 0, fmt.Errorf("account identity is unavailable")
	}
	account := source.GetSiteConfig().Type + ":" + initial.AccountID
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(account)))
	lock, err := config.LockConfigDirFile("ratio-account-" + digest + ".lock")
	if err != nil {
		return 0, err
	}
	defer lock.Unlock()
	path := filepath.Join(config.ConfigDir, "ratio-brush", digest+".json")
	state, err := loadRatioLedger(path, account)
	if err != nil {
		return 0, err
	}
	ci.PurgeCache()
	status, err := ci.GetStatus()
	if err != nil || status == nil {
		return 0, fmt.Errorf("client status unavailable")
	}
	if status.NoAdd && !options.Force {
		log.Printf("Ratio brush %s: NoAdd; retaining all existing tasks", source.GetName())
		return 0, nil
	}
	if err = reconcileRatioReservations(ctx, ci, source, policy, state, path, initial.AccountID, options); err != nil {
		return 0, err
	}
	if options.ReconcileOnly {
		return 0, nil
	}
	if util.Now()-initial.ObservedAt > 30 {
		var current *site.RatioBrushSnapshot
		var refreshErr error
		if lockErr := common.SiteRead(ctx, func() { current, refreshErr = source.GetRatioBrushSnapshot() }); lockErr != nil {
			return 0, lockErr
		}
		if refreshErr != nil {
			return 0, fmt.Errorf("account snapshot after recovery: %w", refreshErr)
		}
		if current == nil || current.AccountID != initial.AccountID {
			return 0, fmt.Errorf("account changed during recovery")
		}
		initial = current
	}
	ci.PurgeCache()
	status, err = ci.GetStatus()
	if err != nil || status == nil {
		return 0, fmt.Errorf("client status unavailable after task reconciliation")
	}
	if status.UploadSpeedLimit > 0 && float64(status.UploadSpeed) >= float64(status.UploadSpeedLimit)*strategy.BANDWIDTH_FULL_PERCENT {
		log.Printf("Ratio brush %s: upload bandwidth full, speed=%s/s limit=%s/s; no new tasks", source.GetName(), util.BytesSize(float64(status.UploadSpeed)), util.BytesSize(float64(status.UploadSpeedLimit)))
		return 0, nil
	}
	co := strategy.GetBrushClientOptions(ci)
	all, err := ci.GetTorrents("", "", true)
	if err != nil {
		return 0, err
	}
	diskRemaining, err := ratioDiskRemaining(status, all, state, ci.GetName(), co.MinDiskSpace)
	if err != nil {
		return 0, err
	}
	diskAvailable := max(int64(0), diskRemaining)
	budget, err := ratioDownloadBudget(initial, policy, state, all, source.GetName(), util.Now())
	if err != nil {
		return 0, err
	}
	log.Printf("Ratio brush %s: floor=%.2f, conservative available=%s; H&R records unavailable, retain pending review",
		source.GetName(), policy.MinRatio, util.BytesSize(float64(max(int64(0), budget))))
	log.Printf("Ratio brush %s disk: free=%s unfinished=%s reserve=%s available=%s", source.GetName(), util.BytesSize(float64(status.FreeSpaceOnDisk)), util.BytesSize(float64(status.UnfinishedSize)), util.BytesSize(float64(co.MinDiskSpace)), util.BytesSize(float64(diskAvailable)))
	if budget <= 0 {
		log.Printf("Ratio brush %s: no account download budget", source.GetName())
		return 0, nil
	}
	if diskAvailable <= 0 {
		log.Printf("Ratio brush %s: no disk budget after unfinished tasks and reserve", source.GetName())
		return 0, nil
	}
	var rows []*site.Torrent
	if lockErr := common.SiteRead(ctx, func() { rows, err = source.GetLatestTorrents(true) }); lockErr != nil {
		return 0, lockErr
	}
	if err != nil {
		return 0, fmt.Errorf("candidate scan: %w", err)
	}
	so := strategy.GetBrushSiteOptions(source, util.Now())
	so.AllowNoneFree, so.AllowHr, so.AllowPaid, so.AccountRatioBudgeted = true, true, true, true
	maxSite := ci.GetClientConfig().BrushMaxTorrents
	if percent := source.GetSiteConfig().BrushAllowAddTorrentsPercent; percent > 0 {
		maxSite = maxSite * int64(percent) / 100
	}
	type candidate struct {
		torrent *site.Torrent
		score   float64
	}
	var candidates []candidate
	rejected := map[string]int{}
	for _, row := range rows {
		if row == nil {
			rejected["missing_metadata"]++
			continue
		}
		if row.Paid && !row.PolicyUnknown && !row.Bought && !source.GetSiteConfig().BrushAllowPaid {
			rejected["known_paid"]++
			continue
		}
		score, _, _ := strategy.RateSiteTorrent(row, so)
		if score > 0 {
			candidates = append(candidates, candidate{row, score})
		} else {
			rejected[ratioCandidateRejection(row, so)]++
		}
	}
	explanation, _ := json.Marshal(rejected)
	log.Printf("Ratio brush %s candidates: scanned=%d eligible=%d min_size=%s max_size=%s rejected=%s", source.GetName(), len(rows), len(candidates), util.BytesSize(float64(so.TorrentMinSizeLimit)), util.BytesSize(float64(so.TorrentMaxSizeLimit)), explanation)
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].score > candidates[j].score })
	added, attempts := 0, int64(0)
	skipped := map[string]int{}
	defer func() {
		encoded, _ := json.Marshal(skipped)
		log.Printf("Ratio brush %s admission: attempts=%d added=%d skipped=%s", source.GetName(), attempts, added, encoded)
	}()
	for _, ranked := range candidates {
		if err = ctx.Err(); err != nil {
			return added, err
		}
		if attempts >= policy.MaxAdds {
			break
		}
		row := ranked.torrent
		if slices.ContainsFunc(all, func(t *client.Torrent) bool {
			return t != nil && t.GetSiteFromTag() == source.GetName() && t.Meta["id"] == util.ParseInt(row.ID())
		}) {
			skipped["already_in_client"]++
			continue
		}
		seen := false
		for _, r := range state.Reservations {
			if r.ID == row.ID() {
				seen = true
				break
			}
		}
		if seen {
			skipped["already_reserved"]++
			continue
		}
		if row.Size <= 0 || row.Size > budget {
			skipped["account_budget"]++
			continue
		}
		if row.Size > diskAvailable {
			skipped["disk_budget"]++
			continue
		}
		if options.DryRun {
			log.Printf("Ratio brush preview %s: candidate=%s bytes=%d, charge at 1x, H&R retention required", source.GetName(), row.Id, row.Size)
			budget -= row.Size
			diskAvailable -= row.Size
			attempts++
			continue
		}
		// Verify the latest account before issuing a download link as well as
		// after real metadata, immediately before the paused submission.
		var fresh *site.RatioBrushSnapshot
		if lockErr := common.SiteRead(ctx, func() { fresh, err = source.GetRatioBrushSnapshot() }); lockErr != nil {
			return added, lockErr
		}
		if err != nil {
			return added, err
		}
		if fresh.AccountID != initial.AccountID {
			return added, fmt.Errorf("account changed")
		}
		ci.PurgeCache()
		preStatus, preErr := ci.GetStatus()
		if preErr != nil || preStatus == nil {
			return added, fmt.Errorf("cannot verify client before metadata download")
		}
		if preStatus.NoAdd && !options.Force {
			return added, nil
		}
		all, err = ci.GetTorrents("", "", true)
		if err != nil {
			return added, err
		}
		freshDisk, err := ratioDiskRemaining(preStatus, all, state, ci.GetName(), co.MinDiskSpace)
		if err != nil {
			return added, err
		}
		if row.Size > freshDisk {
			skipped["fresh_disk_budget"]++
			continue
		}
		budget, err = ratioDownloadBudget(fresh, policy, state, all, source.GetName(), util.Now())
		if err != nil {
			return added, err
		}
		if row.Size > budget {
			continue
		}
		attempts++
		var contents []byte
		if lockErr := common.SiteRead(ctx, func() { contents, _, _, err = source.DownloadTorrent(row.Id) }); lockErr != nil {
			return added, lockErr
		}
		if err != nil {
			return added, err
		}
		info, err := torrentutil.ParseTorrent(contents)
		if err != nil {
			return added, fmt.Errorf("invalid downloaded metadata")
		}

		if lockErr := common.SiteRead(ctx, func() { fresh, err = source.GetRatioBrushSnapshot() }); lockErr != nil {
			return added, lockErr
		}
		if err != nil {
			return added, err
		}
		if fresh.AccountID != initial.AccountID {
			return added, fmt.Errorf("account changed before admission")
		}
		pending, pendingSites := ratioUnseenReservations(state, all, ci.GetName(), source.GetName())
		_, err = verifyBrushAddition(ci, pending, pendingSites, map[string]bool{}, info, map[string]int64{}, so, co, maxSite, options.Force)
		if err != nil {
			return added, err
		}
		all, err = ci.GetTorrents("", "", true)
		if err != nil {
			return added, err
		}
		budget, err = ratioDownloadBudget(fresh, policy, state, all, source.GetName(), util.Now())
		if err != nil {
			return added, err
		}
		if info.Size > budget {
			return added, fmt.Errorf("actual metadata exceeds final ratio budget")
		}
		startPolicy := "resume"
		if options.AddPaused {
			startPolicy = "hold"
		}
		state.Reservations[info.InfoHash] = ratioReservation{ID: row.ID(), Client: ci.GetName(), Size: info.Size, Stage: "prepared", StartPolicy: startPolicy, StartPending: !options.AddPaused}
		if err = saveRatioLedger(path, state); err != nil {
			return added, fmt.Errorf("cannot reserve account budget before admission")
		}
		tags := []string{client.GenerateTorrentTagFromSite(source.GetName()), client.RatioBrushTag, client.BrushHRPendingTag, config.HR_TAG, config.TORRENT_NODEL_TAG}
		if info.IsPrivate() {
			tags = append(tags, config.PRIVATE_TAG)
		} else {
			tags = append(tags, config.PUBLIC_TAG)
		}
		option := &client.TorrentOption{Name: row.Name, Category: config.BRUSH_CAT, Tags: tags, Pause: true, DisableSeedingLimits: true, UploadSpeedLimit: so.TorrentUploadSpeedLimit}
		if err = ctx.Err(); err != nil {
			return added, err
		}
		if err = ci.AddTorrent(contents, option, map[string]int64{"id": util.ParseInt(row.ID())}); err != nil {
			log.Warnf("Ratio brush %s pending id=%s: submission outcome awaiting observation; reservation retained", source.GetName(), row.ID())
			continue
		}
		if err = confirmRatioAdmission(ctx, ci, source.GetName(), info.InfoHash, info.Size, true); err != nil {
			if ctx.Err() != nil {
				return added, ctx.Err()
			}
			log.Warnf("Ratio brush %s pending id=%s: admission state still settling; recheck next cycle", source.GetName(), row.ID())
			continue
		}
		record := state.Reservations[info.InfoHash]
		record.Stage = "accepted"
		state.Reservations[info.InfoHash] = record
		if err = saveRatioLedger(path, state); err != nil {
			return added, fmt.Errorf("accepted task reservation needs review")
		}
		if record.StartPending {
			started, _, startErr := startRatioReservation(ctx, ci, source, policy, state, path, info.InfoHash, initial.AccountID, options)
			if startErr != nil {
				return added, startErr
			}
			if !started {
				continue
			}
		}
		added++
		log.Printf("Ratio brush %s: added %s with H&R pending/nodel and all seed-stop limits disabled", source.GetName(), row.Id)
	}
	return added, nil
}

func ratioObligationsFit(snapshot *site.RatioBrushSnapshot, policy *site.RatioBrushPolicy, state *ratioLedger, torrents []*client.Torrent, siteName string) bool {
	available, err := ratioDownloadBudget(snapshot, policy, state, torrents, siteName, util.Now())
	return err == nil && available >= 0
}

func confirmRatioAdmission(ctx context.Context, ci client.Client, siteName, hash string, size int64, paused bool) error {
	observeCtx, cancel := context.WithTimeout(ctx, ratioObservationTimeout)
	defer cancel()
	if contextual, ok := ci.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(observeCtx)
		defer contextual.SetContext(ctx)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		task, err := client.ReadTorrentFresh(ci, hash)
		if err == nil && ratioTaskVerified(task, siteName, hash, size) {
			if paused && ratioTaskPaused(task) || !paused && ratioTaskActive(task) {
				return nil
			}
		}
		select {
		case <-observeCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("task observation has not settled; keep its reservation for reconciliation")
		case <-time.After(ratioObservationInterval):
		}
	}
}
