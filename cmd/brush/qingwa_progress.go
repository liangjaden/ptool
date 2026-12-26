package brush

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

type QingwaProgressOptions struct {
	DryRun, StatusOnly, AddPaused bool
	Pages                         int
}

type qingwaProgressRecord struct {
	ID            string                        `json:"id"`
	Size          int64                         `json:"size"`
	Stage         string                        `json:"stage"`
	AdmittedAt    int64                         `json:"admitted_at"`
	CompletedAt   int64                         `json:"completed_at,omitempty"`
	AwaitingStart bool                          `json:"awaiting_start,omitempty"`
	DeferredAt    int64                         `json:"deferred_at,omitempty"`
	RetryAt       int64                         `json:"retry_at,omitempty"`
	Deferrals     int                           `json:"deferrals,omitempty"`
	DeferReason   string                        `json:"defer_reason,omitempty"`
	RunStartedAt  int64                         `json:"run_started_at,omitempty"`
	RunCompleted  int64                         `json:"run_start_completed,omitempty"`
	Candidate     *site.QingwaProgressCandidate `json:"candidate"`
}
type qingwaProgressLedger struct {
	Version    int                              `json:"version"`
	Account    string                           `json:"account"`
	Client     string                           `json:"client"`
	Cursor     int                              `json:"cursor"`
	Retention  site.QingwaRetentionState        `json:"retention"`
	Records    map[string]*qingwaProgressRecord `json:"records"`
	RateSample *qingwaRateSample                `json:"rate_sample,omitempty"`
	Rates      *qingwaObservedRates             `json:"observed_rates,omitempty"`
}

type qingwaRateSample struct {
	At, UploadedUpper, DownloadedUpper int64
	Points                             float64
}
type qingwaObservedRates struct {
	WindowHours       float64 `json:"window_hours"`
	UploadedPerHour   float64 `json:"uploaded_bytes_per_hour"`
	DownloadedPerHour float64 `json:"counted_download_bytes_per_hour"`
	PointsPerHour     float64 `json:"cumulative_points_per_hour"`
}

type qingwaProgressPreview struct {
	ID                                       string  `json:"id"`
	Bytes                                    int64   `json:"bytes"`
	DownloadMultiplier                       float64 `json:"download_multiplier"`
	PointsPerHour                            float64 `json:"points_per_hour_gain"`
	Points30, Points90, Points180, Points365 float64
	PointsDaysSaved                          float64 `json:"points_eta_days_saved"`
	score                                    float64
	candidate                                *site.QingwaProgressCandidate
}

type QingwaProgressReport struct {
	ObservedAt      int64                        `json:"observed_at"`
	Account         *site.QingwaProgressSnapshot `json:"account"`
	Plan            *site.QingwaProgressPlan     `json:"plan"`
	PoolBytes       int64                        `json:"brush_pool_bytes"`
	QuotaBytes      int64                        `json:"brush_quota_bytes"`
	Available       int64                        `json:"available_after_all_unfinished_and_disk_reserve"`
	Reserved        int64                        `json:"persistent_worst_case_download_reservations"`
	Pending         int64                        `json:"unrecorded_site_pending_bytes"`
	Downloading     int                          `json:"site_incomplete_count"`
	SlotsUsed       int                          `json:"site_download_slots_used"`
	Deferred        int                          `json:"deferred_count"`
	NoAdd           bool                         `json:"client_no_add"`
	Candidates      []qingwaProgressPreview      `json:"candidates"`
	Actions         []string                     `json:"actions"`
	Rejected        map[string]int               `json:"rejected"`
	ObservedRates   *qingwaObservedRates         `json:"observed_rates,omitempty"`
	CombinedETADays float64                      `json:"combined_eta_days"`
	ledger          *qingwaProgressLedger
	status          *client.Status
	torrents        []*client.Torrent
}

// Qingwa progression is an account-level download accelerator. Two active
// downloads left too much of the available disk and account budget idle, so
// keep a bounded six-slot lane while still respecting the client's global cap.
const qingwaProgressMaxActiveDownloads = 6

func qingwaProgressDownloadLimit(ci client.Client) int {
	limit := qingwaProgressMaxActiveDownloads
	if ci != nil && ci.GetClientConfig() != nil && ci.GetClientConfig().BrushMaxDownloadingTorrents > 0 {
		limit = min(limit, int(ci.GetClientConfig().BrushMaxDownloadingTorrents))
	}
	return max(1, limit)
}

func loadQingwaProgress(path, account, clientName string) (*qingwaProgressLedger, error) {
	s := &qingwaProgressLedger{Version: 1, Account: account, Client: clientName, Records: map[string]*qingwaProgressRecord{}}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 16<<20 {
		return nil, fmt.Errorf("invalid Qingwa progression ledger file")
	}
	body, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(body, s) != nil || s.Version != 1 || s.Account != account || s.Client != clientName || s.Cursor < 0 || s.Cursor > 10000 || s.Records == nil {
		return nil, fmt.Errorf("Qingwa progression ledger is invalid or belongs to another account/client")
	}
	for hash, r := range s.Records {
		if len(hash) != 40 || r == nil || r.Size <= 0 || r.AdmittedAt <= 0 || r.ID == "" || r.Candidate == nil || r.Candidate.Torrent == nil || r.Candidate.Torrent.ID() != r.ID || r.Candidate.AccountFingerprint != account ||
			(r.Stage != "prepared" && r.Stage != "accepted" && r.Stage != "rotated" && r.Stage != "review" && r.Stage != "deferring" && r.Stage != "deferred") ||
			r.Deferrals < 0 || r.RunStartedAt < 0 || r.RunCompleted < 0 || r.RunCompleted > r.Size ||
			((r.Stage == "deferred" || r.Stage == "deferring") && (r.DeferredAt <= 0 || r.RetryAt <= r.DeferredAt || r.Deferrals <= 0 || r.AwaitingStart)) {
			return nil, fmt.Errorf("invalid Qingwa progression reservation")
		}
	}
	return s, nil
}

func readQingwaProgress(ctx context.Context, ci client.Client, si site.Site, source site.QingwaProgressSource, state *qingwaProgressLedger) (*QingwaProgressReport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var a *site.QingwaProgressSnapshot
	var err error
	if lockErr := common.SiteRead(ctx, func() { a, err = source.GetQingwaProgressSnapshot() }); lockErr != nil {
		return nil, lockErr
	}
	if err != nil || a == nil || a.QingwaRetentionSnapshot == nil {
		return nil, fmt.Errorf("Qingwa authenticated account/points evidence unavailable")
	}
	return readQingwaProgressClient(ctx, ci, si, state, a)
}

// After a confirmed client mutation the same recent account evidence remains
// conservative. Refresh local commitments without another three-page site read.
func readQingwaProgressClient(ctx context.Context, ci client.Client, si site.Site, state *qingwaProgressLedger, a *site.QingwaProgressSnapshot) (*QingwaProgressReport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.AccountFingerprint != state.Account {
		return nil, fmt.Errorf("Qingwa account changed during progression")
	}
	ci.PurgeCache()
	status, err := ci.GetStatus()
	if err != nil || status == nil {
		return nil, fmt.Errorf("Qingwa client status unavailable")
	}
	all, err := ci.GetTorrents("", "", true)
	if err != nil {
		return nil, fmt.Errorf("Qingwa client task evidence unavailable")
	}
	r := &QingwaProgressReport{ObservedAt: util.Now(), Account: a, ledger: state, status: status, torrents: all,
		QuotaBytes: si.GetSiteConfig().BrushMaxDiskSizeValue, NoAdd: status.NoAdd, Actions: []string{}, Rejected: map[string]int{}, Candidates: []qingwaProgressPreview{}}
	if r.QuotaBytes <= 0 {
		return nil, fmt.Errorf("Qingwa progression requires an explicit brushMaxDiskSize")
	}
	seen := map[string]bool{}
	var unfinished int64
	for _, t := range all {
		if t == nil {
			return nil, fmt.Errorf("client task evidence is incomplete")
		}
		if t.Size <= 0 || t.SizeTotal < t.Size || t.SizeCompleted < 0 || t.SizeCompleted > t.Size || !addBrushSize(&unfinished, t.Size-t.SizeCompleted) {
			return nil, fmt.Errorf("client unfinished commitments are unknown or inconsistent")
		}
		seen[t.InfoHash] = true
		owns := t.GetSiteFromTag() == si.GetName() || qingwaTrackerMatches(t, si.GetSiteConfig())
		if !owns {
			continue
		}
		if t.Size <= 0 || t.SizeTotal < t.Size || t.SizeCompleted < 0 || t.SizeCompleted > t.Size {
			return nil, fmt.Errorf("Qingwa task size is unknown or inconsistent")
		}
		if t.Category == config.BRUSH_CAT || t.HasTag(client.QingwaProgressTag) {
			if !addBrushSize(&r.PoolBytes, t.Size) {
				return nil, fmt.Errorf("Qingwa pool size overflow")
			}
		}
		if !t.IsComplete() {
			r.Downloading++
			if qingwaDeferredStopped(t, state.Records[t.InfoHash], si) {
				r.Deferred++
			} else {
				r.SlotsUsed++
			}
			if state.Records[t.InfoHash] == nil && !addBrushSize(&r.Pending, t.Size-t.SizeCompleted) {
				return nil, fmt.Errorf("Qingwa pending bytes overflow")
			}
		}
		if t.HasTag(client.QingwaProgressTag) && state.Records[t.InfoHash] == nil {
			return nil, fmt.Errorf("Qingwa progress task lacks its persistent reservation")
		}
		if record := state.Records[t.InfoHash]; record != nil && t.IsComplete() && record.CompletedAt == 0 {
			record.CompletedAt = r.ObservedAt
		}
	}
	for hash, record := range state.Records {
		if !addBrushSize(&r.Reserved, record.Size) {
			return nil, fmt.Errorf("Qingwa persistent exposure overflow")
		}
		if record.Stage == "review" {
			return nil, fmt.Errorf("uncertain Qingwa admission requires review; reservation retained")
		}
		if record.Stage != "rotated" && !seen[hash] {
			return nil, fmt.Errorf("Qingwa admitted task is not visible; preserve its reservation and stop additions")
		}
	}
	copyStatus := *status
	copyStatus.UnfinishedSize = max(status.UnfinishedSize, unfinished)
	r.status = &copyStatus
	r.Available = client.DownloadSpaceAvailable(r.status, ci.GetClientConfig().BrushMinDiskSpaceValue)
	r.Plan, err = site.PlanQingwaProgress(a, state.Retention, r.Pending, r.Reserved, r.ObservedAt)
	if err != nil {
		return nil, err
	}
	r.ObservedRates = state.Rates
	r.CombinedETADays = -1
	if state.Rates != nil {
		eta := max(float64(r.Plan.AgeWaitDays), r.Plan.PointsETADays)
		if r.Plan.PointsRemaining > 0 && r.Plan.PointsETADays < 0 {
			eta = -1
		}
		if gap := max(r.Plan.CountedDownloadRemaining, r.Plan.RatioDownloadRemaining); gap > 0 {
			if state.Rates.DownloadedPerHour > 0 && eta >= 0 {
				eta = max(eta, float64(gap)/state.Rates.DownloadedPerHour/24)
			} else {
				eta = -1
			}
		}
		if r.Plan.UploadRemaining > 0 {
			if state.Rates.UploadedPerHour > 0 && eta >= 0 {
				eta = max(eta, float64(r.Plan.UploadRemaining)/state.Rates.UploadedPerHour/24)
			} else {
				eta = -1
			}
		}
		r.CombinedETADays = eta
	}
	return r, ctx.Err()
}

func recordQingwaRates(r *QingwaProgressReport) {
	s := r.ledger
	previous := s.RateSample
	if previous != nil && r.ObservedAt-previous.At < 3600 {
		return
	}
	if previous != nil {
		hours := float64(r.ObservedAt-previous.At) / 3600
		if hours > 0 && r.Account.SeedingPoints >= previous.Points && r.Account.UploadedUpper >= previous.UploadedUpper && r.Account.DownloadedUpper >= previous.DownloadedUpper {
			s.Rates = &qingwaObservedRates{WindowHours: hours, UploadedPerHour: float64(max(int64(0), r.Account.UploadedLower-previous.UploadedUpper)) / hours, DownloadedPerHour: float64(max(int64(0), r.Account.DownloadedLower-previous.DownloadedUpper)) / hours, PointsPerHour: (r.Account.SeedingPoints - previous.Points) / hours}
		}
	}
	s.RateSample = &qingwaRateSample{At: r.ObservedAt, UploadedUpper: r.Account.UploadedUpper, DownloadedUpper: r.Account.DownloadedUpper, Points: r.Account.SeedingPoints}
}

func qingwaProgressEligible(c *site.QingwaProgressCandidate, r *QingwaProgressReport, si site.Site) (qingwaProgressPreview, string) {
	v := qingwaProgressPreview{}
	if c == nil || c.Torrent == nil {
		return v, "missing"
	}
	t := c.Torrent
	if c.AccountFingerprint != r.Account.AccountFingerprint {
		return v, "account"
	}
	gain, err := site.QingwaCandidatePointsPerHour(r.Account, c, util.Now())
	if err != nil {
		return v, "policy_or_points"
	}
	cfg := si.GetSiteConfig()
	if t.Size < max(int64(64<<20), cfg.BrushTorrentMinSizeLimitValue) || cfg.BrushTorrentMaxSizeLimitValue <= 0 || t.Size > cfg.BrushTorrentMaxSizeLimitValue {
		return v, "individual_size"
	}
	if t.MatchFiltersOr(cfg.BrushExcludes) || t.HasAnyTag(cfg.BrushExcludeTags) {
		return v, "excluded"
	}
	if t.IsCurrentActive {
		return v, "already_active"
	}
	for _, old := range r.ledger.Records {
		if old.ID == t.ID() {
			return v, "already_reserved"
		}
	}
	for _, old := range r.torrents {
		if old.GetSiteFromTag() == si.GetName() && (old.Meta["id"] == util.ParseInt(t.ID()) || old.Name == t.Name) {
			return v, "already_in_client"
		}
	}
	if r.Plan.Mode == "counted-download" && t.DownloadMultiplier == 0 {
		return v, "does_not_fill_counted_gap"
	}
	if r.Plan.Mode == "points" && t.DownloadMultiplier > 0 {
		return v, "unnecessary_counted_download"
	}
	if r.Plan.Mode == "upload" && (t.Leechers < 1 || t.UploadMultiplier <= 0) {
		return v, "no_upload_demand"
	}
	if t.DownloadMultiplier == 0 && !strategy.PromotionAllowsDownload(t.DiscountEndTime, util.Now(), t.Size, r.status.DownloadSpeedLimit) {
		return v, "promotion_window"
	}
	if t.Size > r.Plan.DownloadBudget {
		return v, "account_budget"
	}
	v = qingwaProgressPreview{ID: t.ID(), Bytes: t.Size, DownloadMultiplier: t.DownloadMultiplier, PointsPerHour: gain,
		Points30: gain * 24 * 30, Points90: gain * 24 * 90, Points180: gain * 24 * 180, Points365: gain * 24 * 365, candidate: c}
	if r.Plan.PointsPerHour > 0 {
		v.PointsDaysSaved = r.Plan.PointsETADays - r.Plan.PointsRemaining/(24*(r.Plan.PointsPerHour+gain))
	}
	v.score = gain
	if r.Plan.Mode == "counted-download" {
		v.score = float64(t.Size)*t.DownloadMultiplier/(1<<30) + gain
	}
	if r.Plan.Mode == "upload" {
		v.score = float64(t.Leechers) / float64(t.Seeders+1) * t.UploadMultiplier
	} else {
		// Size/points still determine the goal, but a single advertised source
		// must not outrank otherwise comparable, better replicated contents.
		v.score *= math.Log2(1 + float64(min(t.Seeders, 20)))
	}
	return v, ""
}

// RunQingwaProgress is called under the shared client lock, including by the
// ordinary brush dispatcher. It never launches a nested brush command.
func RunQingwaProgress(ctx context.Context, ci client.Client, si site.Site, o QingwaProgressOptions, w io.Writer) (result *QingwaProgressReport, runErr error) {
	var lifecycleActions []string
	defer func() {
		if result != nil {
			result.Actions = append(lifecycleActions, result.Actions...)
		}
	}()
	if !site.QingwaRetentionEnabled(si.GetSiteConfig()) || si.GetSiteConfig().UsesAssessment() {
		return nil, fmt.Errorf("Qingwa progression requires an ordinary Qingwa account")
	}
	source, ok := si.(site.QingwaProgressSource)
	if !ok {
		return nil, fmt.Errorf("Qingwa progression adapter unavailable")
	}
	if contextual, ok := si.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(ctx)
	}
	var initial *site.QingwaProgressSnapshot
	var err error
	if lockErr := common.SiteRead(ctx, func() { initial, err = source.GetQingwaProgressSnapshot() }); lockErr != nil {
		return nil, lockErr
	}
	if err != nil || initial == nil {
		return nil, fmt.Errorf("Qingwa account/points evidence unavailable; verify the login session")
	}
	if _, err = site.PlanQingwaProgress(initial, site.QingwaRetentionState{}, 0, 0, util.Now()); err != nil {
		return nil, err
	}
	if o.Pages == 0 {
		o.Pages = 2
	}
	if o.Pages < 1 || o.Pages > 5 {
		return nil, fmt.Errorf("Qingwa discovery pages must be between one and five")
	}
	if config.ConfigDir == "" {
		return nil, fmt.Errorf("Qingwa progression requires persistent configuration")
	}
	downloadLimit := qingwaProgressDownloadLimit(ci)
	if !o.DryRun && !o.StatusOnly {
		lock, err := config.LockConfigDirFile("qingwa-progress-" + initial.AccountFingerprint + ".lock")
		if err != nil {
			return nil, err
		}
		defer lock.Unlock()
	}
	dir := filepath.Join(config.ConfigDir, "qingwa-retention")
	path := filepath.Join(dir, "progress-"+initial.AccountFingerprint+".json")
	state, err := loadQingwaProgress(path, initial.AccountFingerprint, ci.GetName())
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Lstat(path); os.IsNotExist(statErr) {
		legacy, legacyErr := readQingwaRetentionState(filepath.Join(dir, initial.AccountFingerprint+".json"))
		if legacyErr != nil {
			return nil, legacyErr
		}
		if legacy.Version != 0 {
			if legacy.Account != initial.AccountFingerprint {
				return nil, fmt.Errorf("Qingwa legacy account differs")
			}
			state.Retention = legacy
		}
	}
	r, err := readQingwaProgress(ctx, ci, si, source, state)
	if err != nil {
		return nil, err
	}
	if o.StatusOnly {
		return r, nil
	}
	if !o.DryRun {
		if err = os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		state.Retention = r.Plan.Retention
		recordQingwaRates(r)
		if err = writeQingwaJSON(path, state); err != nil {
			return nil, err
		}
	}
	stopUploads := r.Plan.Mode == "hold" || r.Plan.Retention.Retained && r.Plan.RatioUpper >= site.QingwaRetentionStopRatio
	controller := &qingwaBrushController{ctx: ctx, ci: ci, si: si, preview: o.DryRun}
	if stopUploads {
		if r.Plan.Mode == "counted-download" {
			err = controller.holdMatching(func(t *client.Torrent) bool { return t.IsComplete() })
		} else {
			err = controller.hold()
		}
		if err != nil {
			return r, err
		}
		r.Actions = append(r.Actions, "paused eligible ordinary brush uploads; protected seeds retained")
	}
	if r.Plan.Mode == "hold" || r.Plan.Mode == "wait-rank" {
		return r, nil
	}
	if r.Plan.DownloadBudget < 0 && !o.DryRun {
		if err = holdQingwaProgressPending(ctx, ci, si, r); err != nil {
			return r, err
		}
		r.Actions = append(r.Actions, "paused only owned unfinished progression jobs until account download exposure fits again")
	}
	if !o.DryRun {
		lifecycleActions, err = maintainQingwaDownloads(ctx, ci, si, source, path, state, r)
		if err != nil {
			return r, err
		}
		if err = resumeQingwaProgressHeld(ctx, ci, si, source, path, state); err != nil {
			return r, err
		}
		r, err = readQingwaProgress(ctx, ci, si, source, state)
		if err != nil {
			return r, err
		}
	}
	if r.NoAdd {
		r.Actions = append(r.Actions, "NoAdd: no new downloads")
		return r, nil
	}
	if r.SlotsUsed >= downloadLimit {
		r.Actions = append(r.Actions, fmt.Sprintf("%d Qingwa download slots are active; deferred jobs retain data and full budget without occupying a slot", downloadLimit))
		return r, nil
	}
	if r.Plan.DownloadBudget <= 0 {
		r.Actions = append(r.Actions, "wait for actual upload to fund reserved download obligations")
		return r, nil
	}
	for offset := 0; offset < o.Pages; offset++ {
		var rows []*site.QingwaProgressCandidate
		var scanErr error
		if lockErr := common.SiteRead(ctx, func() { rows, scanErr = source.GetQingwaProgressCandidates((state.Cursor + offset) % 10001) }); lockErr != nil {
			return r, lockErr
		}
		if scanErr != nil {
			return r, fmt.Errorf("Qingwa catalog evidence unavailable: %w", scanErr)
		}
		for _, c := range rows {
			v, reject := qingwaProgressEligible(c, r, si)
			if reject != "" {
				r.Rejected[reject]++
				continue
			}
			r.Candidates = append(r.Candidates, v)
		}
	}
	sort.SliceStable(r.Candidates, func(i, j int) bool { return r.Candidates[i].score > r.Candidates[j].score })
	if !o.DryRun {
		state.Cursor = (state.Cursor + o.Pages) % 10001
		if err = writeQingwaJSON(path, state); err != nil {
			return r, err
		}
	}
	if o.DryRun {
		if len(r.Candidates) > 5 {
			r.Candidates = r.Candidates[:5]
		}
		return r, nil
	}
	for _, v := range r.Candidates[:min(3, len(r.Candidates))] {
		if err = ctx.Err(); err != nil {
			return r, err
		}
		var fresh *site.QingwaProgressCandidate
		var verifyErr error
		if lockErr := common.SiteRead(ctx, func() { fresh, verifyErr = source.RefreshQingwaProgressCandidate(v.candidate) }); lockErr != nil {
			return r, lockErr
		}
		if verifyErr != nil {
			r.Rejected["candidate_changed"]++
			continue
		}
		r, err = readQingwaProgress(ctx, ci, si, source, state)
		if err != nil {
			return r, err
		}
		if r.NoAdd || r.Plan.Mode == "hold" || r.Plan.Mode == "wait-rank" || r.SlotsUsed >= downloadLimit {
			return r, nil
		}
		if _, reject := qingwaProgressEligible(fresh, r, si); reject != "" {
			continue
		}
		var contents []byte
		var downloadErr error
		if lockErr := common.SiteRead(ctx, func() { contents, _, downloadErr = si.DownloadTorrentById(fresh.Torrent.ID()) }); lockErr != nil {
			return r, lockErr
		}
		if downloadErr != nil {
			return r, fmt.Errorf("Qingwa torrent metadata unavailable")
		}
		info, parseErr := torrentutil.ParseTorrent(contents)
		if parseErr != nil || info == nil || !info.IsPrivate() {
			return r, fmt.Errorf("Qingwa metadata must be valid and private")
		}

		if lockErr := common.SiteRead(ctx, func() { fresh, verifyErr = source.RefreshQingwaProgressCandidate(fresh) }); lockErr != nil {
			return r, lockErr
		}
		if verifyErr != nil {
			return r, fmt.Errorf("Qingwa final candidate evidence unavailable")
		}
		// Actual size replaces rounded catalog bytes before every final budget.
		fresh.Torrent.Size = info.Size
		fresh.Torrent.IsSizeAccurate = true
		r, err = readQingwaProgress(ctx, ci, si, source, state)
		if err != nil {
			return r, err
		}
		if _, reject := qingwaProgressEligible(fresh, r, si); reject != "" {
			r.Rejected[reject]++
			continue
		}
		if err = verifyQingwaProgressAddition(ci, si, r, info); err != nil {
			if info.Size <= r.Plan.DownloadBudget && !r.NoAdd && (info.Size > r.Available || r.PoolBytes > r.QuotaBytes || info.Size > r.QuotaBytes-r.PoolBytes) {
				rotated, rotateErr := rotateQingwaProgress(ctx, ci, si, source, path, state, r, info.Size)
				if rotateErr != nil {
					return r, rotateErr
				}
				if rotated {
					r, err = readQingwaProgress(ctx, ci, si, source, state)
					if err != nil {
						return r, err
					}
					err = verifyQingwaProgressAddition(ci, si, r, info)
				}
			}
			if err != nil {
				r.Actions = append(r.Actions, err.Error())
				continue
			}
		}
		if err = ci.MakeCategory(client.QingwaProgressCategory, constants.NONE); err != nil {
			return r, fmt.Errorf("Qingwa isolated category unavailable")
		}
		now := util.Now()
		storedCandidate := *fresh
		storedTorrent := *fresh.Torrent
		storedTorrent.DownloadUrl = ""
		storedCandidate.Torrent = &storedTorrent
		state.Records[info.InfoHash] = &qingwaProgressRecord{ID: fresh.Torrent.ID(), Size: info.Size, Stage: "prepared", AdmittedAt: now, Candidate: &storedCandidate, AwaitingStart: !o.AddPaused}
		if err = writeQingwaJSON(path, state); err != nil {
			return r, err
		}
		limit := si.GetSiteConfig().TorrentUploadSpeedLimitValue
		options := &client.TorrentOption{Category: client.QingwaProgressCategory, Tags: []string{"site:" + si.GetName(), config.PRIVATE_TAG, client.QingwaProgressTag}, Pause: true, DisableSeedingLimits: true, UploadSpeedLimit: limit}
		if err = ctx.Err(); err != nil {
			return r, err
		}
		if err = ci.AddTorrent(contents, options, map[string]int64{"id": util.ParseInt(fresh.Torrent.ID())}); err != nil {
			return r, fmt.Errorf("Qingwa submission uncertain; prepared reservation retained")
		}
		if err = confirmQingwaProgressTask(ctx, ci, si.GetName(), info.InfoHash, info.Size, true); err != nil {
			return r, err
		}
		state.Records[info.InfoHash].Stage = "accepted"
		if err = writeQingwaJSON(path, state); err != nil {
			return r, err
		}
		if !o.AddPaused {
			if err = resumeQingwaProgressHeld(ctx, ci, si, source, path, state); err != nil {
				return r, err
			}
		}
		latest, readErr := readQingwaProgressClient(ctx, ci, si, state, r.Account)
		if readErr != nil {
			return r, readErr
		}
		r = latest
		r.Actions = append(r.Actions, "admitted one verified Qingwa resource with persistent full-size download reservation")
		fmt.Fprintf(w, "Qingwa admitted %s: %d bytes; phase=%s\n", fresh.Torrent.ID(), info.Size, r.Plan.Mode)
		return r, nil
	}
	return r, nil
}

func verifyQingwaProgressAddition(ci client.Client, si site.Site, r *QingwaProgressReport, info *torrentutil.TorrentMeta) error {
	if info == nil || info.Size <= 0 || r.NoAdd || r.SlotsUsed >= qingwaProgressDownloadLimit(ci) || r.Plan.Mode == "hold" || r.Plan.Mode == "wait-rank" {
		return fmt.Errorf("Qingwa admission is currently on hold")
	}
	var brushCount, brushDownloading int64
	for _, t := range r.torrents {
		if t.Category == config.BRUSH_CAT || t.Category == client.QingwaProgressCategory {
			brushCount++
			if !t.IsComplete() {
				brushDownloading++
			}
		}
	}
	cc := ci.GetClientConfig()
	if cc.BrushMaxTorrents <= 0 || cc.BrushMaxDownloadingTorrents <= 0 || brushCount >= cc.BrushMaxTorrents || brushDownloading >= cc.BrushMaxDownloadingTorrents {
		return fmt.Errorf("Qingwa global brush count or concurrency limit reached")
	}
	if info.Size > r.Plan.DownloadBudget {
		return fmt.Errorf("Qingwa actual size exceeds account download budget")
	}
	if info.Size < si.GetSiteConfig().BrushTorrentMinSizeLimitValue || info.Size > si.GetSiteConfig().BrushTorrentMaxSizeLimitValue {
		return fmt.Errorf("Qingwa actual size is outside configured individual limits")
	}
	if r.PoolBytes > r.QuotaBytes || info.Size > r.QuotaBytes-r.PoolBytes {
		return fmt.Errorf("Qingwa brush quota requires verified rotation before another admission")
	}
	if info.Size > r.Available {
		return fmt.Errorf("Qingwa client lacks confirmed disk space after all unfinished tasks and reserve")
	}
	if slices.ContainsFunc(r.torrents, func(t *client.Torrent) bool { return t.InfoHash == info.InfoHash }) || r.ledger.Records[info.InfoHash] != nil || brushContentRootExists(ci, map[string]bool{}, info) {
		return fmt.Errorf("Qingwa hash/content root already exists")
	}
	return nil
}

func confirmQingwaProgressTask(ctx context.Context, ci client.Client, siteName, hash string, size int64, paused bool) error {
	lastState := "not-visible"
	for attempt := 0; attempt < 9; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		t, err := client.ReadTorrentFresh(ci, hash)
		if err != nil {
			return fmt.Errorf("Qingwa task readback unavailable")
		}
		if t != nil {
			lastState = t.State
			if t.InfoHash != hash || t.Size != size || t.SizeTotal != size || t.Category != client.QingwaProgressCategory || !t.HasTag("site:"+siteName) || !t.HasTag(client.QingwaProgressTag) || !t.SeedingLimits.Disabled() {
				return fmt.Errorf("Qingwa task metadata/protection/seed-stop settings differ from admission")
			}
			if paused && qingwaTaskStopped(t) || !paused && (t.State == "downloading" || t.State == "checking" || t.State == "seeding") {
				return nil
			}
		}
		if attempt < 8 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(min(2*time.Second, 100*time.Millisecond*time.Duration(1<<attempt))):
			}
		}
	}
	return fmt.Errorf("Qingwa task pause/resume is not confirmed (last state %s)", lastState)
}

func resumeQingwaProgressHeld(ctx context.Context, ci client.Client, si site.Site, source site.QingwaProgressSource, path string, state *qingwaProgressLedger) error {
	r, err := readQingwaProgress(ctx, ci, si, source, state)
	if err != nil {
		return err
	}
	if r.NoAdd || r.Plan.Mode == "hold" || r.Plan.Mode == "wait-rank" || r.Plan.DownloadBudget < 0 {
		return nil
	}
	c := &qingwaBrushController{ctx: ctx, ci: ci, si: si}
	for _, t := range r.torrents {
		record := state.Records[t.InfoHash]
		if record != nil && (record.Stage == "deferred" || record.Stage == "deferring") {
			continue
		}
		if !c.managed(t) || !qingwaTaskStopped(t) || !t.HasTag(client.QingwaRatioHoldTag) && (record == nil || !record.AwaitingStart) {
			continue
		}
		if t.IsComplete() && r.Plan.Retention.Retained && r.Plan.RatioUpper >= site.QingwaRetentionStopRatio {
			continue
		}
		if !t.IsComplete() {
			if record == nil {
				continue
			}
			var fresh *site.QingwaProgressCandidate
			var e error
			if lockErr := common.SiteRead(ctx, func() { fresh, e = source.RefreshQingwaProgressCandidate(record.Candidate) }); lockErr != nil {
				return lockErr
			}
			if e != nil {
				return fmt.Errorf("Qingwa paused download needs fresh promotion/policy review")
			}
			if _, e = site.QingwaCandidatePointsPerHour(r.Account, fresh, util.Now()); e != nil {
				return e
			}
		}
		r, e := readQingwaProgress(ctx, ci, si, source, state)
		if e != nil {
			return e
		}
		if r.NoAdd || r.Plan.Mode == "hold" || r.Plan.Mode == "wait-rank" || r.Plan.DownloadBudget < 0 || r.status.FreeSpaceOnDisk-max(int64(0), r.status.UnfinishedSize) < ci.GetClientConfig().BrushMinDiskSpaceValue {
			return nil
		}
		fresh, e := client.ReadTorrentFresh(ci, t.InfoHash)
		if e != nil {
			return e
		}
		if !c.managed(fresh) || !qingwaTaskStopped(fresh) {
			continue
		}
		if !fresh.IsComplete() && r.SlotsUsed >= qingwaProgressDownloadLimit(ci) {
			return nil
		}
		if record != nil {
			if e = confirmQingwaProgressTask(ctx, ci, si.GetName(), t.InfoHash, record.Size, true); e != nil {
				return e
			}
		}
		if e = ci.ResumeTorrents([]string{t.InfoHash}); e != nil {
			return fmt.Errorf("Qingwa task start is unconfirmed")
		}
		if record != nil {
			if e = confirmQingwaProgressTask(ctx, ci, si.GetName(), t.InfoHash, record.Size, false); e != nil {
				return e
			}
			if record.AwaitingStart && record.Deferrals > 0 {
				record.RunStartedAt, record.RunCompleted = util.Now(), fresh.SizeCompleted
			}
			record.Stage = "accepted"
			record.AwaitingStart = false
		} else {
			if e = c.confirmState(t.InfoHash, false); e != nil {
				return e
			}
		}
		if fresh.HasTag(client.QingwaRatioHoldTag) {
			if e = ci.RemoveTagsFromTorrents([]string{t.InfoHash}, []string{client.QingwaRatioHoldTag}); e != nil {
				return e
			}
		}
		if record != nil && fresh.HasTag(client.QingwaDeferredTag) {
			if e = ci.RemoveTagsFromTorrents([]string{t.InfoHash}, []string{client.QingwaDeferredTag}); e != nil {
				return e
			}
		}
		if record != nil {
			if e = writeQingwaJSON(path, state); e != nil {
				return e
			}
		}
		// Re-read account/NoAdd/disk pressure between independently started jobs.
		r, e = readQingwaProgress(ctx, ci, si, source, state)
		if e != nil {
			return e
		}
		if r.NoAdd || r.Plan.Mode == "hold" || r.Plan.DownloadBudget < 0 {
			return nil
		}
	}
	return nil
}
