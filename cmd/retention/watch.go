package retention

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"github.com/sagan/ptool/util"
	"github.com/spf13/cobra"
)

// Watch state contains measurements and public torrent IDs only, never tracker
// URLs, page bodies, authentication, or client configuration.
type watchTask struct {
	Charged                     bool     `json:"charged_budgeted,omitempty"`
	TrackerOK                   bool     `json:"tracker_ok_current"`
	TrackerObservedAt           int64    `json:"tracker_observed_at"`
	ID                          string   `json:"id"`
	Hash                        string   `json:"hash"`
	Size                        int64    `json:"full_size_bytes"`
	Fast                        bool     `json:"fast_validation"`
	Deadline                    int64    `json:"conservative_free_deadline"`
	ObservedAt                  int64    `json:"observed_at"`
	CompletedBytes              int64    `json:"completed_bytes"`
	Complete                    bool     `json:"complete"`
	CompletedAt                 int64    `json:"completion_first_observed_at"`
	LastProgressAt              int64    `json:"last_progress_at"`
	TrackerOKAt                 int64    `json:"complete_tracker_ok_at"`
	ProtectionOK                bool     `json:"protection_ok"`
	SiteSeeding                 bool     `json:"site_featured_seeding_current"`
	SiteObservedAt              int64    `json:"site_observed_at"`
	SiteSeedersCurrent          *int64   `json:"site_seeders_current,omitempty"`
	SiteAgeWeeksCurrent         *float64 `json:"site_age_weeks_current,omitempty"`
	FormulaAContributionCurrent *float64 `json:"formula_a_contribution_current,omitempty"`
	SiteModelObservedAt         int64    `json:"site_model_observed_at,omitempty"`
	CoverageGap                 int      `json:"coverage_gap_streak"`
	Paused                      bool     `json:"paused"`
	PauseReason                 string   `json:"pause_reason,omitempty"`
	Stage                       string   `json:"stage"`
}

type watchObservation struct {
	AccountAt     int64    `json:"account_observed_at"`
	AllIDs        []string `json:"qualified_all_ids"`
	At            int64    `json:"observed_at"`
	IDs           []string `json:"qualified_fast_ids"`
	Points        float64  `json:"cumulative_seeding_points"`
	Rate          float64  `json:"base_points_per_hour"`
	FeaturedCount int      `json:"featured_seed_count"`
	FeaturedBytes int64    `json:"featured_seed_bytes"`
}

type watchState struct {
	ChargedPolicy      *chargedBudgetReport  `json:"charged_policy,omitempty"`
	LatestAccount      *watchObservation     `json:"latest_account,omitempty"`
	Mode               string                `json:"mode"`
	ClientFingerprint  string                `json:"client_fingerprint"`
	AccountFingerprint string                `json:"account_fingerprint"`
	ErrorDetails       map[string]string     `json:"safe_error_details,omitempty"`
	FullPassed         bool                  `json:"full_stage_passed"`
	AllSettled         bool                  `json:"all_tasks_complete_or_paused"`
	Version            int                   `json:"version"`
	Client             string                `json:"client"`
	Site               string                `json:"site"`
	UpdatedAt          int64                 `json:"updated_at"`
	Failures           map[string]int        `json:"failure_streaks"`
	Tasks              map[string]*watchTask `json:"tasks"`
	Observations       []watchObservation    `json:"post_completion_observations"`
	FastPassed         bool                  `json:"fast_stage_passed"`
	FastPassedAt       int64                 `json:"fast_stage_passed_at"`
	Issues             []string              `json:"issues"`
	Actions            []string              `json:"actions"`
	Limitations        string                `json:"attribution_scope"`
}

type watchOptions struct {
	Charged       options
	Apply         bool
	Pages         int
	State, Import string
	Budget        time.Duration
	ObserveIDs    []string
}

var watchCLI = watchOptions{Pages: 3, Budget: 5 * time.Minute}
var watchChargedBudget, watchDownloadReserve, watchUnpostedDownload string
var watchCommand = &cobra.Command{Use: "watch {client} {site}", Short: "Observe existing Iloli pilot tasks and persist evidence; --apply only guards incomplete tasks", Args: cobra.ExactArgs(2), RunE: runWatch}

func init() {
	f := watchCommand.Flags()
	f.BoolVar(&watchCLI.Apply, "apply", false, "Pause only managed incomplete tasks near a known free deadline; never add, delete or resume")
	f.IntVar(&watchCLI.Pages, "max-pages", 3, "Observation page limit per group (1-5)")
	f.StringVar(&watchCLI.State, "state", "", "Persistent observation JSON (default: client-bound file in config directory)")
	f.StringVar(&watchCLI.Import, "import-state", "", "Import known ID/hash/size/deadlines from an earlier heartbeat JSON, only into a new state")
	f.DurationVar(&watchCLI.Budget, "budget", 5*time.Minute, "Whole observation time budget, including network requests")
	f.StringArrayVar(&watchCLI.ObserveIDs, "observe-id", nil, "Exact admitted trial ID eligible for one priority read-only search after completion; repeat for at most four IDs")
	f.BoolVar(&watchCLI.Charged.AllowCharged, "guard-charged", false, "Guard explicitly budgeted charged pilot tasks with the supplied ratio and reserved-download policy")
	f.StringVar(&watchChargedBudget, "charged-budget", "32GiB", "Cumulative full-size cap for charged pilot tasks; never automatically released")
	f.StringVar(&watchDownloadReserve, "download-reserve", "100GiB", "Keep this charged-download budget for the user's real downloads")
	f.StringVar(&watchUnpostedDownload, "unposted-download", "100GiB", "Conservative allowance for downloads not yet reflected by the site")
	f.Float64Var(&watchCLI.Charged.RatioFloor, "ratio-floor", 15, "Worst-case ratio floor for budgeted charged tasks (at least 15)")
	command.AddCommand(watchCommand)
}

func newWatchState(name string) *watchState {
	return &watchState{Version: 1, Client: name, Site: "ilolicon", Failures: map[string]int{}, Tasks: map[string]*watchTask{}, Limitations: "Featured-seeding enrollment plus aggregate post-completion credit; no per-torrent marginal points attribution or permanent-account guarantee."}
}

func validWatchTask(id string, t *watchTask) bool {
	n, err := strconv.ParseInt(id, 10, 64)
	decoded, hashErr := hex.DecodeString(t.Hash)
	return err == nil && n > 0 && t.ID == id && hashErr == nil && len(decoded) == 20 && t.Hash == strings.ToLower(t.Hash) && t.Size > 0 && t.Deadline >= 0
}

func loadWatchState(path, name string) (*watchState, bool, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return newWatchState(name), true, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("cannot read observation state")
	}
	s := &watchState{}
	if json.Unmarshal(data, s) != nil || s.Version != 1 || s.Client != name || s.Site != "ilolicon" || s.Tasks == nil || s.Failures == nil {
		return nil, false, fmt.Errorf("invalid or differently bound observation state; refusing to reset")
	}
	if (len(s.Observations) > 0 || s.FastPassed || s.FullPassed) && (s.ClientFingerprint == "" || s.AccountFingerprint == "") {
		return nil, false, fmt.Errorf("historical observation identity is missing; refusing to rebind")
	}
	for id, t := range s.Tasks {
		if t == nil || !validWatchTask(id, t) {
			return nil, false, fmt.Errorf("invalid task identity in observation state")
		}
	}
	return s, false, nil
}

func importWatchState(s *watchState, path string) error {
	var old struct {
		Torrents []*watchTask `json:"torrents"`
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &old) != nil || len(old.Torrents) == 0 {
		return fmt.Errorf("invalid import state")
	}
	for _, t := range old.Torrents {
		if t == nil || !validWatchTask(t.ID, t) || s.Tasks[t.ID] != nil {
			return fmt.Errorf("invalid or duplicate imported task")
		}
		// Historical points/tracker evidence is deliberately not promoted to a new
		// formal observation. Import only identity and earliest known deadline.
		s.Tasks[t.ID] = &watchTask{ID: t.ID, Hash: t.Hash, Size: t.Size, Fast: t.Fast, Charged: t.Charged, Deadline: t.Deadline}
	}
	return nil
}

func saveWatchState(path string, s *watchState) error {
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return fmt.Errorf("observation state must be a regular file")
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".retention-state-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = f.Chmod(0600); err != nil {
		return err
	}
	if _, err = f.Write(append(data, '\n')); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func runWatch(c *cobra.Command, args []string) error {
	if watchCLI.Pages < 1 || watchCLI.Pages > 5 || watchCLI.Budget <= 0 {
		return fmt.Errorf("watch requires 1-5 pages and a positive time budget")
	}
	if err := validateWatchObservationIDs(watchCLI.ObserveIDs); err != nil {
		return err
	}
	if watchCLI.Charged.AllowCharged {
		policy := defaultOptions()
		policy.AllowCharged = true
		policy.RatioFloor = watchCLI.Charged.RatioFloor
		for _, item := range []struct {
			text string
			dest *int64
		}{{watchChargedBudget, &policy.ChargedBudget}, {watchDownloadReserve, &policy.DownloadReserve}, {watchUnpostedDownload, &policy.UnpostedDownload}} {
			n, parseErr := util.RAMInBytes(item.text)
			if parseErr != nil {
				return fmt.Errorf("invalid charged watch budget")
			}
			*item.dest = n
		}
		if err := policy.validate(); err != nil {
			return err
		}
		watchCLI.Charged = policy
	}
	ctx, cancel := context.WithTimeout(c.Context(), watchCLI.Budget)
	defer cancel()
	client.SetContext(ctx)
	defer client.SetContext(c.Context())
	ci, err := client.CreateClient(args[0])
	if err != nil {
		return fmt.Errorf("client initialization failed")
	}
	if ci.GetClientConfig() == nil || ci.GetClientConfig().Type != "qbittorrent" {
		return fmt.Errorf("watch requires qBittorrent")
	}
	si, err := site.CreateSite(args[1])
	if err != nil {
		return fmt.Errorf("site initialization failed")
	}
	p, ok := si.(iloliProvider)
	if !ok || si.GetName() != "ilolicon" {
		return fmt.Errorf("watch supports only Iloli")
	}
	if contextual, ok := si.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(ctx)
		defer contextual.SetContext(c.Context())
	} else {
		return fmt.Errorf("site adapter lacks bounded command context")
	}
	filename := watchCLI.State
	if filename == "" {
		sum := sha256.Sum256([]byte(ci.GetName()))
		filename = filepath.Join(config.ConfigDir, fmt.Sprintf("retention-ilolicon-%x.json", sum[:8]))
	}
	if err = os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		return err
	}
	lock := flock.New(filename + ".lock")
	locked, err := lock.TryLock()
	if err != nil {
		return err
	}
	if !locked {
		return config.ErrLockBusy
	}
	defer lock.Unlock()
	s, isNew, err := loadWatchState(filename, ci.GetName())
	if err != nil {
		return err
	}
	binding, bindErr := watchClientBinding(ci)
	if bindErr != nil {
		return bindErr
	}
	if s.ClientFingerprint != "" && s.ClientFingerprint != binding {
		return fmt.Errorf("client endpoint changed; refusing to reuse observation state")
	}
	s.ClientFingerprint = binding
	if watchCLI.Import != "" {
		if !isNew {
			return fmt.Errorf("import requires a new observation state")
		}
		if err = importWatchState(s, watchCLI.Import); err != nil {
			return err
		}
	}
	// Persist a valid identity/deadline import before the first network request.
	if err = saveWatchState(filename, s); err != nil {
		return err
	}
	err = observeWatch(ctx, ci, si, p, s, watchCLI, time.Now)
	if saveErr := saveWatchState(filename, s); saveErr != nil {
		return saveErr
	}
	enc := json.NewEncoder(c.OutOrStdout())
	enc.SetIndent("", "  ")
	if printErr := enc.Encode(s); printErr != nil {
		return printErr
	}
	return err
}

func protectedWatchTask(t *client.Torrent, w *watchTask) bool {
	return t != nil && strings.EqualFold(t.InfoHash, w.Hash) && t.Meta["id"] == parseID(w.ID) && t.Size == w.Size && t.SizeTotal == w.Size && t.SizeCompleted >= 0 && t.SizeCompleted <= w.Size && t.Category == config.BRUSH_CAT && isIloli(t) && slices.Contains(t.Tags, client.RetentionTag) && slices.Contains(t.Tags, config.TORRENT_NODEL_TAG) && slices.Contains(t.Tags, config.PRIVATE_TAG) && (!w.Fast || slices.Contains(t.Tags, "_retention_fast")) && (!w.Charged || (slices.Contains(t.Tags, chargedRetentionTag) && t.Meta[chargedRetentionMeta] == 1 && t.Meta[chargedRetentionSizeMeta] == w.Size)) && t.SeedingLimits.Disabled()
}
func parseID(id string) int64 { n, _ := strconv.ParseInt(id, 10, 64); return n }
func keepEarlier(old, current int64) int64 {
	if current <= 0 {
		return old
	}
	if old <= 0 || current < old {
		return current
	}
	return old
}

func readWatchRows(p iloliProvider, pages int, smallFirst bool) ([]*site.Torrent, error) {
	observer, ok := p.(interface {
		GetIloliRetentionObservationRows(int, bool) ([]*site.Torrent, error)
	})
	if !ok {
		return nil, fmt.Errorf("Iloli observation adapter unavailable")
	}
	return observer.GetIloliRetentionObservationRows(pages, smallFirst)
}

func watchPauseReason(w *watchTask, t *client.Torrent, row *site.Torrent, now int64) string {
	if t == nil || t.IsComplete() || t.State == "paused" {
		return ""
	}
	if w.Charged {
		return "" // Explicit charged commitments use the account budget guard.
	}
	if row != nil && row.DownloadMultiplier > 0 {
		return "free_promotion_ended"
	}
	if w.Deadline > 0 && w.Deadline-now <= 2*3600 {
		if row == nil {
			return "known_deadline_near_evidence_missing"
		}
		return "free_deadline_within_two_hours"
	}
	return ""
}

// The independent state lock covers this observation. The shared client lock is
// acquired only for mutation, never during a potentially slow site request.
func guardWatchTask(ctx context.Context, ci client.Client, w *watchTask, reason string, apply bool) error {
	if reason == "" {
		return nil
	}
	w.PauseReason = reason
	if !apply {
		return nil
	}
	lock, err := config.LockConfigDirFile(fmt.Sprintf(config.CLIENT_LOCK_FILE, ci.GetName()))
	if err != nil {
		return err
	}
	defer lock.Unlock()
	if err = ctx.Err(); err != nil {
		return err
	}
	t, err := client.ReadTorrentFresh(ci, w.Hash)
	if err != nil || t == nil {
		return fmt.Errorf("pause preflight unavailable")
	}
	if !protectedWatchTask(t, w) {
		return fmt.Errorf("pause identity or protection changed")
	}
	if t.IsComplete() {
		w.Complete = true
		w.PauseReason = ""
		return nil
	}
	if t.State == "paused" {
		w.Paused = true
		return nil
	}
	if err = ci.PauseTorrents([]string{w.Hash}); err != nil {
		return fmt.Errorf("pause request failed")
	}
	for attempt := 0; attempt < 6; attempt++ {
		t, err = client.ReadTorrentFresh(ci, w.Hash)
		if err == nil && protectedWatchTask(t, w) && (t.State == "paused" || t.IsComplete()) {
			w.Complete = t.IsComplete()
			w.Paused = t.State == "paused"
			return nil
		}
		if attempt < 5 {
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("pause readback unverified")
}

func observeWatch(ctx context.Context, ci client.Client, si site.Site, p iloliProvider, s *watchState, o watchOptions, clock func() time.Time) error {
	s.Mode = "observe"
	if o.Apply {
		s.Mode = "apply_guard"
	}
	s.AllSettled = false
	s.Issues = nil
	s.ErrorDetails = map[string]string{}
	s.Actions = nil
	s.UpdatedAt = clock().Unix()
	ci.PurgeCache()
	all, err := ci.GetTorrents("", "", true)
	if err != nil {
		s.Failures["client"]++
		s.Issues = append(s.Issues, "client_read_failed")
		return fmt.Errorf("client observation unavailable")
	}
	s.Failures["client"] = 0
	live := map[string]*client.Torrent{}
	for _, t := range all {
		if t == nil || !isIloli(t) || !slices.Contains(t.Tags, client.RetentionTag) {
			continue
		}
		id := strconv.FormatInt(t.Meta["id"], 10)
		if live[id] != nil {
			return fmt.Errorf("ambiguous managed task ID")
		}
		live[id] = t
		if s.Tasks[id] == nil {
			w := &watchTask{ID: id, Hash: strings.ToLower(t.InfoHash), Size: t.SizeTotal, Fast: slices.Contains(t.Tags, "_retention_fast"), Charged: slices.Contains(t.Tags, chargedRetentionTag) || t.Meta[chargedRetentionMeta] != 0 || t.Meta[chargedRetentionSizeMeta] != 0, Deadline: max(int64(0), t.Meta["rdcet"])}
			if !validWatchTask(id, w) {
				return fmt.Errorf("invalid managed task identity")
			}
			s.Tasks[id] = w
			s.FullPassed = false // An earlier cohort cannot qualify a newly expanded pool.
		}
		if chargedMarker(t) && !s.Tasks[id].Charged {
			// Preserve this classification after import or adoption of an older
			// state. Missing/mismatched commitment markers fail protection below.
			s.Tasks[id].Charged = true
			s.FullPassed = false
		}
	}
	for id, w := range s.Tasks {
		t := live[id]
		w.SiteSeeding = false
		w.SiteSeedersCurrent, w.SiteAgeWeeksCurrent, w.FormulaAContributionCurrent = nil, nil, nil
		w.SiteModelObservedAt = 0
		w.TrackerOK = false
		w.ProtectionOK = protectedWatchTask(t, w)
		if !w.ProtectionOK {
			s.Issues = append(s.Issues, id+":protection_or_identity_unverified")
			w.Stage = "protection_unverified"
			continue
		}
		w.Deadline = keepEarlier(w.Deadline, t.Meta["rdcet"])
		now := clock().Unix()
		w.ObservedAt = now
		w.Paused = t.State == "paused"
		w.PauseReason = ""
		if w.LastProgressAt == 0 || t.SizeCompleted > w.CompletedBytes {
			w.LastProgressAt = now
		}
		w.CompletedBytes = t.SizeCompleted
		w.Complete = t.IsComplete()
		if w.Complete && w.CompletedAt == 0 {
			w.CompletedAt = now
		}
		if !w.Complete && !w.Paused && w.Fast && now-w.LastProgressAt >= 3600 {
			s.Issues = append(s.Issues, id+":no_progress_for_one_hour")
		}
		// Protect a previously known deadline before any account or listing request.
		if reason := watchPauseReason(w, t, nil, now); reason != "" {
			if err = guardWatchTask(ctx, ci, w, reason, o.Apply); err != nil {
				s.Issues = append(s.Issues, id+":pause_unverified")
			} else {
				action := "would_pause:"
				if o.Apply {
					action = "pause_verified:"
				}
				s.Actions = append(s.Actions, action+id+":"+reason)
			}
		}
	}
	s.AllSettled = len(s.Tasks) > 0
	for _, w := range s.Tasks {
		if !w.ProtectionOK || (!w.Complete && !w.Paused) {
			s.AllSettled = false
		}
	}
	if !o.Charged.AllowCharged {
		// Missing authorization is locally knowable; a slow account request
		// must not postpone protection of an explicitly charged incomplete task.
		guardChargedWatch(ctx, ci, nil, all, live, s, o)
	}
	// Guard historical deadlines first. New account-specific site evidence is
	// consumed only after confirming that the account identity still matches.
	if err = ctx.Err(); err != nil {
		s.Failures["account"]++
		s.Issues = append(s.Issues, "observation_budget_exhausted")
		guardChargedWatch(ctx, ci, nil, all, live, s, o)
		return err
	}
	si.PurgeCache()
	account, err := p.GetIloliRetentionSnapshot()
	accountNow := clock().Unix()
	if err != nil || account == nil || validateAccount(account, accountNow) != nil {
		s.Failures["account"]++
		s.Issues = append(s.Issues, "account_read_failed")
		s.ErrorDetails["account"] = nexusphp.IloliRetentionSafeError(err)
		guardChargedWatch(ctx, ci, nil, all, live, s, o)
		return fmt.Errorf("account observation unavailable")
	}
	if account.AccountFingerprint == "" {
		guardChargedWatch(ctx, ci, nil, all, live, s, o)
		return fmt.Errorf("account identity fingerprint unavailable")
	}
	if s.AccountFingerprint != "" && s.AccountFingerprint != account.AccountFingerprint {
		s.Issues = append(s.Issues, "account_identity_changed")
		guardChargedWatch(ctx, ci, nil, all, live, s, o)
		return fmt.Errorf("account changed; refusing to compare historical credit")
	}
	s.AccountFingerprint = account.AccountFingerprint
	s.Failures["account"] = 0
	s.LatestAccount = &watchObservation{At: accountNow, AccountAt: account.ObservedAt, Points: account.SeedingPoints, Rate: account.PointsPerHour, FeaturedCount: account.FeaturedCount, FeaturedBytes: account.FeaturedSizeBytes}
	s.UpdatedAt = accountNow
	guardChargedWatch(ctx, ci, account, all, live, s, o)
	// Read current tracker evidence before potentially slow site listings consume
	// the shared observation deadline. Only already completed tasks receive a
	// completed-tracker timestamp; later completion must wait for a fresh read.
	completeWhenTrackerObserved := map[string]bool{}
	for id, w := range s.Tasks {
		if !w.ProtectionOK {
			continue
		}
		completeWhenTrackerObserved[id] = w.Complete
		trackers, trackerErr := ci.GetTorrentTrackers(w.Hash)
		working := false
		for _, tr := range trackers {
			trackerURL, parseErr := url.Parse(tr.Url)
			if trackerErr == nil && parseErr == nil && trackerURL.Scheme == "https" && strings.EqualFold(trackerURL.Hostname(), "a.x-anime.cc") && tr.Status == "working" && tr.Msg == "" {
				working = true
			}
		}
		w.TrackerOK = working
		w.TrackerObservedAt = clock().Unix()
		if trackerErr != nil {
			s.Failures["tracker:"+id]++
		} else {
			s.Failures["tracker:"+id] = 0
		}
		if w.Complete && working {
			w.TrackerOKAt = w.TrackerObservedAt
		}
	}
	rows := map[string]*site.Torrent{}
	rowTimes := map[string]int64{}
	// Old states tracked admission-list failures. Those sources are no longer
	// used to observe existing tasks, so their streaks must not survive forever.
	for _, source := range []string{"ordinary_candidates", "budgeted_candidates", "fast_candidates"} {
		delete(s.Failures, source)
	}
	order := []bool{true, false}
	incomplete := map[bool]bool{}
	activeFree := map[bool]bool{}
	for _, w := range s.Tasks {
		if w.ProtectionOK && !w.Complete {
			incomplete[w.Fast] = true
			if !w.Charged && !w.Paused {
				activeFree[w.Fast] = true
			}
		}
	}
	if incomplete[false] && !incomplete[true] {
		order = []bool{false, true}
	}
	scanGroup := func(fast bool) {
		needed := []string{}
		for id, w := range s.Tasks {
			if w.Fast == fast && w.ProtectionOK && rows[id] == nil {
				needed = append(needed, id)
			}
		}
		if len(needed) == 0 {
			return
		}
		source := "ordinary_observations"
		if fast {
			source = "fast_observations"
		}
		// One bounded scan per group. The adapter checks duplicate evidence
		// across all pages and rejects the whole scan on any conflict.
		var candidates []*site.Torrent
		err = ctx.Err()
		if err == nil {
			candidates, err = readWatchRows(p, o.Pages, fast)
		}
		if err == nil {
			observedAt := clock().Unix()
			for _, id := range needed {
				if row := currentCandidate(candidates, id); row != nil {
					rows[id] = row
					rowTimes[id] = observedAt
				}
			}
		}
		if err != nil {
			s.Failures[source]++
			s.Issues = append(s.Issues, source+":read_failed")
			s.ErrorDetails[source] = nexusphp.IloliRetentionSafeError(err)
		} else {
			s.Failures[source] = 0
		}
	}
	// Live promotion safety for active incomplete free tasks takes precedence.
	// Then explicitly registered completed new samples get a target lookup,
	// before unrelated old-pool groups can consume the shared command budget.
	for _, fast := range order {
		if activeFree[fast] {
			scanGroup(fast)
			// Act on a confirmed changed promotion before a later read can
			// consume the remaining network budget. Same existing stop-only
			// guard and fresh protection recheck; completed tasks are excluded.
			for id, w := range s.Tasks {
				if w.Fast != fast || !w.ProtectionOK || w.Complete || w.Charged || w.Paused || w.PauseReason != "" {
					continue
				}
				if row := rows[id]; row != nil {
					w.Deadline = keepEarlier(w.Deadline, row.DiscountEndTime)
				}
				if reason := watchPauseReason(w, live[id], rows[id], clock().Unix()); reason != "" {
					if err := guardWatchTask(ctx, ci, w, reason, o.Apply); err != nil {
						s.Issues = append(s.Issues, id+":pause_unverified")
					} else {
						action := "would_pause:"
						if o.Apply {
							action = "pause_verified:"
						}
						s.Actions = append(s.Actions, action+id+":"+reason)
					}
				}
			}
		}
	}
	if err := supplementWatchObservationTargets(ctx, p, o.ObserveIDs, live, s, rows, rowTimes, clock); err != nil {
		return err
	}
	for _, fast := range order {
		if !activeFree[fast] {
			scanGroup(fast)
		}
	}
	reconcileWatchTargetFailures(o.ObserveIDs, s, rows)
	for id, w := range s.Tasks {
		if !w.ProtectionOK {
			continue
		}
		t := live[id]
		row := rows[id]
		now := clock().Unix()
		if row == nil {
			w.CoverageGap++
		} else {
			w.CoverageGap = 0
			w.SiteObservedAt = rowTimes[id]
			w.Deadline = keepEarlier(w.Deadline, row.DiscountEndTime)
			w.SiteSeeding = row.HasTag("精选") && row.ActivityState == "seeding" && w.Complete && completeWhenTrackerObserved[id]
			updateWatchCurrentModel(w, row, rowTimes[id])
		}
		if w.Deadline == 0 && !w.Complete && !w.Charged {
			s.Issues = append(s.Issues, id+":free_deadline_unknown")
		}
		if !w.Paused {
			if reason := watchPauseReason(w, t, row, now); reason != "" && w.PauseReason == "" {
				if err = guardWatchTask(ctx, ci, w, reason, o.Apply); err != nil {
					s.Issues = append(s.Issues, id+":pause_unverified")
				} else {
					action := "would_pause:"
					if o.Apply {
						action = "pause_verified:"
					}
					s.Actions = append(s.Actions, action+id+":"+reason)
				}
			}
		}
		w.Stage = "downloading"
		if w.Paused && !w.Complete {
			w.Stage = "safely_paused"
		}
		if w.Complete {
			w.Stage = "completed_waiting_evidence"
		}
		if w.Complete && w.SiteSeeding && w.TrackerOK {
			w.Stage = "featured_seeding_verified"
		}
	}

	now := clock().Unix()
	s.UpdatedAt = now
	if validateAccount(account, now) != nil {
		s.Issues = append(s.Issues, "account_expired_during_observation")
		guardChargedWatch(ctx, ci, nil, all, live, s, o)
		return fmt.Errorf("account observation is stale")
	}

	addWatchObservation(s, account, now)
	return watchAttentionError(s)
}

func addWatchObservation(s *watchState, a *nexusphp.IloliRetentionSnapshot, now int64) {
	ids := []string{}
	allIDs := []string{}
	s.AllSettled = len(s.Tasks) > 0
	for id, w := range s.Tasks {
		if !w.ProtectionOK || (!w.Complete && !w.Paused) {
			s.AllSettled = false
		}
		// A guard can discover completion after the account was sampled. Until
		// the next client snapshot records that completion, no account counters
		// qualify as post-completion evidence for this task.
		if w.ProtectionOK && w.Complete && w.CompletedAt > 0 && a.ObservedAt >= w.CompletedAt && w.SiteSeeding && w.TrackerOK && w.TrackerOKAt >= w.CompletedAt && w.TrackerOKAt >= w.ObservedAt && w.TrackerOKAt > 0 && now-w.TrackerOKAt <= 3600 && now-w.SiteObservedAt <= 300 {
			allIDs = append(allIDs, id)
			if w.Fast {
				ids = append(ids, id)
			}
		}
	}
	if len(ids) < 2 && len(allIDs) != len(s.Tasks) {
		return
	}
	if len(allIDs) == 0 || a.FeaturedCount < len(allIDs) {
		return
	}
	slices.Sort(ids)
	slices.Sort(allIDs)
	current := watchObservation{AccountAt: a.ObservedAt, AllIDs: allIDs, At: now, IDs: ids, Points: a.SeedingPoints, Rate: a.PointsPerHour, FeaturedCount: a.FeaturedCount, FeaturedBytes: a.FeaturedSizeBytes}
	for _, before := range s.Observations {
		common := 0
		for _, id := range ids {
			if slices.Contains(before.IDs, id) {
				common++
			}
		}
		if len(allIDs) == len(s.Tasks) && len(before.AllIDs) == len(s.Tasks) && slices.Equal(before.AllIDs, allIDs) && a.ObservedAt-before.At >= 1800 && a.SeedingPoints > before.Points {
			s.FullPassed = true
		}
		if common >= 2 && a.ObservedAt-before.At >= 1800 && a.SeedingPoints > before.Points {
			if !s.FastPassed {
				s.FastPassedAt = now
			}
			s.FastPassed = true
		}
	}
	s.Observations = append(s.Observations, current)
	if len(s.Observations) > 128 {
		s.Observations = s.Observations[len(s.Observations)-128:]
	}
}

func watchClientBinding(ci client.Client) (string, error) {
	cfg := ci.GetClientConfig()
	if cfg == nil {
		return "", fmt.Errorf("client identity unavailable")
	}
	u, err := url.Parse(cfg.Url)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("client endpoint unavailable")
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	sum := sha256.Sum256([]byte(cfg.Type + "\x00" + u.String() + "\x00" + cfg.Username))
	return hex.EncodeToString(sum[:]), nil
}

func watchAttentionError(s *watchState) error {
	for _, issue := range s.Issues {
		if strings.Contains(issue, "protection_or_identity_unverified") || strings.Contains(issue, "pause_unverified") || strings.Contains(issue, "free_deadline_unknown") || strings.Contains(issue, "no_progress_for_one_hour") || strings.Contains(issue, "charged_budget_unsafe") || strings.Contains(issue, "charged_policy_missing") {
			return fmt.Errorf("observation requires attention; see safe issues in report")
		}
	}
	for _, n := range s.Failures {
		if n >= 3 {
			return fmt.Errorf("data source failed in three consecutive observations")
		}
	}
	for _, detail := range s.ErrorDetails {
		if strings.Contains(detail, "category=login_required") || strings.Contains(detail, "HTTP=401 ") || strings.Contains(detail, "HTTP=403 ") || strings.Contains(detail, "phase=candidate_parse") || strings.Contains(detail, "phase=snapshot_parse") || strings.Contains(detail, "phase=target_parse") || strings.Contains(detail, "phase=target_deduplicate") {
			return fmt.Errorf("site authentication or parsing evidence requires attention")
		}
	}
	return nil
}
