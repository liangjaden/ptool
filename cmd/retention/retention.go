// Package retention runs a bounded, additive Iloli seeding-points pilot.
package retention

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/spf13/cobra"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

const gib int64 = 1 << 30

type options struct {
	Apply, StatusOnly, JSON, FastValidation          bool
	Catalog, VerifyMetadata                          bool
	AllowCharged                                     bool
	CandidateID, ExpectedInfoHash                    string
	ExpectedSize                                     int64
	ExpectedCharged                                  *bool
	FreeDeadlineNotBefore                            int64
	MinFreeRemaining                                 time.Duration
	PoolSize, MinSize, MaxSize                       int64
	MinSeeders, MaxSeeders                           int64
	ChargedBudget, DownloadReserve, UnpostedDownload int64
	MaxAdd, MaxDownloading, Pages                    int
	TargetPoints, RatioFloor                         float64
}

func defaultOptions() options {
	return options{PoolSize: 128 * gib, MinSize: 2 * gib, MaxSize: 27 * gib, MinSeeders: 1, MaxSeeders: 5, MinFreeRemaining: 24 * time.Hour, MaxAdd: 2, MaxDownloading: 2, Pages: 3, TargetPoints: 100, RatioFloor: 15, DownloadReserve: 100 * gib, UnpostedDownload: -1}
}

func (o options) validate() error {
	if o.MinSeeders < 1 || o.MaxSeeders > 5 || o.MinSeeders > o.MaxSeeders {
		return fmt.Errorf("min-seeders and max-seeders must define an ordered range between 1 and 5")
	}
	if o.FastValidation && (o.MinSeeders != 1 || o.MaxSeeders != 5) {
		return fmt.Errorf("ordinary seeder bounds do not apply to fast validation, which uses 3-20 seeders")
	}
	if o.MinFreeRemaining < 24*time.Hour {
		return fmt.Errorf("min-free-remaining cannot be less than 24h")
	}
	if o.CandidateID != "" {
		n, err := strconv.ParseInt(o.CandidateID, 10, 64)
		if err != nil || n <= 0 || strconv.FormatInt(n, 10) != o.CandidateID {
			return fmt.Errorf("candidate-id must be a canonical positive numeric ID")
		}
	}
	if o.Catalog && (o.Apply || o.StatusOnly) {
		return fmt.Errorf("catalog is read-only and cannot combine with apply or status-only")
	}
	if o.VerifyMetadata && (!o.Catalog || o.CandidateID == "") {
		return fmt.Errorf("verify-metadata requires catalog and one candidate-id")
	}
	if o.ExpectedInfoHash != "" || o.ExpectedSize != 0 {
		hash, err := hex.DecodeString(o.ExpectedInfoHash)
		if !o.Apply || o.CandidateID == "" || err != nil || len(hash) != 20 || o.ExpectedSize <= 0 {
			return fmt.Errorf("expected-info-hash and expected-size-bytes require apply, candidate-id, a v1 hash and a positive full size")
		}
	}
	if o.ExpectedCharged != nil && (!o.Apply || o.ExpectedInfoHash == "" || o.ExpectedSize <= 0) {
		return fmt.Errorf("expected-charged requires an apply bound to expected-info-hash and expected-size-bytes")
	}
	if o.FreeDeadlineNotBefore < 0 || (o.FreeDeadlineNotBefore > 0 && (o.ExpectedCharged == nil || *o.ExpectedCharged)) {
		return fmt.Errorf("free-deadline-not-before requires an identity-bound apply with expected-charged=false")
	}
	minSize, maxSize, maxAdd, maxDownloading := int64(2*gib), int64(27*gib), 2, 2
	if o.FastValidation {
		minSize, maxSize, maxAdd, maxDownloading = gib, 8*gib, 4, 6
	}
	if o.PoolSize <= 0 || o.PoolSize > 128*gib || o.MinSize < minSize || o.MaxSize > maxSize || o.MinSize > o.MaxSize {
		return fmt.Errorf("pilot requires a positive pool at most 128GiB and profile size limits %d-%dGiB", minSize/gib, maxSize/gib)
	}
	if o.MaxAdd < 1 || o.MaxAdd > maxAdd || o.MaxDownloading < 1 || o.MaxDownloading > maxDownloading || o.Pages < 1 || o.Pages > 5 {
		return fmt.Errorf("profile permits at most %d additions, %d incomplete Iloli tasks and 1-5 candidate pages", maxAdd, maxDownloading)
	}
	if math.IsNaN(o.TargetPoints) || math.IsInf(o.TargetPoints, 0) || o.TargetPoints <= 0 {
		return fmt.Errorf("target-points-per-hour must be finite and positive")
	}
	return o.validateChargedPolicy()
}

type iloliProvider interface {
	GetIloliRetentionSnapshot() (*nexusphp.IloliRetentionSnapshot, error)
	GetIloliRetentionCandidates(int) ([]*site.Torrent, error)
	GetIloliRetentionMetadata(string) ([]byte, error)
}

var _ iloliProvider = (*nexusphp.Site)(nil)

var command = &cobra.Command{Use: "retention {client} {site}", Short: "Preview or apply a protected Iloli seeding-points pilot.", Args: cobra.ExactArgs(2), RunE: run}
var cli = defaultOptions()
var poolText, minText, maxText string
var chargedBudgetText, chargedReserveText, chargedUnpostedText string
var dryRun bool
var expectedCharged bool
var lockWait time.Duration

func init() {
	f := command.Flags()
	f.BoolVar(&cli.Apply, "apply", false, "Explicitly add protected pilot torrents within the selected profile; default is preview")
	f.BoolVar(&cli.FastValidation, "fast-validation", false, "Use 1-8GiB samples with 3-20 seeders, up to four additions and six incomplete tasks")
	f.BoolVar(&cli.AllowCharged, "allow-charged", false, "Explicitly permit ordinary counted downloads within a conservative, bounded ratio policy")
	f.StringVar(&chargedBudgetText, "charged-budget", "", "Explicit cumulative full-size charged-task cap, at most 32GiB; required with --allow-charged")
	f.StringVar(&chargedReserveText, "download-reserve", "100GiB", "Ratio credit reserved for real future downloads, at least 100GiB")
	f.StringVar(&chargedUnpostedText, "unposted-download", "", "Explicit conservative guard for unposted charged downloads; unknown is refused with --allow-charged")
	f.Float64Var(&cli.RatioFloor, "ratio-floor", 15, "Strict projected ratio floor for charged admissions, at least 15")
	f.BoolVar(&dryRun, "dry-run", false, "Explicit preview; cannot be combined with --apply")
	f.BoolVar(&cli.StatusOnly, "status-only", false, "Read account and pool status without candidate or metadata requests")
	f.BoolVar(&cli.Catalog, "catalog", false, "Read all independently eligible candidates within bounded listing pages; not a jointly reserved batch")
	f.BoolVar(&cli.VerifyMetadata, "verify-metadata", false, "Read and verify metadata for one catalog candidate; requires --catalog --candidate-id")
	f.StringVar(&cli.CandidateID, "candidate-id", "", "Restrict preview, catalog or apply to this exact numeric ID; never substitute another candidate")
	f.StringVar(&cli.ExpectedInfoHash, "expected-info-hash", "", "Bind one apply to a previously verified v1 hash; requires --expected-size-bytes and --candidate-id")
	f.Int64Var(&cli.ExpectedSize, "expected-size-bytes", 0, "Bind one apply to a previously verified complete size in bytes")
	f.BoolVar(&expectedCharged, "expected-charged", false, "Bind one apply to the expected counted-download state; explicit false also binds")
	f.Int64Var(&cli.FreeDeadlineNotBefore, "free-deadline-not-before", 0, "Require the fresh free deadline to be no earlier than this Unix time; requires identity-bound --expected-charged=false")
	f.DurationVar(&cli.MinFreeRemaining, "min-free-remaining", 24*time.Hour, "Minimum evidenced free time remaining, at least 24h; values above 24h require an explicit deadline")
	f.BoolVar(&cli.JSON, "json", false, "Print a report containing IDs and measurements, without titles or tracker URLs")
	f.StringVar(&poolText, "pool-size", "128GiB", "Maximum additional protected pilot pool (at most 128GiB)")
	f.StringVar(&minText, "min-size", "2GiB", "Minimum size (default 2GiB, or 1GiB with --fast-validation)")
	f.StringVar(&maxText, "max-size", "27GiB", "Maximum size (default 27GiB, or 8GiB with --fast-validation)")
	f.IntVar(&cli.MaxAdd, "max-add", 2, "Maximum additions (profile limit: two, or four for fast validation)")
	f.IntVar(&cli.MaxDownloading, "max-downloading", 2, "Maximum incomplete Iloli tasks including paused tasks (profile limit: two, or six for fast validation)")
	f.Int64Var(&cli.MinSeeders, "min-seeders", 1, "Minimum current seeders for ordinary retention (1-5); cannot combine with --fast-validation")
	f.Int64Var(&cli.MaxSeeders, "max-seeders", 5, "Maximum current seeders for ordinary retention (1-5); cannot combine with --fast-validation")
	f.IntVar(&cli.Pages, "max-pages", 3, "Maximum candidate pages to inspect (1-5)")
	f.Float64Var(&cli.TargetPoints, "target-points-per-hour", 100, "Stop additions when reported base seeding points reach this hourly rate")
	f.DurationVar(&lockWait, "lock-wait", 0, "Maximum wait for the shared client lock (e.g. 5m)")
	cmd.RootCmd.AddCommand(command)
}

func run(c *cobra.Command, args []string) error {
	if cli.FastValidation && c.Flags().Changed("min-seeders") {
		return fmt.Errorf("--min-seeders cannot be combined with --fast-validation; fast validation uses 3-20 seeders")
	}
	if cli.FastValidation && c.Flags().Changed("max-seeders") {
		return fmt.Errorf("--max-seeders cannot be combined with --fast-validation; fast validation uses 3-20 seeders")
	}
	if cli.Apply && dryRun {
		return fmt.Errorf("--apply and --dry-run cannot be combined")
	}
	if lockWait < 0 {
		return fmt.Errorf("lock-wait must not be negative")
	}
	o := cli
	if c.Flags().Changed("expected-charged") {
		value := expectedCharged
		o.ExpectedCharged = &value
	}
	for _, item := range []struct {
		text string
		dest *int64
	}{{poolText, &o.PoolSize}, {minText, &o.MinSize}, {maxText, &o.MaxSize}} {
		n, err := util.RAMInBytes(item.text)
		if err != nil {
			return fmt.Errorf("invalid pilot size")
		}
		*item.dest = n
	}
	for _, item := range []struct {
		text string
		dest *int64
	}{{chargedBudgetText, &o.ChargedBudget}, {chargedReserveText, &o.DownloadReserve}, {chargedUnpostedText, &o.UnpostedDownload}} {
		if item.text == "" {
			continue
		}
		n, err := util.RAMInBytes(item.text)
		if err != nil {
			return fmt.Errorf("invalid charged policy size")
		}
		*item.dest = n
	}
	if o.FastValidation {
		if !c.Flags().Changed("min-size") {
			o.MinSize = gib
		}
		if !c.Flags().Changed("max-size") {
			o.MaxSize = 8 * gib
		}
		if !c.Flags().Changed("max-add") {
			o.MaxAdd = 4
		}
		if !c.Flags().Changed("max-downloading") {
			o.MaxDownloading = 6
		}
	}
	if err := o.validate(); err != nil {
		return err
	}
	ci, err := client.CreateClient(args[0])
	if err != nil {
		return fmt.Errorf("client initialization failed")
	}
	if ci.GetClientConfig() == nil || ci.GetClientConfig().Type != "qbittorrent" {
		return fmt.Errorf("retention requires qBittorrent")
	}
	si, err := site.CreateSite(args[1])
	if err != nil {
		return fmt.Errorf("site initialization failed")
	}
	if si.GetName() != "ilolicon" {
		return fmt.Errorf("retention pilot supports only the ilolicon account")
	}
	if contextual, ok := si.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(c.Context())
	}
	provider, ok := si.(iloliProvider)
	if !ok {
		return fmt.Errorf("Iloli retention adapter unavailable")
	}
	if retentionClientLockRequired(o) {
		name := fmt.Sprintf(config.CLIENT_LOCK_FILE, ci.GetName())
		lock, err := config.LockConfigDirFile(name)
		if errors.Is(err, config.ErrLockBusy) && lockWait > 0 {
			ctx, cancel := context.WithTimeout(c.Context(), lockWait)
			defer cancel()
			lock, err = config.LockConfigDirFileContext(ctx, name, time.Second)
		}
		if err != nil {
			return reportRetentionLockFailure(c.OutOrStdout(), o)
		}
		defer lock.Unlock()
	}
	r, err := execute(c.Context(), ci, si, provider, o)
	if printErr := printReport(c.OutOrStdout(), r, o.JSON); printErr != nil {
		return printErr
	}
	return err
}

// Catalogs are point-in-time read-only plans. They confer no submission
// authority, so a slow planning fetch must not hold the shared mutation lock.
// run validates incompatible options before using this decision. Ordinary
// preview and apply retain their existing shared-lock behavior.
func retentionClientLockRequired(o options) bool {
	return !o.StatusOnly && !o.Catalog
}

// This failure occurs before execute and therefore before any AddTorrent call.
// Emit a fixed machine-readable hold without the underlying lock path/error.
func reportRetentionLockFailure(w io.Writer, o options) error {
	r := report{Mode: "preview", Hold: "shared client lock unavailable", Candidates: []candidateReport{}, Rejected: map[string]int{}}
	if o.Apply {
		r.Mode = "apply"
	} else if o.Catalog {
		r.Mode = "catalog"
	}
	if err := printReport(w, r, o.JSON); err != nil {
		return err
	}
	return errors.New(r.Hold)
}

type candidateReport struct {
	Seeders              int64   `json:"seeders"`
	DiscountEndTime      int64   `json:"discount_end_time"`
	CompletionPriority   float64 `json:"completion_priority_proxy,omitempty"`
	ID                   string  `json:"id"`
	Size                 int64   `json:"size_bytes"`
	InfoHash             string  `json:"info_hash,omitempty"`
	AgeWeeks             float64 `json:"age_weeks"`
	FormulaAContribution float64 `json:"formula_a_contribution"`
	EstimatedPoints      float64 `json:"estimated_marginal_points_per_hour"`
	MetadataVerified     bool    `json:"metadata_verified"`
	Added                bool    `json:"added"`
	Charged              bool    `json:"charged"`
}

type report struct {
	ChargedPolicy                chargedBudgetReport `json:"charged_policy"`
	Profile                      string              `json:"profile"`
	Mode                         string              `json:"mode"`
	CandidateScope               string              `json:"candidate_scope,omitempty"`
	ObservedAt                   int64               `json:"observed_at"`
	PointsPerHour                float64             `json:"base_points_per_hour"`
	MagicPerHour                 float64             `json:"magic_per_hour"`
	Rank                         string              `json:"rank"`
	JoinedAt                     int64               `json:"joined_at"`
	UploadedBytes                int64               `json:"uploaded_bytes"`
	DownloadedBytes              int64               `json:"downloaded_bytes"`
	SeedingPoints                float64             `json:"cumulative_seeding_points"`
	FeaturedCount                int                 `json:"featured_seed_count"`
	FeaturedBytes                int64               `json:"featured_seed_bytes"`
	FeaturedA                    float64             `json:"featured_a"`
	FormulaE                     float64             `json:"formula_e"`
	FormulaD                     float64             `json:"formula_d"`
	Wallet                       float64             `json:"magic_wallet"`
	AccountAgeWeeks              float64             `json:"account_age_weeks"`
	RequiredAgeWeeks             float64             `json:"retention_required_age_weeks"`
	RetentionPointsRequired      float64             `json:"retention_cumulative_points_required"`
	RetentionPointsRemaining     float64             `json:"retention_cumulative_points_remaining"`
	RetentionDownloadedRequired  int64               `json:"retention_downloaded_required_bytes"`
	RetentionDownloadedRemaining int64               `json:"retention_downloaded_remaining_bytes"`
	EstimatedPointsDays          *float64            `json:"estimated_points_days_at_reported_rate"`
	Ratio                        *float64            `json:"displayed_traffic_ratio"`
	BudgetRatio                  float64             `json:"download_budget_ratio_buffer"`
	AdditionalDownloadBudget     int64               `json:"additional_charged_download_budget_estimate_bytes"`
	RoundedEstimates             bool                `json:"estimates_use_rounded_site_values"`
	TargetPoints                 float64             `json:"target_base_points_per_hour"`
	IloliCount                   int                 `json:"iloli_local_count"`
	IloliBytes                   int64               `json:"iloli_reserved_bytes"`
	PilotCount                   int                 `json:"pilot_count"`
	PilotBytes                   int64               `json:"pilot_reserved_bytes"`
	Downloading                  int                 `json:"iloli_incomplete_count"`
	Available                    int64               `json:"available_after_unfinished_and_reserve_bytes"`
	Reserve                      int64               `json:"disk_reserve_bytes"`
	Hold                         string              `json:"hold,omitempty"`
	Rejected                     map[string]int      `json:"rejected"`
	Candidates                   []candidateReport   `json:"candidates"`
}

type snapshot struct {
	Account                                           *nexusphp.IloliRetentionSnapshot
	Client                                            *client.Status
	Torrents                                          []*client.Torrent
	Now                                               int64
	Quota, Reserve, Available, IloliBytes, PilotBytes int64
	IloliCount, PilotCount, Downloading               int
}

func isIloli(t *client.Torrent) bool {
	return t != nil && slices.Contains(t.Tags, client.GenerateTorrentTagFromSite("ilolicon"))
}

func addSize(total, n int64) (int64, error) {
	if n < 0 || total > math.MaxInt64-n {
		return 0, fmt.Errorf("invalid or overflowing client size")
	}
	return total + n, nil
}

func readSnapshot(ci client.Client, si site.Site, p iloliProvider) (snapshot, error) {
	s := snapshot{Now: time.Now().Unix()}
	if ci.GetClientConfig() == nil || si.GetSiteConfig() == nil {
		return s, fmt.Errorf("missing client or site configuration")
	}
	s.Quota = si.GetSiteConfig().BrushMaxDiskSizeValue
	if s.Quota <= 0 {
		return s, fmt.Errorf("a positive brushMaxDiskSize is required for this pilot")
	}
	s.Reserve = max(50*gib, ci.GetClientConfig().BrushMinDiskSpaceValue)
	var err error
	si.PurgeCache()
	s.Account, err = p.GetIloliRetentionSnapshot()
	if err != nil || s.Account == nil {
		if detail := nexusphp.IloliRetentionSafeError(err); detail != "" {
			return s, fmt.Errorf("Iloli account evidence unavailable: %s", detail)
		}
		return s, fmt.Errorf("Iloli account evidence unavailable")
	}
	s.Now = time.Now().Unix()
	if err = validateAccount(s.Account, s.Now); err != nil {
		return s, err
	}
	ci.PurgeCache()
	s.Client, err = ci.GetStatus()
	if err != nil || s.Client == nil || s.Client.FreeSpaceOnDisk < 0 || s.Client.UnfinishedSize < 0 {
		return s, fmt.Errorf("client space evidence unavailable")
	}
	s.Torrents, err = ci.GetTorrents("", "", true)
	if err != nil {
		return s, fmt.Errorf("complete client torrent snapshot unavailable")
	}
	var unfinished int64
	for _, t := range s.Torrents {
		if t == nil || t.Size <= 0 || t.SizeCompleted < 0 || t.SizeCompleted > t.Size || t.SizeTotal < t.Size {
			return s, fmt.Errorf("client contains unknown or inconsistent torrent sizes")
		}
		unfinished, err = addSize(unfinished, t.Size-t.SizeCompleted)
		if err != nil {
			return s, err
		}
		if !isIloli(t) {
			continue
		}
		s.IloliCount++
		s.IloliBytes, err = addSize(s.IloliBytes, t.SizeTotal)
		if err != nil {
			return s, err
		}
		if !t.IsComplete() {
			s.Downloading++
		}
		if slices.Contains(t.Tags, client.RetentionTag) {
			s.PilotCount++
			s.PilotBytes, err = addSize(s.PilotBytes, t.SizeTotal)
			if err != nil {
				return s, err
			}
			if t.Size != t.SizeTotal || !slices.Contains(t.Tags, config.TORRENT_NODEL_TAG) {
				return s, fmt.Errorf("existing retention pool has unverified full-size protection")
			}
		}
	}
	unfinished = max(unfinished, s.Client.UnfinishedSize)
	if unfinished < s.Client.FreeSpaceOnDisk && s.Reserve < s.Client.FreeSpaceOnDisk-unfinished {
		s.Available = s.Client.FreeSpaceOnDisk - unfinished - s.Reserve
	}
	return s, nil
}

func validateAccount(a *nexusphp.IloliRetentionSnapshot, now int64) error {
	if a.ObservedAt <= 0 || a.ObservedAt > now+60 || now-a.ObservedAt > 300 || a.JoinedAt <= 0 || a.JoinedAt > now || a.UploadedBytes < 0 || a.DownloadedBytes < 0 || a.FeaturedCount < 0 || a.FeaturedSizeBytes < 0 {
		return fmt.Errorf("Iloli account evidence is stale or incomplete")
	}
	for _, v := range []float64{a.Wallet, a.SeedingPoints, a.PointsPerHour, a.MagicPerHour, a.FeaturedA, a.FormulaE, a.FormulaD} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("Iloli account numeric evidence is invalid")
		}
	}
	if a.FormulaE <= 0 || a.FormulaD <= 0 {
		return fmt.Errorf("Iloli points formula evidence unavailable")
	}
	return nil
}

func updateReport(r *report, s snapshot, o options) {
	r.ChargedPolicy = chargedPolicyStatus(s, o)
	r.Profile = "points"
	if o.FastValidation {
		r.Profile = "fast-validation"
	}
	r.ObservedAt = s.Now
	r.TargetPoints = o.TargetPoints
	r.IloliCount = s.IloliCount
	r.IloliBytes = s.IloliBytes
	r.PilotCount = s.PilotCount
	r.PilotBytes = s.PilotBytes
	r.Downloading = s.Downloading
	r.Available = s.Available
	r.Reserve = s.Reserve
	if s.Account != nil {
		r.PointsPerHour = s.Account.PointsPerHour
		r.MagicPerHour = s.Account.MagicPerHour
		r.Rank = s.Account.Rank
		r.JoinedAt = s.Account.JoinedAt
		r.UploadedBytes = s.Account.UploadedBytes
		r.DownloadedBytes = s.Account.DownloadedBytes
		r.SeedingPoints = s.Account.SeedingPoints
		r.FeaturedCount = s.Account.FeaturedCount
		r.FeaturedBytes = s.Account.FeaturedSizeBytes
		r.FeaturedA = s.Account.FeaturedA
		r.FormulaE = s.Account.FormulaE
		r.FormulaD = s.Account.FormulaD
		r.Wallet = s.Account.Wallet
		r.AccountAgeWeeks = max(0, float64(s.Now-s.Account.JoinedAt)/(7*86400))
		r.RequiredAgeWeeks = 40
		r.RetentionPointsRequired = 1011000
		r.RetentionPointsRemaining = max(0, r.RetentionPointsRequired-s.Account.SeedingPoints)
		r.RetentionDownloadedRequired = 750 * gib
		r.RetentionDownloadedRemaining = max(int64(0), r.RetentionDownloadedRequired-s.Account.DownloadedBytes)
		r.EstimatedPointsDays = nil
		if s.Account.PointsPerHour > 0 {
			days := r.RetentionPointsRemaining / s.Account.PointsPerHour / 24
			r.EstimatedPointsDays = &days
		}
		r.Ratio = nil
		if s.Account.DownloadedBytes > 0 {
			ratio := float64(s.Account.UploadedBytes) / float64(s.Account.DownloadedBytes)
			r.Ratio = &ratio
		}
		r.BudgetRatio = 3.5
		r.AdditionalDownloadBudget = int64(max(0, math.Floor(float64(s.Account.UploadedBytes)/r.BudgetRatio-float64(s.Account.DownloadedBytes))))
		r.RoundedEstimates = true
	}
}

func holdReason(s snapshot, o options) string {
	if s.Client.NoAdd {
		return "client NoAdd is enabled"
	}
	if s.Account.PointsPerHour >= o.TargetPoints {
		return "reported base seeding-points target reached"
	}
	if s.Downloading >= o.MaxDownloading {
		return "incomplete Iloli task limit reached"
	}
	if s.PilotBytes >= o.PoolSize {
		return "protected pilot pool budget reached"
	}
	if s.IloliBytes >= s.Quota {
		return "Iloli total size quota reached"
	}
	if s.Available < o.MinSize {
		return "insufficient confirmed disk space"
	}
	return ""
}

func safeID(t *site.Torrent) string {
	if t == nil {
		return ""
	}
	id := t.ID()
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return ""
	}
	return id
}

func candidateReason(t *site.Torrent, s snapshot, o options) string {
	if safeID(t) == "" {
		return "invalid_id"
	}
	if !t.HasTag("精选") {
		return "not_explicitly_featured"
	}
	if !t.HasTag("iloli-category:405") {
		return "unverified_animation_category"
	}
	for _, tag := range t.Tags {
		z := strings.ToLower(strings.ReplaceAll(tag, " ", ""))
		if strings.Contains(z, "r18") || strings.Contains(z, "r-18") || strings.Contains(z, "18禁") || strings.Contains(z, "成人") || strings.Contains(z, "里番") || z == "loli" {
			return "adult_tag"
		}
		if strings.Contains(z, "零魔") || strings.Contains(z, "分集") {
			return "ineligible_reward_tag"
		}
	}
	if t.Paid || t.Bought || t.HasHnR || t.Neutral || t.DownloadMultiplier < 0 || t.DownloadMultiplier > 1 || (!o.AllowCharged && t.DownloadMultiplier != 0) || t.UploadMultiplier <= 0 || math.IsNaN(t.DownloadMultiplier) || math.IsInf(t.DownloadMultiplier, 0) || math.IsNaN(t.UploadMultiplier) || math.IsInf(t.UploadMultiplier, 0) {
		return "price_hr_or_neutral"
	}
	if t.IsActive || t.IsCurrentActive {
		return "already_active"
	}
	minSeeders, maxSeeders := o.MinSeeders, o.MaxSeeders
	if o.FastValidation {
		minSeeders, maxSeeders = 3, 20
	}
	if t.Seeders < minSeeders || t.Seeders > maxSeeders {
		return "seeder_range"
	}
	if t.Time <= 0 || t.Time > s.Now+60 {
		return "unknown_age"
	}
	if t.DownloadMultiplier == 0 && t.DiscountEndTime < 0 {
		return "invalid_promotion_deadline"
	}
	if t.DownloadMultiplier == 0 && t.DiscountEndTime == 0 && o.MinFreeRemaining > 24*time.Hour {
		return "unknown_promotion_deadline"
	}
	if t.DownloadMultiplier == 0 && t.DiscountEndTime > 0 && float64(t.DiscountEndTime-s.Now) < o.MinFreeRemaining.Seconds() {
		return "short_promotion"
	}
	if t.Size < o.MinSize || t.Size > o.MaxSize {
		return "size_range"
	}
	if t.Size > s.Available {
		return "disk_budget"
	}
	if t.Size > o.PoolSize-s.PilotBytes {
		return "pilot_budget"
	}
	if t.Size > s.Quota-s.IloliBytes {
		return "site_quota"
	}
	if o.AllowCharged {
		if reason := chargedPolicyCandidateReason(t.Size, t.DownloadMultiplier > 0, s, o); reason != "" {
			return reason
		}
	}
	for _, old := range s.Torrents {
		if t.InfoHash != "" && strings.EqualFold(old.InfoHash, t.InfoHash) {
			return "duplicate_hash"
		}
		if isIloli(old) && old.Meta["id"] == util.ParseInt(t.ID()) {
			return "duplicate_id"
		}
	}
	return ""
}

// A repeated ID with differing admission evidence is never resolved by page order.
func currentCandidate(all []*site.Torrent, id string) *site.Torrent {
	var found *site.Torrent
	var minDeadline, maxDeadline int64
	for _, t := range all {
		if safeID(t) != id {
			continue
		}
		if found == nil {
			copy := *t
			found = &copy
			minDeadline, maxDeadline = t.DiscountEndTime, t.DiscountEndTime
			continue
		}
		if t.Size != found.Size || t.Seeders != found.Seeders || t.Time != found.Time || t.Paid != found.Paid || t.Bought != found.Bought || t.HasHnR != found.HasHnR || t.Neutral != found.Neutral || t.IsActive != found.IsActive || t.IsCurrentActive != found.IsCurrentActive || t.ActivityState != found.ActivityState || t.DownloadMultiplier != found.DownloadMultiplier || t.UploadMultiplier != found.UploadMultiplier || t.InfoHash != found.InfoHash || !sameTags(t.Tags, found.Tags) {
			return nil
		}
		if t.DiscountEndTime > 0 && found.DiscountEndTime > 0 {
			minDeadline = min(t.DiscountEndTime, minDeadline)
			maxDeadline = max(t.DiscountEndTime, maxDeadline)
			if maxDeadline-minDeadline > 120 {
				return nil
			}
			found.DiscountEndTime = minDeadline
		} else if t.DiscountEndTime != found.DiscountEndTime {
			return nil
		}
	}
	return found
}
func sameTags(a, b []string) bool {
	x := slices.Clone(a)
	y := slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

func rankCandidates(all []*site.Torrent, s snapshot, o options, rejected map[string]int) []candidateReport {
	var ranked []candidateReport
	seen := map[string]bool{}
	for _, t := range all {
		id := safeID(t)
		if id == "" {
			rejected["invalid_id"]++
			continue
		}
		if o.CandidateID != "" && id != o.CandidateID {
			continue
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		current := currentCandidate(all, id)
		if current == nil {
			rejected["conflicting_records"]++
			continue
		}
		if reason := candidateReason(current, s, o); reason != "" {
			rejected[reason]++
			continue
		}
		c, err := describeCandidate(s.Account, current)
		if err != nil {
			rejected["unknown_marginal"]++
			continue
		}
		if o.FastValidation {
			// A selection proxy, not a measured speed or completion ETA.
			c.CompletionPriority = math.Sqrt(float64(current.Seeders)) / (float64(current.Size) / float64(gib))
		}
		ranked = append(ranked, c)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if o.FastValidation && ranked[i].CompletionPriority != ranked[j].CompletionPriority {
			return ranked[i].CompletionPriority > ranked[j].CompletionPriority
		}
		if ranked[i].EstimatedPoints == ranked[j].EstimatedPoints {
			return ranked[i].ID < ranked[j].ID
		}
		return ranked[i].EstimatedPoints > ranked[j].EstimatedPoints
	})
	return ranked
}

// A contribution assumes this new client completes, so its source count is N+1.
// It is a formula estimate and never substitutes for measured credited income.
func describeCandidate(a *nexusphp.IloliRetentionSnapshot, t *site.Torrent) (candidateReport, error) {
	m, err := nexusphp.EstimateIloliMarginal(a, t)
	if err != nil || math.IsNaN(m) || math.IsInf(m, 0) || m <= 0 {
		return candidateReport{}, fmt.Errorf("unknown marginal contribution")
	}
	age := float64(a.ObservedAt-t.Time) / (7 * 86400)
	g, err := nexusphp.IloliSeedAgeFactor(age)
	if err != nil {
		return candidateReport{}, err
	}
	f, err := nexusphp.IloliSeedSizeFactor(float64(t.Size) / float64(gib))
	if err != nil {
		return candidateReport{}, err
	}
	h, err := nexusphp.IloliSeederFactor(t.Seeders + 1)
	if err != nil {
		return candidateReport{}, err
	}
	return candidateReport{ID: safeID(t), Size: t.Size, EstimatedPoints: m, Seeders: t.Seeders,
		DiscountEndTime: t.DiscountEndTime, Charged: t.DownloadMultiplier > 0,
		AgeWeeks: age, FormulaAContribution: g * f * h}, nil
}

func readCandidates(p iloliProvider, o options) ([]*site.Torrent, error) {
	if o.AllowCharged {
		if filtered, ok := p.(interface {
			GetIloliRetentionBudgetedCandidatesWithSeederRange(int, int64, int64) ([]*site.Torrent, error)
		}); ok {
			return filtered.GetIloliRetentionBudgetedCandidatesWithSeederRange(o.Pages, o.MinSeeders, o.MaxSeeders)
		}
		if o.MaxSeeders != 5 {
			return nil, fmt.Errorf("budgeted seeder-range candidate adapter unavailable")
		}
		if filtered, ok := p.(interface {
			GetIloliRetentionBudgetedCandidatesWithMinSeeders(int, int64) ([]*site.Torrent, error)
		}); ok {
			return filtered.GetIloliRetentionBudgetedCandidatesWithMinSeeders(o.Pages, o.MinSeeders)
		}
		// A bounded scan sorted by source count can otherwise spend every page
		// on single-source rows. Never silently drop an explicit query floor.
		if o.MinSeeders != 1 {
			return nil, fmt.Errorf("budgeted minimum-seeders candidate adapter unavailable")
		}
		budgeted, ok := p.(interface {
			GetIloliRetentionBudgetedCandidates(int) ([]*site.Torrent, error)
		})
		if !ok {
			return nil, fmt.Errorf("budgeted candidate adapter unavailable")
		}
		return budgeted.GetIloliRetentionBudgetedCandidates(o.Pages)
	}
	if !o.FastValidation {
		if filtered, ok := p.(interface {
			GetIloliRetentionCandidatesWithSeederRange(int, int64, int64) ([]*site.Torrent, error)
		}); ok {
			return filtered.GetIloliRetentionCandidatesWithSeederRange(o.Pages, o.MinSeeders, o.MaxSeeders)
		}
		if o.MaxSeeders != 5 {
			return nil, fmt.Errorf("ordinary seeder-range candidate adapter unavailable")
		}
		return p.GetIloliRetentionCandidates(o.Pages)
	}
	fast, ok := p.(interface {
		GetIloliRetentionValidationCandidates(int) ([]*site.Torrent, error)
	})
	if !ok {
		return nil, fmt.Errorf("fast-validation candidate adapter unavailable")
	}
	return fast.GetIloliRetentionValidationCandidates(o.Pages)
}

func execute(ctx context.Context, ci client.Client, si site.Site, p iloliProvider, o options) (report, error) {
	r := report{Mode: "preview", Rejected: map[string]int{}, Candidates: []candidateReport{}}
	if o.Apply {
		r.Mode = "apply"
	}
	if o.StatusOnly {
		r.Mode = "status"
	}
	if o.Catalog {
		r.Mode = "catalog"
		r.CandidateScope = "individually_eligible"
		if o.VerifyMetadata {
			r.CandidateScope = "metadata_verified_plan_only"
		}
	}
	if err := o.validate(); err != nil {
		return r, err
	}
	if si.GetName() != "ilolicon" || ci.GetClientConfig() == nil || ci.GetClientConfig().Type != "qbittorrent" {
		return r, fmt.Errorf("retention pilot requires the ilolicon account and qBittorrent")
	}
	s, err := readSnapshot(ci, si, p)
	if err != nil {
		r.Hold = err.Error()
		return r, err
	}
	updateReport(&r, s, o)
	if o.StatusOnly {
		return r, nil
	}
	if reason := holdReason(s, o); reason != "" {
		r.Hold = reason
		return r, nil
	}
	all, err := readCandidates(p, o)
	if err != nil {
		r.Hold = "candidate pages unavailable"
		if detail := nexusphp.IloliRetentionSafeError(err); detail != "" {
			r.Hold += ": " + detail
		}
		return r, errors.New(r.Hold)
	}
	ranked := rankCandidates(all, s, o, r.Rejected)
	if o.Catalog {
		if o.VerifyMetadata && len(ranked) > 0 {
			return verifiedCatalog(ctx, ci, si, p, o, r, s, all, ranked[0])
		}
		r.Candidates = ranked
		if len(r.Candidates) == 0 {
			r.Hold = "no eligible candidates within pilot limits"
		}
		return r, nil
	}
	if !o.Apply {
		// Preview reserves whole listed sizes sequentially, and labels their
		// metadata as unverified; no .torrent or mutation request is made.
		for _, c := range ranked {
			if len(r.Candidates) >= o.MaxAdd || s.Downloading >= o.MaxDownloading {
				break
			}
			if c.Size > s.Available || c.Size > o.PoolSize-s.PilotBytes || c.Size > s.Quota-s.IloliBytes {
				r.Rejected["combined_budget"]++
				continue
			}
			if o.AllowCharged {
				if reason := chargedPolicyCandidateReason(c.Size, c.Charged, s, o); reason != "" {
					r.Rejected[reason]++
					continue
				}
			}
			r.Candidates = append(r.Candidates, c)
			s.Available -= c.Size
			s.PilotBytes += c.Size
			s.IloliBytes += c.Size
			s.Downloading++
			// Keep virtual full-size commitments visible to the same budget guard
			// used for real complete client snapshots.
			virtual := &client.Torrent{Size: c.Size, SizeTotal: c.Size, Tags: []string{client.GenerateTorrentTagFromSite("ilolicon"), client.RetentionTag, config.TORRENT_NODEL_TAG, config.PRIVATE_TAG}}
			if c.Charged {
				virtual.Tags = append(virtual.Tags, chargedRetentionTag)
				virtual.Meta = map[string]int64{"id": util.ParseInt(c.ID), chargedRetentionMeta: 1, chargedRetentionSizeMeta: c.Size}
			}
			s.Torrents = append(slices.Clone(s.Torrents), virtual)
		}
		r.ChargedPolicy = chargedPolicyStatus(s, o)
		if len(r.Candidates) == 0 {
			r.Hold = "no eligible candidates within pilot limits"
		}
		return r, nil
	}
	accepted := map[string]int64{}
	acceptedCharged := map[string]int64{}
	metadataAttempts := 0
	for _, c := range ranked {
		if len(r.Candidates) >= o.MaxAdd {
			break
		}
		if err := ctx.Err(); err != nil {
			return r, err
		}
		if metadataAttempts >= 6 {
			r.Hold = "bounded metadata attempt limit reached"
			break
		}
		listed := currentCandidate(all, c.ID)
		if listed == nil {
			r.Rejected["candidate_changed"]++
			continue
		}
		metadataAttempts++
		contents, err := p.GetIloliRetentionMetadata(c.ID)
		if err != nil {
			r.Hold = "candidate metadata unavailable"
			if detail := nexusphp.IloliRetentionSafeError(err); detail != "" {
				r.Hold += ": " + detail
			}
			return r, errors.New(r.Hold)
		}
		info, err := parsePrivateMetadata(contents)
		if err != nil || info == nil || !info.IsPrivate() || info.InfoHash == "" || info.Size <= 0 {
			r.Rejected["invalid_private_metadata"]++
			continue
		}
		if listed.InfoHash != "" && !strings.EqualFold(listed.InfoHash, info.InfoHash) {
			r.Rejected["metadata_hash_changed"]++
			continue
		}
		if o.ExpectedInfoHash != "" && (!strings.EqualFold(o.ExpectedInfoHash, info.InfoHash) || o.ExpectedSize != info.Size) {
			r.Rejected["expected_metadata_changed"]++
			continue
		}
		// Promotion, account data and all client reservations are read again
		// after metadata, immediately before this single submission.
		fresh, err := readCandidates(p, o)
		if err != nil {
			r.Hold = "candidate refresh unavailable"
			if detail := nexusphp.IloliRetentionSafeError(err); detail != "" {
				r.Hold += ": " + detail
			}
			return r, errors.New(r.Hold)
		}
		current := currentCandidate(fresh, c.ID)
		if current == nil {
			r.Rejected["candidate_changed"]++
			continue
		}
		s, err = readSnapshot(ci, si, p)
		if err != nil {
			r.Hold = err.Error()
			return r, err
		}
		updateReport(&r, s, o)
		if !acceptedVisible(s.Torrents, accepted) || !acceptedChargedVisible(s.Torrents, acceptedCharged) {
			r.Hold = "a prior addition is absent from the refreshed complete client snapshot"
			return r, errors.New(r.Hold)
		}
		if reason := holdReason(s, o); reason != "" {
			r.Hold = reason
			break
		}
		if current.InfoHash != "" && !strings.EqualFold(current.InfoHash, info.InfoHash) {
			r.Rejected["metadata_hash_changed"]++
			continue
		}
		exact := *current
		exact.Size = info.Size
		exact.IsSizeAccurate = true
		exact.InfoHash = info.InfoHash
		if reason := expectedCandidateReason(&exact, o); reason != "" {
			r.Rejected[reason]++
			continue
		}
		if reason := candidateReason(&exact, s, o); reason != "" {
			r.Rejected[reason]++
			continue
		}
		if ci.TorrentRootPathExists(info.ContentPath) {
			r.Rejected["existing_content_root"]++
			continue
		}
		created, err := describeCandidate(s.Account, &exact)
		if err != nil {
			r.Rejected["unknown_marginal"]++
			continue
		}
		option := &client.TorrentOption{Category: config.BRUSH_CAT, Tags: []string{client.GenerateTorrentTagFromSite("ilolicon"), client.RetentionTag, config.TORRENT_NODEL_TAG, config.PRIVATE_TAG}, DisableSeedingLimits: true, UploadSpeedLimit: si.GetSiteConfig().TorrentUploadSpeedLimitValue}
		meta := map[string]int64{"id": util.ParseInt(c.ID), "retention": 1}
		if current.DiscountEndTime > 0 {
			meta["rdcet"] = current.DiscountEndTime
		}
		if o.FastValidation {
			option.Tags = append(option.Tags, "_retention_fast")
			meta["retention_fast"] = 1
		}
		if exact.DownloadMultiplier > 0 {
			option.Tags = append(option.Tags, chargedRetentionTag)
			meta[chargedRetentionMeta] = 1
			meta[chargedRetentionSizeMeta] = info.Size
		}
		if err := ci.AddTorrent(contents, option, meta); err != nil {
			r.Hold = "client submission failed; stop to avoid repeated ambiguous additions"
			return r, errors.New(r.Hold)
		}
		created.InfoHash, created.CompletionPriority = info.InfoHash, c.CompletionPriority
		created.MetadataVerified, created.Added = true, true
		r.Candidates = append(r.Candidates, created)
		if err := verifyAddition(ctx, ci, info.InfoHash, info.Size, option); err != nil {
			r.Hold = "new torrent protection or full-size reservation not yet verified; stop this cycle"
			return r, errors.New(r.Hold)
		}
		accepted[info.InfoHash] = info.Size
		if created.Charged {
			acceptedCharged[info.InfoHash] = info.Size
		}
		// Reflect confirmed additions without substituting predicted rewards for
		// the latest site-reported rate. A fresh next iteration still rechecks
		// every whole-client reservation and accepted hash.
		s.IloliCount++
		s.PilotCount++
		s.IloliBytes += info.Size
		s.PilotBytes += info.Size
		s.Downloading++
		s.Available -= info.Size
		s.Torrents = append(slices.Clone(s.Torrents), &client.Torrent{InfoHash: info.InfoHash, Size: info.Size, SizeTotal: info.Size, Tags: slices.Clone(option.Tags), Meta: meta})
		updateReport(&r, s, o)
	}
	if len(r.Candidates) == 0 && r.Hold == "" {
		r.Hold = "no eligible candidates within pilot limits"
	}
	return r, nil
}

func expectedCandidateReason(t *site.Torrent, o options) string {
	if o.ExpectedCharged != nil && (t.DownloadMultiplier > 0) != *o.ExpectedCharged {
		return "expected_charged_state_changed"
	}
	if o.FreeDeadlineNotBefore > 0 && (t.DownloadMultiplier != 0 || t.DiscountEndTime < o.FreeDeadlineNotBefore) {
		return "expected_free_deadline_changed"
	}
	return ""
}

// Metadata catalogs are bounded to one explicit ID and have no submission path.
// The original exact-ID listing and account/client snapshot are a planning
// baseline, not a current admission promise. Metadata provides immutable private
// hash/full-size evidence. Account evidence must remain within its normal
// five-minute validity window, and promotion duration is checked at actual time.
// Apply independently refreshes the listing, account and every reservation
// immediately before submission; this read-only plan never grants admission.
func verifiedCatalog(ctx context.Context, ci client.Client, si site.Site, p iloliProvider, o options, r report, s snapshot, all []*site.Torrent, c candidateReport) (report, error) {
	if err := ctx.Err(); err != nil {
		return r, err
	}
	contents, err := p.GetIloliRetentionMetadata(c.ID)
	if err != nil {
		r.Hold = "candidate metadata unavailable"
		if detail := nexusphp.IloliRetentionSafeError(err); detail != "" {
			r.Hold += ": " + detail
		}
		return r, errors.New(r.Hold)
	}
	info, err := parsePrivateMetadata(contents)
	if err != nil || info == nil || !info.IsPrivate() || info.InfoHash == "" || info.Size <= 0 {
		r.Rejected["invalid_private_metadata"]++
		r.Hold = "no verified catalog candidate"
		return r, nil
	}
	listed := currentCandidate(all, c.ID)
	if listed == nil || (listed.InfoHash != "" && !strings.EqualFold(listed.InfoHash, info.InfoHash)) {
		r.Rejected["metadata_hash_changed"]++
		r.Hold = "no verified catalog candidate"
		return r, nil
	}
	current := listed
	// Keep report.ObservedAt at the initial snapshot time rather than relabeling
	// earlier account/client values as fresh. Promotion checks use actual time.
	s.Now = time.Now().Unix()
	if err := validateAccount(s.Account, s.Now); err != nil {
		r.Hold = err.Error()
		return r, err
	}
	if reason := holdReason(s, o); reason != "" {
		r.Hold = reason
		return r, nil
	}
	if current.InfoHash != "" && !strings.EqualFold(current.InfoHash, info.InfoHash) {
		r.Rejected["metadata_hash_changed"]++
		r.Hold = "no verified catalog candidate"
		return r, nil
	}
	exact := *current
	exact.Size, exact.IsSizeAccurate, exact.InfoHash = info.Size, true, info.InfoHash
	if reason := candidateReason(&exact, s, o); reason != "" {
		r.Rejected[reason]++
		r.Hold = "no verified catalog candidate"
		return r, nil
	}
	if ci.TorrentRootPathExists(info.ContentPath) {
		r.Rejected["existing_content_root"]++
		r.Hold = "no verified catalog candidate"
		return r, nil
	}
	verified, err := describeCandidate(s.Account, &exact)
	if err != nil {
		r.Rejected["unknown_marginal"]++
		r.Hold = "no verified catalog candidate"
		return r, nil
	}
	verified.MetadataVerified, verified.InfoHash = true, info.InfoHash
	verified.CompletionPriority = c.CompletionPriority
	r.Candidates = []candidateReport{verified}
	return r, nil
}

// The shared metadata helper assumes a positive piece length. Validate the
// complete v1 layout first, so malformed or partial metadata fails closed.
func parsePrivateMetadata(contents []byte) (*torrentutil.TorrentMeta, error) {
	mi, err := metainfo.Load(bytes.NewReader(contents))
	if err != nil {
		return nil, fmt.Errorf("invalid torrent metadata")
	}
	info, err := mi.UnmarshalInfo()
	if err != nil || info.Private == nil || !*info.Private || info.PieceLength <= 0 || len(info.Pieces)%20 != 0 {
		return nil, fmt.Errorf("invalid private v1 metadata")
	}
	var size int64
	if len(info.Files) == 0 {
		size = info.Length
	} else {
		for _, file := range info.Files {
			size, err = addSize(size, file.Length)
			if err != nil {
				return nil, err
			}
		}
	}
	if size <= 0 || int64(len(info.Pieces)/20) != (size-1)/info.PieceLength+1 {
		return nil, fmt.Errorf("incomplete torrent piece metadata")
	}
	return torrentutil.FromMetaInfo(mi, &info)
}

func acceptedVisible(torrents []*client.Torrent, accepted map[string]int64) bool {
	for hash, size := range accepted {
		found := slices.ContainsFunc(torrents, func(t *client.Torrent) bool {
			return t != nil && strings.EqualFold(t.InfoHash, hash) && t.Size == size && t.SizeTotal == size &&
				slices.Contains(t.Tags, client.RetentionTag) && slices.Contains(t.Tags, config.TORRENT_NODEL_TAG) && isIloli(t)
		})
		if !found {
			return false
		}
	}
	return true
}

func verifyAddition(ctx context.Context, ci client.Client, hash string, size int64, o *client.TorrentOption) error {
	for attempt := 0; attempt < 10; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		t, err := client.ReadTorrentFresh(ci, hash)
		if err == nil && t != nil && t.Size == size && t.SizeTotal == size && t.Category == o.Category && t.SizeCompleted >= 0 && t.SizeCompleted <= size && t.SeedingLimits.Disabled() && slices.Contains(t.Tags, client.RetentionTag) && slices.Contains(t.Tags, config.TORRENT_NODEL_TAG) && slices.Contains(t.Tags, config.PRIVATE_TAG) && isIloli(t) && !slices.ContainsFunc(o.Tags, func(tag string) bool { return !slices.Contains(t.Tags, tag) }) && (!slices.Contains(o.Tags, chargedRetentionTag) || validChargedCommitment(t)) {
			return nil
		}
		if attempt < 9 {
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("new task not yet verified")
}

func printReport(w io.Writer, r report, jsonOutput bool) error {
	if jsonOutput {
		e := json.NewEncoder(w)
		e.SetIndent("", "  ")
		return e.Encode(r)
	}
	fmt.Fprintf(w, "Iloli retention %s: base %.2f/%.2f points/h; magic %.2f/h; local %d (%s); protected pilot %d (%s); incomplete %d; available %s after reserve %s\n", r.Mode, r.PointsPerHour, r.TargetPoints, r.MagicPerHour, r.IloliCount, util.BytesSize(float64(r.IloliBytes)), r.PilotCount, util.BytesSize(float64(r.PilotBytes)), r.Downloading, util.BytesSize(float64(r.Available)), util.BytesSize(float64(r.Reserve)))
	fmt.Fprintf(w, "Account: %s; age %.2f/%.0f weeks; cumulative seeding points %.2f/%.0f (remaining %.2f); magic wallet %.2f; uploaded/downloaded %s/%s; remaining download to 750GiB: %s\n", r.Rank, r.AccountAgeWeeks, r.RequiredAgeWeeks, r.SeedingPoints, r.RetentionPointsRequired, r.RetentionPointsRemaining, r.Wallet, util.BytesSize(float64(r.UploadedBytes)), util.BytesSize(float64(r.DownloadedBytes)), util.BytesSize(float64(r.RetentionDownloadedRemaining)))
	if r.EstimatedPointsDays != nil {
		fmt.Fprintf(w, "Estimated points completion at current reported base rate: %.1f days\n", *r.EstimatedPointsDays)
	}
	fmt.Fprintf(w, "Approximate additional charged-download budget at ratio %.2f: %s (rounded site counters; advisory only). The rate target is a stop threshold, not a promised result within the 128GiB pilot.\n", r.BudgetRatio, util.BytesSize(float64(r.AdditionalDownloadBudget)))
	if r.ChargedPolicy.AllowCharged {
		fmt.Fprintf(w, "Charged policy: strict ratio >%.2f; real-download reserve %s; unposted guard %s; permanent full-size commitments %s/%s; next charged size available %s; hold=%s\n", r.ChargedPolicy.RatioFloor, util.BytesSize(float64(r.ChargedPolicy.DownloadReserve)), util.BytesSize(float64(r.ChargedPolicy.UnpostedDownload)), util.BytesSize(float64(r.ChargedPolicy.Committed)), util.BytesSize(float64(r.ChargedPolicy.Budget)), util.BytesSize(float64(r.ChargedPolicy.Available)), r.ChargedPolicy.Hold)
	}
	for _, c := range r.Candidates {
		action := "Would add"
		if c.Added {
			action = "Added"
		}
		fmt.Fprintf(w, "%s ilolicon.%s: %s; estimated +%.2f base points/h; metadata_verified=%t\n", action, c.ID, util.BytesSize(float64(c.Size)), c.EstimatedPoints, c.MetadataVerified)
	}
	keys := make([]string, 0, len(r.Rejected))
	for k := range r.Rejected {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(w, "Rejected %s: %d\n", k, r.Rejected[k])
	}
	if r.Hold != "" {
		fmt.Fprintf(w, "Hold: %s\n", r.Hold)
	}
	return nil
}
