package assessment

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const GiB int64 = 1 << 30

const (
	PriorityCounted        = "counted"
	PriorityBonusBootstrap = "bonus-bootstrap"
)

// Options bound total retained contents. Site-specific defaults and safety
// limits come from the adapter, rather than from a particular site's rules.
type Options struct {
	Policy         site.AssessmentPolicy
	FreePoolSize   int64
	MaxDiskSize    int64
	TorrentMaxSize int64
	MaxTorrents    int
	MaxDownloading int
	MaxOpenHR      int
	MinRatio       float64
	DeadlineMargin int64
	Priority       string
}

func optionsFromPolicy(policy site.AssessmentPolicy) Options {
	return Options{Policy: policy, FreePoolSize: policy.FreePoolSize, MaxDiskSize: policy.MaxDiskSize,
		TorrentMaxSize: policy.MaxTorrentSize, MaxTorrents: policy.MaxTorrents,
		MaxDownloading: policy.MaxDownloading, MaxOpenHR: policy.MaxOpenHR, MinRatio: policy.MinRatio}
}

func (o Options) Validate() error {
	if err := o.Policy.Validate(); err != nil {
		return err
	}
	if o.FreePoolSize < 0 || (o.FreePoolSize > 0 && o.FreePoolSize < o.Policy.MinTorrentSize) ||
		o.MaxDiskSize < 0 || (o.MaxDiskSize > 0 && (o.MaxDiskSize < o.Policy.MinTorrentSize || o.MaxDiskSize < o.FreePoolSize)) ||
		o.TorrentMaxSize < o.Policy.MinTorrentSize || o.MaxTorrents < 1 || o.MaxDownloading < 1 ||
		o.MaxDownloading > o.Policy.MaxDownloading || o.MaxOpenHR < 0 ||
		(o.Policy.RequiresHnR && (o.MaxOpenHR < 1 || o.MaxOpenHR > o.Policy.MaxOpenHR)) ||
		o.MinRatio < o.Policy.MinRatio || math.IsNaN(o.MinRatio) || math.IsInf(o.MinRatio, 0) || o.DeadlineMargin < 0 ||
		(o.Priority != "" && o.Priority != PriorityCounted && o.Priority != PriorityBonusBootstrap) {
		return fmt.Errorf("invalid assessment limits for site policy")
	}
	return nil
}

type Pool struct {
	Size              int64
	FreeSize          int64
	FreeRemaining     int64 // free downloads can become charged before completion
	ChargedCommitted  int64
	ChargedRemaining  int64
	AssessmentEnd     int64 // cumulative counted-download commitment, including its observed baseline
	AccountEnd        int64 // cumulative account-download commitment, including its observed baseline
	UnanchoredCharged int64 // legacy commitments without a verified accounting baseline
	Count             int
	Downloading       int
	LocalOpenHR       int
	IDs               map[string]bool
}

func belongsToPool(t *client.Torrent, siteName string) bool {
	return poolOwnsTorrent(t, siteName, nil)
}

func poolOwnsTorrent(t *client.Torrent, siteName string, matcher func(string, string) bool) bool {
	if t == nil {
		return false
	}
	if t.Category == client.AssessmentCategoryPrefix+siteName {
		return true
	}
	// New ordinary tasks after graduation must not be adopted by subsequent
	// assessment maintenance. Explicit assessment provenance remains absolute.
	if slices.Contains(t.Tags, client.AssessmentGraduatedBrushTag) && !slices.Contains(t.Tags, client.AssessmentTag) {
		return false
	}
	if strings.HasPrefix(t.Category, client.AssessmentCategoryPrefix) {
		return false
	}
	// Cross-seed and the dedicated seeding pools have their own lifecycle. A
	// plain site tag remains a legacy assessment fallback for ordinary/manual
	// tasks, preserving historical protection semantics without adopting these
	// newer purpose-specific pools into assessment accounting.
	if t.Category == "_iyuu" || strings.HasPrefix(t.Category, config.OFFICIAL_SEEDING_CAT_PREFIX) ||
		strings.HasPrefix(t.Category, config.DYNAMIC_SEEDING_CAT_PREFIX) ||
		slices.Contains(t.Tags, client.SafeCrossSeedTag) || slices.Contains(t.Tags, client.OfficialPointTag) ||
		slices.Contains(t.Tags, client.DynamicOfficialTag) {
		return false
	}
	if source := t.GetSiteFromTag(); source != "" {
		return source == siteName
	}
	return matcher != nil && matcher(t.TrackerDomain, t.TrackerBaseDomain)
}

func InspectPool(torrents []*client.Torrent, siteName string, startsAt int64, policy site.AssessmentPolicy, matcher func(string, string) bool) Pool {
	p := Pool{IDs: map[string]bool{}}
	for _, t := range torrents {
		if !poolOwnsTorrent(t, siteName, matcher) {
			continue
		}
		p.Count++
		p.Size += max(int64(0), t.Size)
		remaining := max(int64(0), t.Size-t.SizeCompleted)
		if !t.IsComplete() {
			p.Downloading++ // includes paused/error/checking jobs: their obligation remains
		}
		// Client time is only an extra admission guard. It never authorizes deletion
		// or overrides the site's count of outstanding H&R obligations.
		// The Audiences admission adapter rejects H&R. Keep actual H&R
		// obligations and unverified imports, not every completed official task.
		verifiedFree := siteName == "audiences" && slices.Contains(t.Tags, "audiences-official") && !slices.Contains(t.Tags, "_hr")
		if policy.RequiresHnR && !verifiedFree && (!t.IsComplete() || (t.SeedingTime < policy.LocalHRSeedSeconds &&
			(t.Downloaded <= 0 || float64(t.Uploaded)/float64(t.Downloaded) <= policy.LocalHRRatio))) {
			p.LocalOpenHR++
		}
		if id := t.Meta["id"]; id > 0 {
			p.IDs[fmt.Sprint(id)] = true
		}
		if t.Meta["astart"] == startsAt && t.Meta["acharged"] == 1 {
			p.ChargedCommitted += max(int64(0), t.Size)
			p.ChargedRemaining += remaining
			p.AssessmentEnd = max(p.AssessmentEnd, t.Meta["aend"])
			p.AccountEnd = max(p.AccountEnd, t.Meta["dend"])
			if t.Meta["aend"] <= 0 || t.Meta["dend"] <= 0 {
				p.UnanchoredCharged += max(int64(0), t.Size)
			}
		} else {
			p.FreeSize += max(int64(0), t.Size)
			if t.Meta["astart"] == startsAt {
				// A free admission is not a permanent exemption. Reserve its
				// unfinished contents before spending credit on charged tasks.
				p.FreeRemaining += remaining
			} else {
				// Existing/manual tasks may have an unknown promotion: reserve their
				// remaining download as fully counted for account-ratio safety.
				p.ChargedRemaining += remaining
			}
		}
	}
	return p
}

// officialPoolSize counts completed content in the site-owned Audiences
// official pool. An in-flight task reserves space through InspectPool, but it
// does not satisfy the site's seeding commitment until it is complete. IYUU
// cross-seeds and other purpose-specific pools keep their own lifecycle and do
// not satisfy an official seeding commitment.
func officialPoolSize(s Snapshot) int64 {
	if s.SiteName != "audiences" {
		return 0
	}
	var size int64
	for _, t := range s.Torrents {
		if t == nil || t.Category != client.AssessmentCategoryPrefix+"audiences" ||
			!slices.Contains(t.Tags, "audiences-official") {
			continue
		}
		if !t.IsComplete() {
			continue
		}
		size += max(int64(0), t.Size)
	}
	return size
}

// officialPoolReservedSize includes completed and in-flight official tasks.
// It is a capacity diagnostic only. The completed pool remains authoritative
// for the 2 TiB commitment.
func officialPoolReservedSize(s Snapshot) int64 {
	if s.SiteName != "audiences" {
		return 0
	}
	var size int64
	for _, t := range s.Torrents {
		if t == nil || t.Category != client.AssessmentCategoryPrefix+"audiences" ||
			!slices.Contains(t.Tags, "audiences-official") {
			continue
		}
		size += max(int64(0), t.Size)
	}
	return size
}

func officialPoolNeedsRefill(s Snapshot, o Options) bool {
	return o.Policy.OfficialPoolTarget > 0 && officialPoolSize(s) < o.Policy.OfficialPoolTarget
}

type Snapshot struct {
	Safety         *safetyDecision
	Now            int64
	SiteName       string
	Assessment     *site.Assessment
	Account        *site.Status
	HnR            *site.AssessmentHnR
	Client         *client.Status
	Torrents       []*client.Torrent
	MatchesTracker func(string, string) bool `json:"-"`
	Timezone       string
}

type Plan struct {
	Reason          string
	Pool            Pool
	Candidates      []*site.Torrent
	AvailableSpace  int64
	ChargedBudget   int64
	PendingCharged  int64
	RemainingTarget int64
	OpenHR          int
}

func assessmentDownloadLimit(s Snapshot, o Options) int {
	limit := o.MaxDownloading
	if s.SiteName == "audiences" && limit == 4 {
		// Only compensate for inactive protected downloads, never for errors,
		// queued tasks or recent activity. All bytes stay reserved.
		for _, t := range s.Torrents {
			if t != nil && t.Category == "assessment-audiences" && slices.Contains(t.Tags, "audiences-official") && !t.IsComplete() && t.LowLevelState == "stalledDL" && t.DownloadSpeed == 0 && t.Atime > 0 && s.Now-max(t.Atime, t.ActivityTime) >= 15*60 {
				limit = min(6, limit+1)
			}
		}
	}
	return limit
}

// BuildPlan never mutates site/client data or frees space. The executor must
// verify exact .torrent sizes and real free space again before every addition.
func BuildPlan(s Snapshot, candidates []*site.Torrent, o Options, minDiskSpace int64) (*Plan, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if o.Priority == PriorityBonusBootstrap && s.SiteName != "nicept" {
		return nil, fmt.Errorf("bonus-bootstrap priority is only available for nicept")
	}
	if !s.Assessment.Valid() || s.Account == nil || s.Client == nil ||
		s.Account.UserUploaded < 0 || s.Account.UserDownloaded < 0 {
		return nil, fmt.Errorf("assessment, account and client snapshots must all be valid")
	}
	if o.Policy.RequiresHnR && (s.HnR == nil || s.HnR.Limit <= 2 || s.HnR.Inspecting < 0 || s.HnR.Unreached < 0) {
		return nil, fmt.Errorf("site H&R snapshot must be valid")
	}
	downloadRequired, downloaded, hasDownload, err := downloadRequirement(s.Assessment)
	if err != nil {
		return nil, err
	}
	for _, t := range s.Torrents {
		if poolOwnsTorrent(t, s.SiteName, s.MatchesTracker) && (t.Size <= 0 || t.SizeTotal <= 0 || t.Size > t.SizeTotal ||
			t.SizeCompleted < 0 || t.SizeCompleted > t.Size) {
			// qBittorrent can expose a task before its contents are available. Do
			// not mistake missing size/progress for released space or concurrency.
			return &Plan{Reason: "retained torrent size/progress is unavailable or invalid"}, nil
		}
	}
	p := &Plan{Pool: InspectPool(s.Torrents, s.SiteName, s.Assessment.StartsAt, o.Policy, s.MatchesTracker)}
	p.AvailableSpace = client.DownloadSpaceAvailable(s.Client, minDiskSpace)
	p.PendingCharged = p.Pool.FreeRemaining + max(p.Pool.ChargedRemaining,
		p.Pool.UnanchoredCharged+max(int64(0), p.Pool.AccountEnd-s.Account.UserDownloaded))
	p.ChargedBudget = max(int64(0), int64(float64(s.Account.UserUploaded)/o.MinRatio)-
		s.Account.UserDownloaded-p.PendingCharged)
	if hasDownload {
		projected := max(downloaded+p.Pool.UnanchoredCharged, p.Pool.AssessmentEnd)
		// Long-settled local completions are not proof of future site credit.
		// Retain every byte in PendingCharged for ratio safety; only expire
		// their optimistic goal coverage after 2h of completed retention.
		if s.SiteName == "nicept" {
			type interval struct{ lo, hi int64 }
			intervals := []interval{}
			for _, t := range s.Torrents {
				if !poolOwnsTorrent(t, s.SiteName, s.MatchesTracker) || t.Meta["astart"] != s.Assessment.StartsAt || t.Meta["acharged"] != 1 || !t.IsComplete() || t.Ctime <= 0 || s.Now < t.Ctime || s.Now-t.Ctime < 2*3600 {
					continue
				}
				// An unknown anchor cannot be reconciled safely. Do not expire it.
				end := t.Meta["aend"]
				if end <= 0 || t.Meta["dend"] <= 0 || t.Size <= 0 {
					continue
				}
				lo, hi := max(downloaded, end-t.Size), min(projected, end)
				if hi > lo {
					intervals = append(intervals, interval{lo, hi})
				}
			}
			sort.Slice(intervals, func(i, j int) bool { return intervals[i].lo < intervals[j].lo })
			var staleUncredited, lastEnd int64
			for _, in := range intervals {
				lo := max(in.lo, lastEnd)
				if in.hi > lo {
					staleUncredited += in.hi - lo
				}
				lastEnd = max(lastEnd, in.hi)
			}
			projected -= staleUncredited
		}
		p.RemainingTarget = max(int64(0), downloadRequired-projected)
	}
	// Sum the site's outstanding obligations and local jobs that may not yet have
	// crossed the 80% H&R trigger. Some overlap deliberately leaves extra margin.
	limit := assessmentDownloadLimit(s, o)
	if s.SiteName == "ubits" && !o.Policy.RequiresHnR && limit == 8 {
		for _, t := range s.Torrents {
			if poolOwnsTorrent(t, s.SiteName, s.MatchesTracker) && !t.IsComplete() && t.LowLevelState == "stalledDL" && t.Atime > 0 && s.Now-t.Atime >= 7200 && t.DownloadSpeed == 0 {
				limit = min(10, limit+1)
			}
		}
	}
	hrCapacity := limit
	if o.Policy.RequiresHnR {
		localNotTriggered := p.Pool.Downloading
		p.OpenHR = max(min(p.Pool.LocalOpenHR, o.MaxOpenHR),
			min(s.HnR.Inspecting, o.MaxOpenHR)+min(s.HnR.Unreached, o.MaxOpenHR)+min(localNotTriggered, o.MaxOpenHR))
		hrCapacity = min(o.MaxOpenHR, s.HnR.Limit-2) - p.OpenHR
	}
	seedHours, _, _ := s.Assessment.Requirement(site.AssessmentRequirementSeedHours)
	neededSeconds := math.Ceil(seedHours*3600) + float64(o.Policy.DeadlineBufferSeconds)
	margin := o.DeadlineMargin
	if neededSeconds > float64(s.Assessment.EndsAt-s.Now) {
		margin = max(margin, s.Assessment.EndsAt-s.Now)
	} else {
		margin = max(margin, int64(neededSeconds))
	}
	switch {
	case s.Assessment.HistoricalSnapshot && (s.SiteName == "hdhome" || s.SiteName == "ubits"):
		p.Reason = "live assessment data unavailable"
	case s.Assessment.Complete() && !officialPoolNeedsRefill(s, o):
		p.Reason = "assessment targets met; retain all torrents until explicitly released"
		if o.Policy.OfficialPoolTarget > 0 {
			p.Reason = "assessment targets met; official pool target reached; retain all torrents until explicitly released"
		}
	case s.Now < s.Assessment.StartsAt:
		p.Reason = "assessment has not started"
	case s.Now >= s.Assessment.EndsAt:
		p.Reason = "assessment deadline reached; retain existing obligations"
	case s.Assessment.EndsAt-s.Now <= margin:
		p.Reason = "too close to deadline to expand the seeding pool safely"
	case s.Client.NoAdd:
		p.Reason = "client has NoAdd set"
	case s.Client.FreeSpaceOnDisk < 0:
		p.Reason = "client free disk space is unknown"
	case o.Policy.RequiresHnR && s.HnR.Unreached > 0:
		p.Reason = "site reports unmet H&R; resolve existing obligations before adding"
	case o.MaxDiskSize > 0 && o.MaxDiskSize-p.Pool.Size < o.Policy.MinTorrentSize && s.Safety != nil && s.Safety.Focus != "":
		p.Reason = "assessment pace below target; retained quota cannot fit a minimum-size task"
	case p.Pool.Count >= o.MaxTorrents:
		p.Reason = "retained torrent-count limit reached"
	case p.Pool.Downloading >= limit:
		p.Reason = "download concurrency limit reached"
	case o.Policy.RequiresHnR && hrCapacity <= 0:
		p.Reason = "H&R admission limit reached"
	case o.MaxDiskSize > 0 && p.Pool.Size >= o.MaxDiskSize:
		p.Reason = "retained disk quota reached"
	}
	for _, requirement := range s.Assessment.Requirements {
		switch requirement.Key {
		case site.AssessmentRequirementUpload, site.AssessmentRequirementDownload,
			site.AssessmentRequirementSeedHours, site.AssessmentRequirementBonus,
			site.AssessmentRequirementRatio:
		default:
			if requirement.Current < requirement.Required && p.Reason == "" {
				p.Reason = "unsupported unmet assessment requirement; adapter action is required"
			}
		}
	}
	if p.Reason != "" {
		return p, nil
	}
	slots, hold := ratioSlots(s, p.Pool.Downloading)
	if hold != "" {
		p.Reason = hold
		return p, nil
	}
	focus := ""
	if s.Safety != nil {
		focus = s.Safety.Focus
	}
	// Once only average seed time is missing, another zero-hour task can dilute it.
	if required, cur, ok := s.Assessment.Requirement(site.AssessmentRequirementSeedHours); ok && cur < required && p.Pool.Count > 0 && p.RemainingTarget == 0 && !unmet(s.Assessment, site.AssessmentRequirementUpload) && !unmet(s.Assessment, site.AssessmentRequirementBonus) {
		p.Reason = "only seeding hours remain; avoid diluting the average"
		return p, nil
	}
	eligible := make([]*site.Torrent, 0, len(candidates))
	for _, t := range candidates {
		if t == nil || t.Paid || t.Neutral || (t.HasHnR && !o.Policy.RequiresHnR) || t.UploadMultiplier <= 0 ||
			math.IsNaN(t.UploadMultiplier) || math.IsInf(t.UploadMultiplier, 0) || t.Seeders <= 0 ||
			t.Size < o.Policy.MinTorrentSize || t.Size > o.TorrentMaxSize || t.IsActive || t.IsCurrentActive ||
			(t.DownloadMultiplier != 0 && t.DownloadMultiplier != 1) || t.Id == "" ||
			p.Pool.IDs[strings.TrimPrefix(t.Id, s.SiteName+".")] ||
			(t.DiscountEndTime > 0 && t.DiscountEndTime-s.Now < o.Policy.MinPromotionSeconds) {
			continue
		}
		if focus == site.AssessmentRequirementUpload && t.Leechers <= 0 && t.DownloadMultiplier == 0 && !unmet(s.Assessment, site.AssessmentRequirementBonus) {
			continue
		}
		if focus == site.AssessmentRequirementSeedHours && t.DownloadMultiplier == 0 && p.Pool.Count > 0 {
			continue
		}
		if t.DownloadMultiplier == 0 &&
			(p.Pool.FreeSize+t.Size > o.FreePoolSize ||
				!needsSeedingPool(s.Assessment) && !officialPoolNeedsRefill(s, o)) {
			continue
		}
		if t.DownloadMultiplier == 1 && (p.RemainingTarget <= 0 || t.Size > p.ChargedBudget) {
			continue
		}
		if o.MaxDiskSize == 0 || p.Pool.Size+t.Size <= o.MaxDiskSize {
			if s.SiteName == "audiences" && (t.DownloadMultiplier != 0 || t.HasHnR || t.PolicyUnknown || t.DiscountEndTime <= s.Now || len(t.Tags) != 1 || t.Tags[0] != "audiences-official" || t.Size > p.AvailableSpace || s.Account.UserDownloaded > 0) {
				continue
			}
			eligible = append(eligible, t)
		}
	}
	bonusRequired, bonusCurrent, hasBonus := s.Assessment.Requirement(site.AssessmentRequirementBonus)
	bootstrapBonus := o.Priority == PriorityBonusBootstrap && hasBonus && bonusCurrent < bonusRequired
	sort.SliceStable(eligible, func(i, j int) bool {
		a, b := eligible[i], eligible[j]
		if a.DownloadMultiplier != b.DownloadMultiplier {
			if bootstrapBonus {
				return a.DownloadMultiplier < b.DownloadMultiplier
			}
			return a.DownloadMultiplier > b.DownloadMultiplier
		}
		// Without an artificial retained quota, cover a small counted deficit
		// with the smallest sufficient task instead of reclaiming space for an
		// oversized high-demand task. Ratio and physical-space checks still apply.
		if (o.MaxDiskSize == 0 || s.SiteName == "hdhome") && !bootstrapBonus && a.DownloadMultiplier == 1 && p.RemainingTarget > 0 {
			ac, bc := a.Size >= p.RemainingTarget, b.Size >= p.RemainingTarget
			if ac != bc {
				return ac
			}
			if a.Size != b.Size {
				if ac {
					return a.Size < b.Size
				}
				return a.Size > b.Size
			}
		}
		if s.SiteName == "audiences" && (a.Seeders >= 3) != (b.Seeders >= 3) {
			return a.Seeders >= 3
		}
		if focus == site.AssessmentRequirementBonus && s.SiteName == "audiences" && a.DownloadMultiplier == 0 {
			// Relative preference only. No site credit is assumed.
			da, db := float64(a.Size)/math.Sqrt(float64(a.Seeders)+1), float64(b.Size)/math.Sqrt(float64(b.Seeders)+1)
			if da != db {
				return da > db
			}
		}
		if focus == site.AssessmentRequirementUpload && a.DownloadMultiplier == 0 && (a.Leechers > 0) != (b.Leechers > 0) {
			return a.Leechers > 0
		}
		if bootstrapBonus && a.DownloadMultiplier == 0 {
			// This is a ranking heuristic, not a site-credit forecast. Prefer
			// mature, scarce contents per retained byte. Ties favor smaller
			// contents so the first probe does not take the largest rare source.
			da, db := bonusDensity(a, s.Now), bonusDensity(b, s.Now)
			if da != db {
				return da > db
			}
			if a.Size != b.Size {
				return a.Size < b.Size
			}
		}
		if strings.EqualFold(s.SiteName, "ubits") && a.DownloadMultiplier == 0 {
			sa, sb := ubitsBonusScore(a, s.Now), ubitsBonusScore(b, s.Now)
			if sa != sb {
				return sa > sb
			}
		}
		// Default behavior, and charged cohorts after the bonus bootstrap,
		// continue to favor current upload demand.
		da := float64(a.Leechers) / math.Sqrt(float64(a.Seeders)+1)
		db := float64(b.Leechers) / math.Sqrt(float64(b.Seeders)+1)
		if da != db {
			return da > db
		}
		return a.Size < b.Size
	})
	space, poolSize, freeSize, charged := p.AvailableSpace, p.Pool.Size, p.Pool.FreeSize, p.ChargedBudget
	remainingTarget := p.RemainingTarget
	ids := make(map[string]bool)
	for _, t := range eligible {
		id := strings.TrimPrefix(t.Id, s.SiteName+".")
		if s.SiteName == "audiences" {
			// Reserve the full remaining exposure, including stalled jobs and earlier picks.
			if t.Size > space || p.PendingCharged+(poolSize-p.Pool.Size)+t.Size > 128<<30 ||
				(s.Assessment.Uploaded == 0 && s.Assessment.Bonus == 0 && poolSize+t.Size > 64<<30) {
				continue
			}
		}
		if ids[id] || len(p.Candidates) >= slots || len(p.Candidates) >= limit-p.Pool.Downloading ||
			len(p.Candidates) >= o.MaxTorrents-p.Pool.Count ||
			len(p.Candidates) >= hrCapacity ||
			(o.MaxDiskSize > 0 && poolSize+t.Size > o.MaxDiskSize) {
			continue
		}
		if t.DownloadMultiplier == 0 && freeSize+t.Size > o.FreePoolSize {
			continue
		}
		// Allow at most one minimum-size rounding margin for the final counted torrent.
		if s.SiteName == "hdhome" && t.DownloadMultiplier == 1 && t.Size-remainingTarget > o.Policy.MinTorrentSize {
			continue
		}
		if t.DownloadMultiplier == 1 && (t.Size > charged || remainingTarget <= 0) {
			continue
		}
		// Include one candidate that needs pressure reclamation. The executor
		// may add it only after safe deletes and a successful real-space refresh.
		if t.Size > space && len(p.Candidates) > 0 {
			continue
		}
		p.Candidates = append(p.Candidates, t)
		ids[id] = true
		poolSize += t.Size
		space = max(int64(0), space-t.Size)
		if t.DownloadMultiplier == 0 {
			freeSize += t.Size
		} else {
			charged -= t.Size
			remainingTarget -= t.Size
		}
	}
	if len(p.Candidates) == 0 {
		p.Reason = "no eligible candidates within free-pool, ratio, H&R and retained-space limits"
	}
	return p, nil
}

func bonusDensity(t *site.Torrent, now int64) float64 {
	if t == nil || t.Time <= 0 || t.Time > now || t.Seeders <= 0 {
		return 0
	}
	ageWeeks := float64(now-t.Time) / (7 * 24 * 3600)
	score := (1 - math.Pow(10, -ageWeeks/4)) * (1 + math.Sqrt2*math.Pow(10, -float64(t.Seeders-1)/6))
	// Avoid choosing a much larger mature torrent for negligible age rounding.
	return math.Round(score*1e6) / 1e6
}

// UBits scores the marginal contribution to its blended hourly reward. The
// site gives official and non-official torrents different saturation curves,
// so size alone is a poor admission order.
func ubitsBonusScore(t *site.Torrent, now int64) float64 {
	if t == nil || t.Time <= 0 || t.Time > now || t.Seeders <= 0 || t.Size <= 0 {
		return 0
	}
	ageWeeks := float64(now-t.Time) / (7 * 24 * 3600)
	base := (1 - math.Pow(10, -ageWeeks/4)) * (float64(t.Size) / (1 << 30)) *
		(1 + math.Sqrt2*math.Pow(10, -float64(t.Seeders-1)/6))
	official := false
	for _, tag := range t.Tags {
		tag = strings.ToLower(tag)
		if strings.Contains(tag, "官种") || strings.Contains(tag, "官方") || strings.Contains(tag, "official") || strings.Contains(tag, "team1") {
			official = true
			break
		}
	}
	if official {
		return base * 0.7
	}
	return base * 0.3
}

// Only an explicit counted-download target authorizes ordinary downloads.
func downloadRequirement(a *site.Assessment) (required, current int64, present bool, err error) {
	if a.Requirements == nil {
		return a.DownloadedRequired, a.Downloaded, true, nil
	}
	target, progress, ok := a.Requirement(site.AssessmentRequirementDownload)
	if !ok {
		return 0, 0, false, nil
	}
	if target >= math.Exp2(63) || progress >= math.Exp2(63) || math.Trunc(target) != target || math.Trunc(progress) != progress {
		return 0, 0, false, fmt.Errorf("invalid assessment traffic target")
	}
	return int64(target), int64(progress), true, nil
}

func needsSeedingPool(a *site.Assessment) bool {
	for _, key := range []string{site.AssessmentRequirementUpload, site.AssessmentRequirementBonus, site.AssessmentRequirementSeedHours} {
		required, current, present := a.Requirement(key)
		if present && current < required {
			return true
		}
	}
	return false
}

func unmet(a *site.Assessment, key string) bool {
	required, current, present := a.Requirement(key)
	return present && current < required
}
