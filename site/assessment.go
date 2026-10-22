package site

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	AssessmentRequirementUpload    = "upload"
	AssessmentRequirementDownload  = "download"
	AssessmentRequirementSeedHours = "seed_hours"
	AssessmentRequirementBonus     = "bonus"
)

// AssessmentRequirement records a site-defined target and observed progress.
// Extra keys can describe requirements that are specific to a site's adapter.
type AssessmentRequirement struct {
	Key      string
	Required float64
	Current  float64
}

// Assessment is a snapshot of all requirements reported by a site's adapter.
// Traffic counters use the site's accounting, rather than the client's counters.
type Assessment struct {
	Name         string
	StartsAt     int64
	EndsAt       int64
	Requirements []AssessmentRequirement
	// ReportedPassed is the site's explicit aggregate verdict when available.
	// Absence is appropriate only for adapters whose official numeric contract
	// defines passing without a separate verdict.
	ReportedPassed *bool
	// Legacy mirrors remain available to existing four-requirement adapters.
	// They are authoritative only when Requirements is nil.
	UploadedRequired   int64
	Uploaded           int64
	DownloadedRequired int64
	Downloaded         int64
	SeedHoursRequired  float64
	SeedHours          float64
	BonusRequired      float64
	Bonus              float64
	UpdatedAt          int64
}

// Valid rejects incomplete, ambiguous or invalid snapshots. A non-nil empty
// Requirements list is invalid, rather than falling back to legacy counters.
func (assessment *Assessment) Valid() bool {
	if assessment == nil || assessment.StartsAt <= 0 || assessment.EndsAt <= assessment.StartsAt {
		return false
	}
	requirements := assessment.requirements()
	if len(requirements) == 0 {
		return false
	}
	seen := make(map[string]bool, len(requirements))
	for _, requirement := range requirements {
		if requirement.Key == "" || strings.TrimSpace(requirement.Key) != requirement.Key || seen[requirement.Key] ||
			requirement.Required <= 0 || requirement.Current < 0 ||
			math.IsNaN(requirement.Required) || math.IsInf(requirement.Required, 0) ||
			math.IsNaN(requirement.Current) || math.IsInf(requirement.Current, 0) {
			return false
		}
		seen[requirement.Key] = true
	}
	return true
}

func (assessment *Assessment) requirements() []AssessmentRequirement {
	if assessment == nil {
		return nil
	}
	if assessment.Requirements != nil {
		return assessment.Requirements
	}
	return []AssessmentRequirement{
		{AssessmentRequirementUpload, float64(assessment.UploadedRequired), float64(assessment.Uploaded)},
		{AssessmentRequirementDownload, float64(assessment.DownloadedRequired), float64(assessment.Downloaded)},
		{AssessmentRequirementSeedHours, assessment.SeedHoursRequired, assessment.SeedHours},
		{AssessmentRequirementBonus, assessment.BonusRequired, assessment.Bonus},
	}
}

// Requirement returns an observed requirement only from a valid
// snapshot. Missing keys must not be mistaken for targets that are satisfied.
func (assessment *Assessment) Requirement(key string) (required, current float64, present bool) {
	if !assessment.Valid() {
		return 0, 0, false
	}
	for _, requirement := range assessment.requirements() {
		if requirement.Key == key {
			return requirement.Required, requirement.Current, true
		}
	}
	return 0, 0, false
}

// Complete compares every target reported by the adapter, including extra keys.
func (assessment *Assessment) Complete() bool {
	if !assessment.Valid() {
		return false
	}
	if assessment.Requirements == nil {
		// Preserve exact integer comparisons for older adapters' byte totals.
		return assessment.Uploaded >= assessment.UploadedRequired &&
			assessment.Downloaded >= assessment.DownloadedRequired &&
			assessment.SeedHours >= assessment.SeedHoursRequired && assessment.Bonus >= assessment.BonusRequired
	}
	for _, requirement := range assessment.requirements() {
		if requirement.Current < requirement.Required {
			return false
		}
	}
	return true
}

// ReadyForBrush gates future ordinary brushing only. It never releases existing
// torrents' assessment or H&R protection.
func (assessment *Assessment) ReadyForBrush(now int64) bool {
	return assessment.Complete() && now >= assessment.EndsAt &&
		(assessment.ReportedPassed == nil || *assessment.ReportedPassed)
}

var ErrAssessmentUnsupported = errors.New("assessment adapter is not supported for this site")

// AssessmentPolicy contains a site's admission limits and conservative local
// guards. It does not authorize removing, pausing or releasing retained tasks.
type AssessmentPolicy struct {
	MinTorrentSize        int64
	MaxTorrentSize        int64
	FreePoolSize          int64
	MaxDiskSize           int64
	MaxTorrents           int
	MaxDownloading        int
	MaxOpenHR             int
	MinRatio              float64
	UploadLimit           int64
	LocalHRSeedSeconds    int64
	LocalHRRatio          float64
	MinPromotionSeconds   int64
	DeadlineBufferSeconds int64
	RequiresHnR           bool
}

func (policy AssessmentPolicy) Validate() error {
	if policy.MinTorrentSize <= 0 || policy.MaxTorrentSize < policy.MinTorrentSize ||
		policy.FreePoolSize < 0 || policy.MaxDiskSize < policy.MinTorrentSize || policy.MaxDiskSize < policy.FreePoolSize ||
		policy.MaxTorrents <= 0 || policy.MaxDownloading <= 0 || policy.MaxOpenHR < 0 ||
		policy.RequiresHnR && policy.MaxOpenHR == 0 || policy.MinRatio <= 0 ||
		math.IsNaN(policy.MinRatio) || math.IsInf(policy.MinRatio, 0) || policy.UploadLimit <= 0 ||
		policy.LocalHRSeedSeconds < 0 || policy.LocalHRRatio < 0 ||
		math.IsNaN(policy.LocalHRRatio) || math.IsInf(policy.LocalHRRatio, 0) ||
		policy.MinPromotionSeconds < 0 || policy.DeadlineBufferSeconds < 0 {
		return fmt.Errorf("invalid assessment policy")
	}
	return nil
}

type AssessmentPolicyProvider interface {
	GetAssessmentPolicy() (AssessmentPolicy, error)
}

// AssessmentCandidateProvider encapsulates each site's candidate sources and
// paging behavior; callers must still verify fresh state and exact metadata.
type AssessmentCandidateProvider interface {
	GetAssessmentCandidates(pages int) ([]*Torrent, error)
}

// AssessmentTrackerMatcher identifies legacy untagged tasks for an adapter.
// Category and source tags remain the generic ownership markers.
type AssessmentTrackerMatcher interface {
	MatchesAssessmentTracker(trackerDomain, trackerBaseDomain string) bool
}

// AssessmentProvider is optional: unsupported or missing assessments are errors,
// not evidence that the account has passed its requirements.
type AssessmentProvider interface {
	GetAssessment() (*Assessment, error)
}

// AssessmentBonusProvider reports the site's current hourly seeding bonus.
type AssessmentBonusProvider interface {
	GetBonusPerHour() (float64, error)
}

// AssessmentMetadataTimeoutSetter configures only assessment .torrent GETs.
// Zero retains the session's normal request timeout. Configure before fetching.
type AssessmentMetadataTimeoutSetter interface {
	SetAssessmentMetadataTimeout(time.Duration) error
}

// AssessmentHnR records the site's H&R status counters. Inspecting obligations
// are still under review; Unreached obligations have failed. Limit is the failed
// obligation count that triggers an account ban, not a concurrent task limit.
// These aggregate counters cannot establish whether an individual task is safe
// to remove.
type AssessmentHnR struct {
	Inspecting int
	Unreached  int
	Limit      int
	UpdatedAt  int64
}

// AssessmentHnRProvider reports H&R obligations for assessment admission checks.
// Missing or unrecognized counters are errors, never evidence of no obligations.
type AssessmentHnRProvider interface {
	GetAssessmentHnR() (*AssessmentHnR, error)
}

// AssessmentStateProvider reads progress and H&R from one fresh site snapshot.
// Any failure must return an error rather than a usable partial combination.
type AssessmentStateProvider interface {
	GetAssessmentState() (*Assessment, *AssessmentHnR, error)
}

// AssessmentFetchFailure identifies safe metadata-fetch diagnostics. It cannot
// carry request URLs, headers, filenames, response bodies or underlying errors.
type AssessmentFetchFailure uint8

const (
	AssessmentFetchHTTP AssessmentFetchFailure = iota + 1
	AssessmentFetchTimeout
	AssessmentFetchContentType
	AssessmentFetchLogin
	AssessmentFetchTransport
)

// AssessmentFetchError intentionally has no underlying error or string fields.
type AssessmentFetchError struct {
	Kind       AssessmentFetchFailure
	HTTPStatus int
}

func (err *AssessmentFetchError) Error() string {
	const prefix = "assessment metadata fetch failed: "
	if err == nil {
		return prefix + "transport error"
	}
	switch err.Kind {
	case AssessmentFetchHTTP:
		if err.HTTPStatus >= 100 && err.HTTPStatus <= 599 {
			return fmt.Sprintf("%sHTTP status %d", prefix, err.HTTPStatus)
		}
		return prefix + "HTTP failure"
	case AssessmentFetchTimeout:
		return prefix + "timeout"
	case AssessmentFetchContentType:
		return prefix + "invalid content-type"
	case AssessmentFetchLogin:
		return prefix + "login required"
	default:
		return prefix + "transport error"
	}
}
