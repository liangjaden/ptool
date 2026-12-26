package site

import (
	"fmt"
	"math"
)

const QingwaProgressReserve int64 = 100 << 30
const QingwaProgressReportingGuard int64 = 100 << 30

type QingwaProgressSnapshot struct {
	*QingwaRetentionSnapshot
	PointsPerHour                  float64
	EffectiveSeedBytes             int64
	BonusFactor                    float64
	RollingUpload, RollingDownload int64
}

type QingwaProgressCandidate struct {
	Torrent            *Torrent
	AccountFingerprint string
	ListingPath        string
	ObservedAt         int64
	ZeroPoints         bool
}

type QingwaProgressSource interface {
	GetQingwaProgressSnapshot() (*QingwaProgressSnapshot, error)
	GetQingwaProgressCandidates(page int) ([]*QingwaProgressCandidate, error)
	RefreshQingwaProgressCandidate(*QingwaProgressCandidate) (*QingwaProgressCandidate, error)
}

type QingwaProgressPlan struct {
	Mode                                   string               `json:"mode"`
	Retention                              QingwaRetentionState `json:"retention"`
	PointsRemaining                        float64              `json:"points_remaining"`
	CountedDownloadRemaining               int64                `json:"counted_download_remaining_bytes"`
	RatioDownloadRemaining                 int64                `json:"ratio_download_remaining_bytes"`
	DownloadBudget                         int64                `json:"download_budget_bytes"`
	UploadRemaining                        int64                `json:"upload_needed_for_download_budget_bytes"`
	PointsPerHour                          float64              `json:"points_per_hour"`
	PointsETADays                          float64              `json:"points_eta_days"`
	RatioLower, RatioUpper, ProjectedRatio float64
	AgeWaitDays                            int64  `json:"age_wait_days"`
	Reason                                 string `json:"reason"`
}

// Reservations remain charged until independently settled. A completed client
// task, an unrelated increase in global downloads, and elapsed time cannot
// prove that its final tracker accounting has posted. This deliberately errs
// on the side of reserving a transfer twice, and reports the extra upload need.
func PlanQingwaProgress(s *QingwaProgressSnapshot, previous QingwaRetentionState, pending, reserved int64, now int64) (*QingwaProgressPlan, error) {
	if s == nil || s.QingwaRetentionSnapshot == nil || s.EffectiveSeedBytes < 0 || s.RollingUpload < 0 || s.RollingDownload < 0 ||
		math.IsNaN(s.PointsPerHour) || math.IsInf(s.PointsPerHour, 0) || s.PointsPerHour < 0 ||
		math.IsNaN(s.BonusFactor) || math.IsInf(s.BonusFactor, 0) || s.BonusFactor <= 0 || s.BonusFactor > 2.5 || reserved < 0 {
		return nil, fmt.Errorf("invalid Qingwa points evidence")
	}
	d, err := EvaluateQingwaRetention(s.QingwaRetentionSnapshot, previous, pending, now)
	if err != nil {
		return nil, err
	}
	p := &QingwaProgressPlan{Retention: d.State, PointsRemaining: d.PointsRemaining, CountedDownloadRemaining: d.DownloadRemaining,
		PointsPerHour: s.PointsPerHour, AgeWaitDays: d.DaysRemaining, RatioLower: d.RatioLower, RatioUpper: d.RatioUpper, ProjectedRatio: d.ProjectedRatio, PointsETADays: -1}
	if s.PointsPerHour > 0 {
		p.PointsETADays = p.PointsRemaining / (24 * s.PointsPerHour)
	}
	// Ceil toward the interior of the strict upper bound, including display
	// rounding. Do not count future downloads as actual promotion progress.
	needed := math.Ceil(float64(s.UploadedUpper) / QingwaRetentionStopRatio)
	if needed >= math.Exp2(63) {
		return nil, fmt.Errorf("Qingwa required download exceeds supported limits")
	}
	p.RatioDownloadRemaining = max(int64(0), int64(needed)-s.DownloadedLower)
	if p.Retention.Retained && d.RatioUpper < 6 {
		p.RatioDownloadRemaining = 0
	}
	exposure := float64(s.DownloadedUpper) + float64(pending) + float64(reserved) + float64(QingwaProgressReserve) + float64(QingwaProgressReportingGuard)
	budget := math.Floor(float64(s.UploadedLower)/QingwaRetentionRestartRatio - exposure)
	if math.Abs(budget) >= math.Exp2(63) {
		return nil, fmt.Errorf("Qingwa download budget exceeds supported limits")
	}
	p.DownloadBudget = int64(budget)
	needDownload := max(p.CountedDownloadRemaining, p.RatioDownloadRemaining)
	needUpload := math.Ceil(QingwaRetentionRestartRatio*(exposure+float64(needDownload)) - float64(s.UploadedLower))
	if needUpload >= math.Exp2(63) {
		return nil, fmt.Errorf("Qingwa upload need exceeds supported limits")
	}
	p.UploadRemaining = int64(max(float64(0), needUpload))
	if p.Retention.Retained && !d.AllowBrush && p.RatioDownloadRemaining == 0 {
		p.Mode = "hold"
		p.Reason = d.Reason
		return p, nil
	}
	if needDownload > 0 {
		if p.DownloadBudget > 0 {
			p.Mode = "counted-download"
			p.Reason = "fill counted-download and upper-ratio gaps with mature seeding contents"
		} else {
			p.Mode = "upload"
			p.Reason = "build actual upload before accepting more counted-download obligations"
		}
	} else if p.RatioLower < QingwaRetentionRestartRatio || p.DownloadBudget <= 0 {
		p.Mode = "upload"
		p.Reason = "restore actual upload and the reserved minimum-ratio buffer before expanding"
	} else if !p.Retention.Retained && s.SeedingPoints <= 640000 {
		p.Mode = "points"
		p.Reason = "improve verified cumulative-points rate while preserving download and ratio buffers"
	} else if !p.Retention.Retained {
		p.Mode = "wait-rank"
		p.Reason = "all numerical goals met; retain seeds and await actual Veteran promotion"
	} else {
		p.Mode = "upload"
		p.Reason = "refill upload buffer to 5.9 then stop ordinary brushing"
	}
	return p, nil
}

func QingwaCandidatePointsPerHour(s *QingwaProgressSnapshot, c *QingwaProgressCandidate, now int64) (float64, error) {
	if s == nil || c == nil || c.Torrent == nil || c.ZeroPoints || c.Torrent.Neutral || c.Torrent.PolicyUnknown || c.Torrent.Paid || c.Torrent.HasHnR ||
		c.Torrent.Size <= 0 || c.Torrent.Time <= 0 || now-c.Torrent.Time < 7*86400 || c.Torrent.Seeders < 1 || c.ObservedAt <= 0 || now-c.ObservedAt > 60 || c.ObservedAt > now+5 ||
		math.IsNaN(c.Torrent.DownloadMultiplier) || c.Torrent.DownloadMultiplier < 0 || c.Torrent.DownloadMultiplier > 1 || math.IsNaN(s.BonusFactor) || math.IsInf(s.BonusFactor, 0) || s.BonusFactor <= 0 || s.BonusFactor > 2.5 ||
		c.Torrent.Seeders >= 50 && (c.Torrent.Snatched == 0 || float64(c.Torrent.Seeders+1)/float64(c.Torrent.Snatched) >= 3) {
		return 0, fmt.Errorf("Qingwa candidate has no verified mature points contribution")
	}
	return float64(c.Torrent.Size) / (1 << 30) * 0.03 * s.BonusFactor, nil
}
