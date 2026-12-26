package site

import (
	"encoding/hex"
	"fmt"
	"math"
	"net/url"
	"strings"

	"github.com/sagan/ptool/config"
)

const QingwaRetentionRulesURL = "https://wiki.qingwapt.org/docs/rules/user-management/account"
const QingwaRetentionStopRatio = 5.9 // Veteran requires ratio strictly below 6.
const QingwaRetentionRestartRatio = 1.2

// QingwaRetentionEnabled uses the configured site identity, never its display name.
func QingwaRetentionEnabled(c *config.SiteConfigStruct) bool {
	if c == nil {
		return false
	}
	if strings.EqualFold(c.Type, "qingwapt") || strings.EqualFold(c.Type, "qingwa") {
		return true
	}
	u, err := url.Parse(c.Url)
	if err != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	return host == "qingwapt.com" || host == "www.qingwapt.com" || host == "qingwapt.org" || host == "www.qingwapt.org"
}

type QingwaRetentionSnapshot struct {
	AccountFingerprint               string
	ObservedAt, JoinedAt             int64
	Rank                             int // NexusPHP ordinary rank: User=1, Veteran=6; special ranks are rejected.
	SeedingPoints                    float64
	UploadedLower, UploadedUpper     int64
	DownloadedLower, DownloadedUpper int64
}

type QingwaRetentionSource interface {
	GetQingwaRetentionSnapshot() (*QingwaRetentionSnapshot, error)
}

type QingwaRetentionState struct {
	Version  int    `json:"version"`
	Account  string `json:"account"`
	Retained bool   `json:"retained"`
	Holding  bool   `json:"holding"`
}

type QingwaRetentionDecision struct {
	State                                             QingwaRetentionState
	AllowBrush                                        bool
	StopRatio, RatioLower, RatioUpper, ProjectedRatio float64
	DaysRemaining, DownloadRemaining                  int64
	PointsRemaining                                   float64
	Reason                                            string
}

// EvaluateQingwaRetention follows only the 传火蛙 route. A wallet balance or
// publishing-route rank alone cannot establish this route's permanent target.
// Pending bytes include user tasks, with no credit for future upload or freeleech.
func EvaluateQingwaRetention(s *QingwaRetentionSnapshot, previous QingwaRetentionState,
	pendingDownload int64, now int64) (*QingwaRetentionDecision, error) {
	if s == nil || len(s.AccountFingerprint) != 64 || s.ObservedAt <= 0 || now-s.ObservedAt > 60 || s.ObservedAt > now+5 ||
		s.JoinedAt <= 0 || s.JoinedAt > now || s.Rank < 0 || s.Rank > 8 ||
		math.IsNaN(s.SeedingPoints) || math.IsInf(s.SeedingPoints, 0) || s.SeedingPoints < 0 ||
		s.UploadedLower < 0 || s.UploadedUpper < s.UploadedLower || s.DownloadedLower < 0 || s.DownloadedUpper < s.DownloadedLower ||
		pendingDownload < 0 || pendingDownload > math.MaxInt64-s.DownloadedUpper {
		return nil, fmt.Errorf("Qingwa retention account evidence is invalid or stale")
	}
	if digest, err := hex.DecodeString(s.AccountFingerprint); err != nil || len(digest) != 32 {
		return nil, fmt.Errorf("Qingwa account fingerprint is invalid")
	}
	if previous.Version != 0 && (previous.Version != 1 || previous.Account != s.AccountFingerprint) {
		return nil, fmt.Errorf("Qingwa retention state belongs to another account or version")
	}
	state := previous
	state.Version, state.Account = 1, s.AccountFingerprint
	d := &QingwaRetentionDecision{State: state, StopRatio: QingwaRetentionStopRatio}
	ratio := func(up, down int64) float64 {
		if down == 0 {
			return math.Inf(1)
		}
		return float64(up) / float64(down)
	}
	d.RatioLower = ratio(s.UploadedLower, s.DownloadedUpper)
	d.RatioUpper = ratio(s.UploadedUpper, s.DownloadedLower)
	d.ProjectedRatio = ratio(s.UploadedLower, s.DownloadedUpper+pendingDownload)
	age := now - s.JoinedAt
	d.DaysRemaining = max(int64(0), (364*86400-age+86399)/86400)
	d.DownloadRemaining = max(int64(0), 4096*(1<<30)-s.DownloadedLower)
	d.PointsRemaining = max(float64(0), 640000-s.SeedingPoints)
	nonRatioReady := age >= 364*86400 && d.DownloadRemaining == 0 && s.SeedingPoints > 640000
	if nonRatioReady && s.Rank >= 6 && d.RatioLower >= 1 && d.RatioUpper < 6 {
		d.State.Retained = true
	}
	if !d.State.Retained {
		// Respect each intermediate rank's strict ratio ceiling while building.
		d.StopRatio = 3.9
		for _, milestone := range []struct {
			days, gib   int64
			points, cap float64
		}{
			{112, 300, 80000, 4.4}, {175, 1024, 160000, 4.9},
			{252, 2048, 320000, 5.4}, {364, 4096, 640000, 5.9},
		} {
			if age >= milestone.days*86400 && s.DownloadedLower >= milestone.gib*(1<<30) && s.SeedingPoints > milestone.points {
				d.StopRatio = milestone.cap
			}
		}
		d.AllowBrush = d.RatioUpper < d.StopRatio
		d.Reason = "building 传火蛙 route to 妙蛙花; counted-download/age/seeding-points gaps remain"
		if !d.AllowBrush {
			d.Reason = "传火蛙 ratio ceiling reached; wait for counted downloads and eligibility, do not add upload"
		}
		return d, nil
	}
	if !nonRatioReady {
		d.State.Holding = true
		d.Reason = "previously retained account lost non-ratio eligibility; wait for verified recovery"
		return d, nil
	}
	if d.RatioUpper >= d.StopRatio {
		d.State.Holding = true
		d.Reason = "maximum safe retention ratio reached; hold ordinary brushing"
		return d, nil
	}
	if d.State.Holding && d.ProjectedRatio > QingwaRetentionRestartRatio {
		d.Reason = "retention buffer remains sufficient; hold until account downloads approach downgrade"
		return d, nil
	}
	d.State.Holding = false
	d.AllowBrush = true
	d.Reason = "refill retention buffer to 5.9, then hold"
	return d, nil
}
