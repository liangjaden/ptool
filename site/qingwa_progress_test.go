package site

import (
	"math"
	"testing"
)

func qingwaProgressGoal() *QingwaProgressSnapshot {
	return &QingwaProgressSnapshot{QingwaRetentionSnapshot: qingwaGoalSnapshot(), PointsPerHour: 42.141, BonusFactor: 0.995, EffectiveSeedBytes: 1412 << 30}
}

func TestQingwaCombinedPlanAdvancesCountedDownloadDespiteHighRatio(t *testing.T) {
	s := qingwaProgressGoal()
	s.Rank = 1
	s.SeedingPoints = 284695.8
	s.DownloadedLower = 172 << 30
	s.DownloadedUpper = 173 << 30
	s.UploadedLower = 5500 << 30
	s.UploadedUpper = 5501 << 30
	p, err := PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "counted-download" || p.DownloadBudget <= p.CountedDownloadRemaining || p.RatioUpper < 30 || p.PointsRemaining < 355304 || p.AgeWaitDays != 0 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	// A guessed future upload never funds another full reservation.
	p, err = PlanQingwaProgress(s, QingwaRetentionState{}, 2<<40, 3<<40, qingwaTestNow)
	if err != nil || p.Mode != "upload" || p.DownloadBudget >= 0 || p.UploadRemaining <= 0 {
		t.Fatal(p, err)
	}
}

func TestQingwaCombinedPlanSeparatesPointsAndActualRank(t *testing.T) {
	s := qingwaProgressGoal()
	s.SeedingPoints = 500000
	s.Rank = 5
	p, err := PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "points" || p.PointsETADays <= 0 {
		t.Fatal(p, err)
	}
	s.SeedingPoints = 640001
	p, err = PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "wait-rank" || p.Retention.Retained {
		t.Fatal(p, err)
	}
	s.Rank = 6
	p, err = PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "upload" || !p.Retention.Retained {
		t.Fatal(p, err)
	}
	s.Rank = 5
	s.UploadedLower = 3 << 40
	s.UploadedUpper = s.UploadedLower
	p, err = PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "upload" || p.UploadRemaining <= 0 {
		t.Fatal("unsafe ratio was mistaken for a promotion wait", p, err)
	}
}

func TestQingwaCombinedPlanHoldsAtUpperTargetAndRestartsOnUserDownloads(t *testing.T) {
	s := qingwaProgressGoal()
	s.UploadedLower = 24<<40 - 1<<36
	s.UploadedUpper = s.UploadedLower
	p, err := PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "hold" || p.RatioDownloadRemaining != 0 || !p.Retention.Holding {
		t.Fatal(p, err)
	}
	s.DownloadedLower = 12 << 40
	s.DownloadedUpper = s.DownloadedLower
	p, err = PlanQingwaProgress(s, p.Retention, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "hold" {
		t.Fatal(p, err)
	}
	p, err = PlanQingwaProgress(s, p.Retention, 10<<40, 0, qingwaTestNow)
	if err != nil || p.Mode != "upload" || p.Retention.Holding {
		t.Fatal(p, err)
	}
}

func TestQingwaCombinedPlanRestoresStrictUpperBoundWithCountedDownloads(t *testing.T) {
	s := qingwaProgressGoal()
	state := QingwaRetentionState{Version: 1, Account: s.AccountFingerprint, Retained: true, Holding: true}
	s.UploadedLower = 25 << 40
	s.UploadedUpper = s.UploadedLower
	p, err := PlanQingwaProgress(s, state, 0, 0, qingwaTestNow)
	if err != nil || p.Mode != "counted-download" || p.RatioDownloadRemaining <= 0 || !p.Retention.Holding {
		t.Fatal(p, err)
	}
}

func TestQingwaCandidatePointsUseVerifiedMatureVolumeNotMagicBuffs(t *testing.T) {
	s := qingwaProgressGoal()
	for _, name := range []string{"eligible", "new", "zero points", "hr", "paid", "neutral", "unknown", "unseeded", "joining triggers zero points", "stale"} {
		t.Run(name, func(t *testing.T) {
			c := &QingwaProgressCandidate{ObservedAt: qingwaTestNow, Torrent: &Torrent{Size: 1 << 30, Time: qingwaTestNow - 8*86400, Seeders: 3, Snatched: 10, DownloadMultiplier: 0.5}}
			switch name {
			case "new":
				c.Torrent.Time = qingwaTestNow - 2*86400
			case "zero points":
				c.ZeroPoints = true
			case "hr":
				c.Torrent.HasHnR = true
			case "paid":
				c.Torrent.Paid = true
			case "neutral":
				c.Torrent.Neutral = true
			case "unknown":
				c.Torrent.PolicyUnknown = true
			case "unseeded":
				c.Torrent.Seeders = 0
			case "joining triggers zero points":
				c.Torrent.Seeders = 50
			case "stale":
				c.ObservedAt -= 61
			}
			gain, err := QingwaCandidatePointsPerHour(s, c, qingwaTestNow)
			if (err == nil) != (name == "eligible") || name == "eligible" && math.Abs(gain-0.02985) > 0.000001 {
				t.Fatal(gain, err)
			}
		})
	}
}

func TestQingwaCombinedPlanRejectsMissingRateEvidence(t *testing.T) {
	for _, name := range []string{"nan", "infinite", "negative", "invalid B", "missing account"} {
		t.Run(name, func(t *testing.T) {
			s := qingwaProgressGoal()
			switch name {
			case "nan":
				s.PointsPerHour = math.NaN()
			case "infinite":
				s.PointsPerHour = math.Inf(1)
			case "negative":
				s.PointsPerHour = -1
			case "invalid B":
				s.BonusFactor = 3
			case "missing account":
				s.QingwaRetentionSnapshot = nil
			}
			if _, err := PlanQingwaProgress(s, QingwaRetentionState{}, 0, 0, qingwaTestNow); err == nil {
				t.Fatal("invalid evidence accepted")
			}
		})
	}
}
