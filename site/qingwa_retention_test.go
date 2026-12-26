package site

import (
	"math"
	"strings"
	"testing"

	"github.com/sagan/ptool/config"
)

const qingwaTestNow int64 = 1800000000

func qingwaGoalSnapshot() *QingwaRetentionSnapshot {
	return &QingwaRetentionSnapshot{AccountFingerprint: strings.Repeat("a", 64), ObservedAt: qingwaTestNow,
		JoinedAt: qingwaTestNow - 364*86400, Rank: 6, SeedingPoints: 640001,
		DownloadedLower: 4 << 40, DownloadedUpper: 4 << 40, UploadedLower: 20 << 40, UploadedUpper: 20 << 40}
}

func TestQingwaRetentionRequiresAllTransmissionRouteConditions(t *testing.T) {
	for _, name := range []string{"ready", "too young", "download gap", "points equality", "points gap", "rank delayed", "ratio six", "low ratio", "wallet irrelevant"} {
		t.Run(name, func(t *testing.T) {
			s := qingwaGoalSnapshot()
			switch name {
			case "too young":
				s.JoinedAt++
			case "download gap":
				s.DownloadedLower--
			case "points equality":
				s.SeedingPoints = 640000
			case "points gap", "wallet irrelevant":
				s.SeedingPoints = 200001
			case "rank delayed":
				s.Rank = 5
			case "ratio six":
				s.UploadedLower = 24 << 40
				s.UploadedUpper = s.UploadedLower
			case "low ratio":
				s.UploadedLower = 3 << 40
				s.UploadedUpper = s.UploadedLower
			}
			d, err := EvaluateQingwaRetention(s, QingwaRetentionState{}, 0, qingwaTestNow)
			if err != nil || d.State.Retained != (name == "ready") {
				t.Fatalf("decision=%+v err=%v", d, err)
			}
		})
	}
}

func TestQingwaRetentionHysteresisAndAccountWideDownloads(t *testing.T) {
	s := qingwaGoalSnapshot()
	d, err := EvaluateQingwaRetention(s, QingwaRetentionState{}, 0, qingwaTestNow)
	if err != nil || !d.AllowBrush || !d.State.Retained {
		t.Fatal(d, err)
	}
	s.UploadedLower = int64(5.91 * float64(s.DownloadedLower))
	s.UploadedUpper = s.UploadedLower
	d, err = EvaluateQingwaRetention(s, d.State, 0, qingwaTestNow)
	if err != nil || d.AllowBrush || !d.State.Holding {
		t.Fatal(d, err)
	}
	// Fresh process: the persisted holding mode survives an ordinary ratio drop.
	s.DownloadedLower = 12 << 40
	s.DownloadedUpper = s.DownloadedLower
	d, err = EvaluateQingwaRetention(s, d.State, 0, qingwaTestNow)
	if err != nil || d.AllowBrush {
		t.Fatal(d, err)
	}
	// Other user downloads reserve their full remainder before site posting.
	d, err = EvaluateQingwaRetention(s, d.State, 10<<40, qingwaTestNow)
	if err != nil || !d.AllowBrush || d.State.Holding {
		t.Fatal(d, err)
	}
	// Once filling, cross the dead band to the upper target without toggling.
	d, err = EvaluateQingwaRetention(s, d.State, 0, qingwaTestNow)
	if err != nil || !d.AllowBrush {
		t.Fatal(d, err)
	}
}

func TestQingwaRetentionDoesNotClaimPendingDownloadAsPromotionProgress(t *testing.T) {
	s := qingwaGoalSnapshot()
	s.Rank = 5
	s.DownloadedLower = 3 << 40
	s.DownloadedUpper = s.DownloadedLower
	d, err := EvaluateQingwaRetention(s, QingwaRetentionState{}, 1<<40, qingwaTestNow)
	if err != nil || d.State.Retained || d.DownloadRemaining != 1<<40 || d.StopRatio != 5.4 {
		t.Fatal(d, err)
	}
}

func TestQingwaRetentionRejectsInvalidOrStaleEvidence(t *testing.T) {
	for _, name := range []string{"stale", "future", "identity", "join", "negative", "nan", "bounds", "overflow", "different account", "unknown rank"} {
		t.Run(name, func(t *testing.T) {
			s := qingwaGoalSnapshot()
			state := QingwaRetentionState{}
			pending := int64(0)
			switch name {
			case "stale":
				s.ObservedAt -= 61
			case "future":
				s.ObservedAt += 6
			case "identity":
				s.AccountFingerprint = strings.Repeat("/", 64)
			case "join":
				s.JoinedAt = qingwaTestNow + 1
			case "negative":
				s.DownloadedLower = -1
			case "nan":
				s.SeedingPoints = math.NaN()
			case "bounds":
				s.UploadedUpper = s.UploadedLower - 1
			case "overflow":
				pending = math.MaxInt64
			case "different account":
				state = QingwaRetentionState{Version: 1, Account: strings.Repeat("b", 64), Retained: true}
			case "unknown rank":
				s.Rank = 9
			}
			if _, err := EvaluateQingwaRetention(s, state, pending, qingwaTestNow); err == nil {
				t.Fatal("invalid evidence accepted")
			}
		})
	}
}

func TestQingwaRetentionSiteScope(t *testing.T) {
	for _, cfg := range []*config.SiteConfigStruct{{Type: "qingwapt"}, {Type: "qingwa"}, {Type: "nexusphp", Url: "https://www.qingwapt.com/"}} {
		if !QingwaRetentionEnabled(cfg) {
			t.Fatal("Qingwa alias missed")
		}
	}
	for _, cfg := range []*config.SiteConfigStruct{nil, {Name: "qingwa", Type: "nexusphp", Url: "https://other.invalid/"}, {Url: "https://qingwapt.com.evil.invalid/"}} {
		if QingwaRetentionEnabled(cfg) {
			t.Fatal("unrelated site affected")
		}
	}
}
