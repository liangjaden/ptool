package site

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func lifecycleCurrent() *Assessment {
	return &Assessment{StartsAt: 100, EndsAt: 200, UpdatedAt: 150,
		Requirements: []AssessmentRequirement{{Key: "site-points", Required: 10, Current: 9}}}
}

func TestAssessmentRecordKeepsLatestTaskStateAndChangedDeadline(t *testing.T) {
	current := lifecycleCurrent()
	_, record, _ := ReviewAssessment(AssessmentObservation{Current: current, ObservedAt: 150}, nil, nil)
	current.Requirements[0].Current = 10
	current.EndsAt = 300
	_, record, err := ReviewAssessment(AssessmentObservation{Current: current, ObservedAt: 180}, record, nil)
	if err != nil || record.TaskState != "met" || record.Last.EndsAt != 300 {
		t.Fatalf("latest task status not recorded: %+v %v", record, err)
	}
	current.Requirements[0].Current = 0
	if record.Last.Requirements[0].Current != 10 {
		t.Fatal("stored task status aliases the mutable observation")
	}
	a, _, err := ReviewAssessment(AssessmentObservation{BannerAbsent: true, ObservedAt: 200 + 86400}, record, nil)
	if err != nil || a.ReadyForBrush(200+86400) {
		t.Fatal("old deadline was reused after it changed")
	}
}

func TestGenericAssessmentDelayedRecheck(t *testing.T) {
	current := lifecycleCurrent()
	_, record, err := ReviewAssessment(AssessmentObservation{Current: current, ObservedAt: 150}, nil, nil)
	if err != nil || record.Last.EndsAt != 200 || record.TaskState != "unmet" || record.ReviewAfter != 200+86400 {
		t.Fatalf("missing recorded task state/deadline: %+v %v", record, err)
	}
	for _, at := range []int64{199, 200, 200 + 86400 - 1} {
		a, _, err := ReviewAssessment(AssessmentObservation{BannerAbsent: true, ObservedAt: at}, record, func() (int64, error) { t.Fatal("notification queried before review time"); return 0, nil })
		if err != nil || a.ReadyForBrush(at) || !a.HistoricalSnapshot {
			t.Fatalf("early disappearance passed at %d: %+v %v", at, a, err)
		}
	}
	for _, name := range []string{"absent", "present", "notification", "old notification", "notice failure", "current denied"} {
		t.Run(name, func(t *testing.T) {
			now := int64(200 + 86400)
			observation := AssessmentObservation{BannerAbsent: name == "absent", ObservedAt: now}
			if !observation.BannerAbsent {
				observation.Current = lifecycleCurrent()
				observation.Current.Requirements[0].Current = 10
			}
			if name == "current denied" {
				failed := false
				observation.Current.ReportedPassed = &failed
			}
			lookup := func() (int64, error) {
				switch name {
				case "notification", "current denied":
					return 210, nil
				case "old notification":
					return 190, nil
				}
				return 0, errors.New("no pass notice")
			}
			a, next, err := ReviewAssessment(observation, record, lookup)
			want := name == "absent" || name == "notification"
			if err != nil || a.ReadyForBrush(now) != want {
				t.Fatalf("ready=%v want=%v err=%v", a, want, err)
			}
			if want && (next.Phase != "upgrade" || next.VerifiedAt != now) {
				t.Fatal("completion not recorded")
			}
			if !want && next.Last.EndsAt != 200 {
				t.Fatal("saved task state lost while waiting")
			}
		})
	}
}

func TestGenericAssessmentNewCycleOverridesPreviousCompletion(t *testing.T) {
	_, r, _ := ReviewAssessment(AssessmentObservation{Current: lifecycleCurrent(), ObservedAt: 150}, nil, nil)
	_, r, _ = ReviewAssessment(AssessmentObservation{BannerAbsent: true, ObservedAt: 90000}, r, nil)
	newCycle := lifecycleCurrent()
	newCycle.StartsAt = 90001
	newCycle.EndsAt = 190000
	a, r, err := ReviewAssessment(AssessmentObservation{Current: newCycle, ObservedAt: 100000}, r, func() (int64, error) { t.Fatal("old notice checked during new cycle"); return 210, nil })
	if err != nil || a.ReadyForBrush(100000) || r.VerifiedAt != 0 || r.Last.StartsAt != 90001 || r.ReviewAfter != 190000+86400 {
		t.Fatalf("old pass leaked into new exam: %+v %v", r, err)
	}
}

func TestGenericAssessmentNeedsHistoryOrNotification(t *testing.T) {
	if _, _, err := ReviewAssessment(AssessmentObservation{BannerAbsent: true, ObservedAt: 200000}, nil, nil); err == nil {
		t.Fatal("untracked absence invented a deadline")
	}
	for _, at := range []int64{200 + 86400 - 1, 200 + 86400} {
		a, r, err := ReviewAssessment(AssessmentObservation{BannerAbsent: true, ObservedAt: at}, nil, func() (int64, error) { return 200, nil })
		if err != nil || a.ReadyForBrush(at) != (at == 200+86400) || r.Last != nil {
			t.Fatalf("bootstrap must wait24h from notice without inventing exam dates: %+v %v", r, err)
		}
	}
}

func TestAssessmentJournalSurvivesRestartAndSeparatesAccounts(t *testing.T) {
	root := t.TempDir()
	if _, err := TrackAssessment(root, "account-A", AssessmentObservation{Current: lifecycleCurrent(), ObservedAt: 150}, nil); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(root, "assessment-lifecycle", "*.json"))
	if len(files) != 1 {
		t.Fatal("journal not saved")
	}
	info, _ := os.Stat(files[0])
	if info.Mode().Perm() != 0600 {
		t.Fatal("journal must be private")
	}
	before, _ := os.ReadFile(files[0])
	if _, err := TrackAssessment(root, "account-A", AssessmentObservation{ObservedAt: 200000}, nil); err == nil {
		t.Fatal("unknown/failed fetch accepted as absence")
	}
	after, _ := os.ReadFile(files[0])
	if string(before) != string(after) {
		t.Fatal("invalid fetch overwrote history")
	}
	if _, err := TrackAssessment(root, "account-B", AssessmentObservation{BannerAbsent: true, ObservedAt: 200000}, nil); err == nil {
		t.Fatal("another account reused the pass")
	}
	a, err := TrackAssessment(root, "account-A", AssessmentObservation{BannerAbsent: true, ObservedAt: 200000}, nil)
	if err != nil || !a.ReadyForBrush(200000) {
		t.Fatalf("new invocation lost recorded exam: %v", err)
	}
	if err := os.WriteFile(files[0], []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := TrackAssessment(root, "account-A", AssessmentObservation{BannerAbsent: true, ObservedAt: 300000}, nil); err == nil {
		t.Fatal("corrupt history approved disappearance")
	}
}
