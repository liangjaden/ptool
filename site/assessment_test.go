package site

import (
	"math"
	"testing"
)

func TestLifecyclePriority(t *testing.T) {
	if LifecycleNewcomer.Priority() >= LifecycleCommitment.Priority() ||
		LifecycleCommitment.Priority() >= LifecycleRetention.Priority() ||
		LifecycleRetention.Priority() >= LifecyclePostRetentionUpgrade.Priority() {
		t.Fatal("lifecycle ordering changed")
	}
	if TimeConditionPriority(true, false) >= TimeConditionPriority(false, true) ||
		TimeConditionPriority(false, true) >= TimeConditionPriority(false, false) {
		t.Fatal("time condition ordering changed")
	}
}

func assessmentModelFixture() *Assessment {
	return &Assessment{StartsAt: 100, EndsAt: 200, Requirements: []AssessmentRequirement{
		{Key: AssessmentRequirementUpload, Required: 100, Current: 100},
		{Key: "site_specific_points", Required: 25, Current: 25},
	}}
}

func TestAssessmentVariableRequirementsAndDeadlineGate(t *testing.T) {
	a := assessmentModelFixture()
	if !a.Valid() || !a.Complete() || a.ReadyForBrush(199) || a.ReadyForBrush(200+86400) {
		t.Fatal("complete variable requirements must still await the delayed completion recheck")
	}
	required, current, present := a.Requirement("site_specific_points")
	if !present || required != 25 || current != 25 {
		t.Fatalf("extra site requirement was not preserved: %v %v %v", required, current, present)
	}
	if _, _, present := a.Requirement(AssessmentRequirementDownload); present {
		t.Fatal("absent requirements must not be invented")
	}
	a.Requirements[1].Current = 24
	if !a.Valid() || a.Complete() || a.ReadyForBrush(201) {
		t.Fatal("one unmet site-specific requirement must hold the transition after the deadline")
	}
}

func TestAssessmentInvalidSnapshotsFailClosed(t *testing.T) {
	for name, mutate := range map[string]func(*Assessment){
		"empty requirements":          func(a *Assessment) { a.Requirements = []AssessmentRequirement{} },
		"empty key":                   func(a *Assessment) { a.Requirements[0].Key = "" },
		"whitespace key":              func(a *Assessment) { a.Requirements[0].Key = " upload" },
		"duplicate key":               func(a *Assessment) { a.Requirements[1].Key = a.Requirements[0].Key },
		"zero target":                 func(a *Assessment) { a.Requirements[0].Required = 0 },
		"negative target":             func(a *Assessment) { a.Requirements[0].Required = -1 },
		"negative progress":           func(a *Assessment) { a.Requirements[0].Current = -1 },
		"NaN target":                  func(a *Assessment) { a.Requirements[0].Required = math.NaN() },
		"infinite progress":           func(a *Assessment) { a.Requirements[0].Current = math.Inf(1) },
		"unknown invalid requirement": func(a *Assessment) { a.Requirements[1].Current = math.NaN() },
		"missing start":               func(a *Assessment) { a.StartsAt = 0 },
		"reversed dates":              func(a *Assessment) { a.EndsAt = a.StartsAt - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			a := assessmentModelFixture()
			mutate(a)
			_, _, present := a.Requirement(AssessmentRequirementUpload)
			if a.Valid() || a.Complete() || a.ReadyForBrush(1000) || present {
				t.Fatal("invalid snapshot must not supply usable requirements or allow brushing")
			}
		})
	}
	var absent *Assessment
	if absent.Valid() || absent.Complete() || absent.ReadyForBrush(1000) {
		t.Fatal("nil snapshot must fail closed")
	}
}

func TestAssessmentLegacyFourRequirementsRemainSupported(t *testing.T) {
	a := &Assessment{StartsAt: 100, EndsAt: 200, UploadedRequired: 1, Uploaded: 1,
		DownloadedRequired: 2, Downloaded: 2, SeedHoursRequired: 3, SeedHours: 3, BonusRequired: 4, Bonus: 4}
	if !a.Valid() || !a.Complete() || a.ReadyForBrush(200+86400) {
		t.Fatal("valid legacy counters must still await the completion review")
	}
	if required, current, present := a.Requirement(AssessmentRequirementDownload); !present || required != 2 || current != 2 {
		t.Fatal("legacy requirement lookup failed")
	}
	a.UploadedRequired, a.Uploaded = 1<<60, (1<<60)-1
	if a.Complete() {
		t.Fatal("legacy integer totals must not round an unmet byte into a pass")
	}
	a.Uploaded = a.UploadedRequired
	a.BonusRequired = 0
	if a.Valid() || a.Complete() || a.ReadyForBrush(200) {
		t.Fatal("a partial legacy assessment must still require all four targets")
	}
}

func TestAssessmentOfficialFailureCannotUnlockBrushing(t *testing.T) {
	a := assessmentModelFixture()
	reported := false
	a.ReportedPassed = &reported
	if !a.Complete() || a.ReadyForBrush(201) {
		t.Fatal("numeric completion must not override the site's explicit failure verdict")
	}
	reported = true
	if a.ReadyForBrush(199) || a.ReadyForBrush(200+86400) {
		t.Fatal("numeric passing still requires a delayed completion recheck")
	}
}

func TestAssessmentPolicyAllowsDifferentSiteRules(t *testing.T) {
	p := AssessmentPolicy{MinTorrentSize: 1, MaxTorrentSize: 20, MaxDiskSize: 100,
		MaxTorrents: 8, MaxDownloading: 4, MinRatio: 0.8, UploadLimit: 5000000}
	if err := p.Validate(); err != nil {
		t.Fatalf("non-H&R sites may use zero H&R limits and different admission rules: %v", err)
	}
	p.RequiresHnR = true
	if p.Validate() == nil {
		t.Fatal("an H&R site needs a positive H&R admission limit")
	}
	p.RequiresHnR = false
	p.MinRatio = math.NaN()
	if p.Validate() == nil {
		t.Fatal("invalid numeric policy must fail")
	}
}

func TestOfficialTerminalAssessmentProofDoesNotInventProgress(t *testing.T) {
	passed := true
	a := &Assessment{FinalizedAt: 200, UpdatedAt: 300, ReportedPassed: &passed}
	if !a.Valid() || !a.Complete() || !a.ReadyForBrush(200+86400) || a.ReadyForBrush(200+86400-1) {
		t.Fatal("official terminal pass must unlock only after its recorded time")
	}
	if _, _, present := a.Requirement(AssessmentRequirementDownload); present {
		t.Fatal("final notification fabricated numeric requirements")
	}
	for _, name := range []string{"denied", "unknown verdict", "future receipt", "mixed active cycle", "mixed requirements", "mixed legacy counters"} {
		t.Run(name, func(t *testing.T) {
			b := *a
			switch name {
			case "denied":
				failed := false
				b.ReportedPassed = &failed
			case "unknown verdict":
				b.ReportedPassed = nil
			case "future receipt":
				b.FinalizedAt = 400
			case "mixed active cycle":
				b.StartsAt = 100
				b.EndsAt = 400
			case "mixed legacy counters":
				b.DownloadedRequired = 1
			case "mixed requirements":
				b.Requirements = []AssessmentRequirement{{Key: "bonus", Required: 1, Current: 0}}
			}
			if b.Valid() || b.Complete() || b.ReadyForBrush(300) {
				t.Fatal("ambiguous terminal receipt passed")
			}
		})
	}
}
