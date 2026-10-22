package site

import (
	"math"
	"testing"
)

func assessmentModelFixture() *Assessment {
	return &Assessment{StartsAt: 100, EndsAt: 200, Requirements: []AssessmentRequirement{
		{Key: AssessmentRequirementUpload, Required: 100, Current: 100},
		{Key: "site_specific_points", Required: 25, Current: 25},
	}}
}

func TestAssessmentVariableRequirementsAndDeadlineGate(t *testing.T) {
	a := assessmentModelFixture()
	if !a.Valid() || !a.Complete() || a.ReadyForBrush(199) || !a.ReadyForBrush(200) {
		t.Fatal("complete variable requirements must unlock brushing only when the deadline elapses")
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
	if !a.Valid() || !a.Complete() || !a.ReadyForBrush(200) {
		t.Fatal("valid complete legacy assessment should retain its behavior")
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
	if a.ReadyForBrush(199) || !a.ReadyForBrush(200) {
		t.Fatal("official passing still requires the deadline to elapse")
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
