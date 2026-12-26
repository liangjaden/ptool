package assessment

import (
	"github.com/sagan/ptool/site"
	"testing"
)

func TestHDHomeTimeBudgetReplay(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: "ratio", Required: 30, Current: 15.451})
	s.SiteName = "hdhome"
	s.Assessment.StartsAt = s.Now - 13*daySeconds
	s.Assessment.EndsAt = s.Now + 17*daySeconds + 6*3600
	o := optionsFromPolicy(genericPlanPolicy())
	candidates := []*site.Torrent{genericPlanCandidate("1", false), genericPlanCandidate("2", false), genericPlanCandidate("3", false)}
	check := func(want int) {
		t.Helper()
		p, err := BuildPlan(s, candidates, o, 0)
		if err != nil || len(p.Candidates) != want {
			t.Fatalf("want %d got %+v err %v", want, p, err)
		}
	}
	check(0)
	r := &ratioObservation{At: s.Now, End: s.Assessment.EndsAt, Seed: 86414555, Down: 5592520, Seeding: 167, Downloading: 10}
	s.Safety = &safetyDecision{Time: r}
	check(0)
	s.Assessment.Requirements = append(s.Assessment.Requirements, site.AssessmentRequirement{Key: "bonus", Required: 12000, Current: 8000})
	check(0)
	r.Downloading = 1
	check(1)
	if n, _ := ratioSlots(s, 3); n != 0 {
		t.Fatal("local obligations ignored")
	}
	r.At -= 7201
	check(0)
	r.At = s.Now
	r.HR = 1
	check(0)
	r.HR = 0
	r.Downloading = 0
	check(2)
	s.Assessment.Requirements[1].Current = 12000
	check(0)
}
func TestPaceReplayAndReset(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: "bonus", Required: 100000, Current: 11197})
	s.SiteName = "ubits"
	s.Assessment.Name = "UBits personal commitment"
	s.Assessment.EndsAt = s.Now + 33*daySeconds
	var h safetyHistory
	assessPace(s, &h)
	s.Now += daySeconds - 10
	s.Assessment.Requirements[0].Current = 13435
	if d := assessPace(s, &h); d.Focus != "" || d.Forecast[0].Risk != "preliminary" {
		t.Fatal(d)
	}
	s.Now += 10
	d := assessPace(s, &h)
	if d.Focus != "bonus" || d.Forecast[0].Risk != "deadline_risk" || d.Forecast[0].Rate < 93 || d.Safe != s.Assessment.EndsAt-7*daySeconds {
		t.Fatal(d)
	}
	s.Assessment.Name = "different exam"
	if d = assessPace(s, &h); d.Focus != "" || d.Forecast[0].Hours != 0 {
		t.Fatal("cross-stage history", d)
	}
}
func TestForecastChangesAudienceRanking(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: "bonus", Required: 5555, Current: 30})
	s.SiteName = "audiences"
	o := optionsFromPolicy(genericPlanPolicy())
	a, b := genericPlanCandidate("1", false), genericPlanCandidate("2", false)
	for _, c := range []*site.Torrent{a, b} {
		c.Tags = []string{"audiences-official"}
		c.DiscountEndTime = s.Now + 86400
	}
	a.Leechers = 100
	b.Size = GiB
	p := requirePlan(t, s, []*site.Torrent{a, b}, o, 0)
	if len(p.Candidates) != 2 || p.Candidates[0] != a {
		t.Fatal(p)
	}
	s.Safety = &safetyDecision{Focus: "bonus"}
	p = requirePlan(t, s, []*site.Torrent{a, b}, o, 0)
	if p.Candidates[0] != b {
		t.Fatal("no safety reprioritization")
	}
	s.Account.UserDownloaded = 1
	if p = requirePlan(t, s, []*site.Torrent{a, b}, o, 0); len(p.Candidates) != 0 {
		t.Fatal("safety bypassed charged gate")
	}
}
