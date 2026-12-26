package assessment

import (
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

func TestAudiencesTrial(t *testing.T) {
	s := planTestSnapshot()
	s.SiteName = "audiences"
	s.Assessment.Requirements = []site.AssessmentRequirement{{Key: site.AssessmentRequirementUpload, Required: 68 * float64(GiB)}, {Key: site.AssessmentRequirementBonus, Required: 5555}}
	np := &nexusphp.Site{SiteConfig: &config.SiteConfigStruct{Url: "https://audiences.me/"}}
	policy, err := np.GetAssessmentPolicy()
	if err != nil {
		t.Fatal(err)
	}
	c := planTestCandidate("42", 5*GiB, false)
	c.Id = "42"
	c.Tags = []string{"audiences-official"}
	c.HasHnR = false
	c.DiscountEndTime = s.Now + 12*3600
	check := func(n int) {
		t.Helper()
		p, e := BuildPlan(s, []*site.Torrent{c}, optionsFromPolicy(policy), 0)
		if e != nil || len(p.Candidates) != n {
			t.Fatal(e, p.Reason)
		}
	}
	check(1)
	c.DiscountEndTime--
	check(0)
	c.DiscountEndTime++
	c.HasHnR = true
	check(0)
	c.HasHnR = false
	c.DiscountEndTime = 0
	check(0)
	c.DiscountEndTime = s.Now + 12*3600
	c.Tags = nil
	check(0)
	c.Tags = []string{"audiences-official"}
	for i := 0; i < 6; i++ {
		s.Torrents = append(s.Torrents, &client.Torrent{Category: "assessment-audiences", Tags: []string{"audiences-official"}, Size: GiB, SizeTotal: GiB, SizeCompleted: GiB})
	}
	check(1)
	stalled := func() *client.Torrent {
		return &client.Torrent{Category: "assessment-audiences", Tags: []string{"audiences-official"}, LowLevelState: "stalledDL", Size: GiB, SizeTotal: GiB, Atime: s.Now - 1000, Meta: map[string]int64{"astart": s.Assessment.StartsAt}}
	}
	a, b := stalled(), stalled()
	a.ActivityTime = s.Now - 10
	b.ActivityTime = s.Now - 20
	for i := 0; i < 2; i++ {
		active := stalled()
		active.LowLevelState = "downloading"
		s.Torrents = append(s.Torrents, active)
	}
	s.Torrents = append(s.Torrents, a, b)
	check(0)
	a.ActivityTime = s.Now - 901
	check(1)
	p, e := BuildPlan(s, []*site.Torrent{c}, optionsFromPolicy(policy), 0)
	if e != nil || p.PendingCharged != 4*GiB || p.Pool.Size != 10*GiB {
		t.Fatal("lost reservations", p, e)
	}
	s.Torrents = append(s.Torrents, stalled(), stalled())
	check(0)
	s.Torrents = nil
	s.Assessment.Uploaded = GiB
	c.Size = 70 * GiB
	second := *c
	second.Id = "43"
	p, e = BuildPlan(s, []*site.Torrent{c, &second}, optionsFromPolicy(policy), 0)
	if e != nil || len(p.Candidates) != 1 {
		t.Fatal("combined exposure cap", p, e)
	}
	s.Account.UserDownloaded = 1
	check(0)
}
