package assessment

import (
	"strings"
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

func TestAudiencesOfficialPoolFloorContinuesAfterAssessment(t *testing.T) {
	s := planTestSnapshot()
	s.SiteName = "audiences"
	s.Assessment.Requirements = []site.AssessmentRequirement{
		{Key: site.AssessmentRequirementUpload, Required: 68 * float64(GiB), Current: 68 * float64(GiB)},
		{Key: site.AssessmentRequirementBonus, Required: 5555, Current: 5555},
	}
	s.Account.UserUploaded = 100 * GiB
	s.MatchesTracker = func(domain, base string) bool { return domain == "t.audiences.me" || base == "audiences.me" }
	adapter := &nexusphp.Site{SiteConfig: &config.SiteConfigStruct{Url: "https://audiences.me/"}}
	policy, err := adapter.GetAssessmentPolicy()
	if err != nil {
		t.Fatal(err)
	}
	candidate := planTestCandidate("audiences.42", 5*GiB, false)
	candidate.Tags = []string{"audiences-official"}
	candidate.HasHnR = false
	candidate.DiscountEndTime = s.Now + 24*3600
	under := requirePlan(t, s, []*site.Torrent{candidate}, optionsFromPolicy(policy), 0)
	if len(under.Candidates) != 1 || officialPoolSize(s) != 0 {
		t.Fatalf("completed assessment must refill the official pool floor: %+v", under)
	}

	partial := s
	partial.Torrents = []*client.Torrent{{
		Category:      "assessment-audiences",
		Tags:          []string{"audiences-official"},
		Size:          10 * GiB,
		SizeTotal:     10 * GiB,
		SizeCompleted: 0,
		Meta:          map[string]int64{"astart": s.Assessment.StartsAt, "acharged": 0},
	}}
	partialPlan := requirePlan(t, partial, []*site.Torrent{candidate}, optionsFromPolicy(policy), 0)
	if len(partialPlan.Candidates) != 1 || officialPoolSize(partial) != 0 || officialPoolReservedSize(partial) != 10*GiB {
		t.Fatalf("in-flight official content must reserve space without satisfying the floor: %+v", partialPlan)
	}

	full := s
	full.Torrents = []*client.Torrent{
		{Category: "_iyuu", Tags: []string{"site:audiences"}, Size: 10 * (1 << 40), SizeTotal: 10 * (1 << 40), SizeCompleted: 10 * (1 << 40)},
		{Category: "assessment-audiences", Tags: []string{"audiences-official"}, Size: policy.OfficialPoolTarget, SizeTotal: policy.OfficialPoolTarget, SizeCompleted: policy.OfficialPoolTarget},
	}
	met := requirePlan(t, full, []*site.Torrent{candidate}, optionsFromPolicy(policy), 0)
	if len(met.Candidates) != 0 || !strings.Contains(met.Reason, "official pool target") || officialPoolSize(full) != policy.OfficialPoolTarget {
		t.Fatalf("official floor must stop additions while excluding IYUU: %+v", met)
	}
}
