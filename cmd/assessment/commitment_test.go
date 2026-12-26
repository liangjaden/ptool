package assessment

import (
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"testing"
)

func TestCommitmentPlan(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementBonus, Required: 3000, Current: 4202})
	s.SiteName = "ubits"
	o := optionsFromPolicy(genericPlanPolicy())
	c := genericPlanCandidate("123", false)
	c.Id = "ubits.123"
	a := commitmentSnapshot(s, 4202, 100000, s.Now+35*86400)
	p, e := BuildPlan(a, []*site.Torrent{c}, o, 0)
	if e != nil || len(p.Candidates) != 1 || !s.Assessment.Complete() || a.Assessment.Complete() {
		t.Fatal(p, e)
	}
	if commitmentSnapshot(s, 100000, 100000, s.Now+3600).Assessment != s.Assessment {
		t.Fatal("goal")
	}
	o.MaxDownloading = 8
	o.Policy.MaxDownloading = 8
	for i := 0; i < 10; i++ {
		a.Torrents = append(a.Torrents, &client.Torrent{Category: "assessment-ubits", Size: 1 << 20, SizeTotal: 1 << 20, State: "downloading", LowLevelState: "stalledDL", Atime: s.Now - 8000})
		p, e = BuildPlan(a, []*site.Torrent{c}, o, 0)
		if e != nil || (len(p.Candidates) > 0) != (i < 9) {
			t.Fatal(i, p, e)
		}
	}
}

func TestHDHomeCountedGap(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementDownload, Required: 100 * float64(GiB), Current: 99 * float64(GiB)})
	s.SiteName = "hdhome"
	s.Account.UserUploaded = 1600 * GiB
	s.Account.UserDownloaded = 99 * GiB
	o := optionsFromPolicy(genericPlanPolicy())
	o.MinRatio = 10
	c := genericPlanCandidate("12", true)
	c.Id = "hdhome.12"
	for _, size := range []int64{GiB, 2 * GiB} {
		c.Size = size
		p, e := BuildPlan(s, []*site.Torrent{c}, o, 0)
		if e != nil || (len(p.Candidates) == 1) != (size == GiB) {
			t.Fatal(p, e)
		}
	}
}
