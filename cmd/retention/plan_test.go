package retention

import (
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"math"
	"testing"
)

func TestGoalPlanReservesFutureFreeExposureAndUserDownloads(t *testing.T) {
	f, p, _ := fixture()
	s, err := readSnapshot(f, p, p)
	if err != nil {
		t.Fatal(err)
	}
	s.Account.UploadedBytes = 24 * gib
	s.Account.DownloadedBytes = 2 * gib
	s.Torrents = []*client.Torrent{{Size: 5 * gib, SizeTotal: 5 * gib, SizeCompleted: gib, Tags: []string{"site:ilolicon"}}}
	r, err := makeGoalPlan(s, goalOptions{Days: 365, Ratio: 3.5, Reserve: gib, Unposted: gib}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.FutureExposure != 4*gib || r.DownloadBudget != 0 {
		t.Fatalf("exposure=%d budget=%d", r.FutureExposure, r.DownloadBudget)
	}
	if r.RequiredDownload != 748*gib {
		t.Fatal("free remaining incorrectly filled charged-download goal")
	}
}
func TestGoalPortfolioRecomputesNonlinearMarginals(t *testing.T) {
	f, p, o := fixture()
	s, err := readSnapshot(f, p, p)
	if err != nil {
		t.Fatal(err)
	}
	candidates := []*site.Torrent{}
	for _, id := range []string{"1", "2"} {
		candidates = append(candidates, &site.Torrent{Id: "ilolicon." + id, Size: 10 * gib, Time: s.Now - 14*86400, Seeders: 1, DiscountEndTime: s.Now + 3*86400, UploadMultiplier: 1, Tags: []string{"精选", "iloli-category:405"}})
	}
	r, err := makeGoalPlan(s, goalOptions{Days: 365, Ratio: 3.5}, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Portfolio) != o.MaxAdd {
		t.Fatal(len(r.Portfolio))
	}
	if r.Portfolio[1].EstimatedPoints >= r.Portfolio[0].EstimatedPoints {
		t.Fatal("marginals not recomputed")
	}
	baseline, _ := nexusphp.IloliPointsPerHour(s.Account.FeaturedA, s.Account.FormulaE, s.Account.FormulaD)
	if math.Abs(r.PortfolioRate-baseline-r.Portfolio[0].EstimatedPoints-r.Portfolio[1].EstimatedPoints) > 1e-9 {
		t.Fatal("portfolio overstates points")
	}
}
