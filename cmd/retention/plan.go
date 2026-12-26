package retention

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"github.com/sagan/ptool/util"
	"github.com/spf13/cobra"
)

// A plan is advisory. It never authorizes a charged download or spends projected
// upload. Account reporting lag must be supplied separately from future bytes.
type goalOptions struct {
	Days, Ratio       float64
	Reserve, Unposted int64
	Candidates        bool
	Pages             int
}
type goalReport struct {
	ObservedAt           int64             `json:"observed_at"`
	RuleVerifiedAt       string            `json:"rule_verified_at"`
	TargetDays           float64           `json:"target_days"`
	RequiredPoints       float64           `json:"remaining_cumulative_points"`
	RequiredRate         float64           `json:"required_average_points_per_hour"`
	CurrentRate          float64           `json:"reported_points_per_hour"`
	RequiredRateIncrease float64           `json:"required_additional_points_per_hour"`
	RequiredDownload     int64             `json:"remaining_charged_download_bytes"`
	AgeWaitDays          float64           `json:"age_wait_days"`
	SafetyRatio          float64           `json:"download_budget_ratio"`
	UserReserve          int64             `json:"user_download_reserve_bytes"`
	Unposted             int64             `json:"supplied_unposted_charged_bytes"`
	FutureExposure       int64             `json:"incomplete_iloli_worst_case_charged_bytes"`
	DownloadBudget       int64             `json:"additional_download_budget_estimate_bytes"`
	RequiredDownloadFits bool              `json:"download_gap_fits_estimated_budget"`
	IdealPoolRate        float64           `json:"ideal_remaining_pilot_pool_total_rate"`
	IdealPoolMeetsTarget bool              `json:"ideal_pool_can_reach_required_rate"`
	Portfolio            []candidateReport `json:"preview_portfolio"`
	PortfolioRate        float64           `json:"preview_portfolio_total_rate"`
	PortfolioBytes       int64             `json:"preview_portfolio_bytes"`
	MetadataVerified     bool              `json:"portfolio_metadata_verified"`
	Limitations          []string          `json:"limitations"`
}

var goalCLI = goalOptions{Days: 365, Ratio: 3.5, Pages: 1}
var goalReserve, goalUnposted string
var goalCommand = &cobra.Command{Use: "plan {client} {site}", Short: "Estimate Iloli retention gaps, reserved download budget and bounded portfolio; never submits", Args: cobra.ExactArgs(2), RunE: runGoalPlan}

func init() {
	f := goalCommand.Flags()
	f.Float64Var(&goalCLI.Days, "target-days", 365, "Desired horizon for remaining cumulative points")
	f.Float64Var(&goalCLI.Ratio, "safety-ratio", 3.5, "Ratio buffer; must exceed Iloli's verified 3.05 threshold")
	f.StringVar(&goalReserve, "download-reserve", "100GiB", "Budget held for the user's real future downloads")
	f.StringVar(&goalUnposted, "unposted-download", "0B", "Known charged bytes not yet reflected by the site (excluding future remaining bytes)")
	f.BoolVar(&goalCLI.Candidates, "candidates", false, "Also preview a bounded portfolio using listed sizes; no metadata or download requests")
	f.IntVar(&goalCLI.Pages, "max-pages", 1, "Candidate listing pages (1-5)")
	command.AddCommand(goalCommand)
}
func runGoalPlan(c *cobra.Command, args []string) error {
	o := goalCLI
	var err error
	if o.Reserve, err = util.RAMInBytes(goalReserve); err != nil {
		return fmt.Errorf("invalid download reserve")
	}
	if o.Unposted, err = util.RAMInBytes(goalUnposted); err != nil {
		return fmt.Errorf("invalid unposted download")
	}
	if o.Days <= 0 || math.IsNaN(o.Days) || math.IsInf(o.Days, 0) || o.Ratio <= 3.05 || math.IsNaN(o.Ratio) || math.IsInf(o.Ratio, 0) || o.Reserve < 0 || o.Unposted < 0 || o.Pages < 1 || o.Pages > 5 {
		return fmt.Errorf("invalid goal parameters")
	}
	ci, err := client.CreateClient(args[0])
	if err != nil {
		return fmt.Errorf("client initialization failed")
	}
	si, err := site.CreateSite(args[1])
	if err != nil {
		return fmt.Errorf("site initialization failed")
	}
	p, ok := si.(iloliProvider)
	if !ok || si.GetName() != "ilolicon" {
		return fmt.Errorf("goal plan supports only Iloli")
	}
	if contextual, ok := si.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(c.Context())
	}
	s, err := readSnapshot(ci, si, p)
	if err != nil {
		return err
	}
	var candidates []*site.Torrent
	if o.Candidates {
		candidates, err = p.GetIloliRetentionCandidates(o.Pages)
		if err != nil {
			return fmt.Errorf("candidate evidence unavailable")
		}
	}
	r, err := makeGoalPlan(s, o, candidates)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(c.OutOrStdout())
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}
func makeGoalPlan(s snapshot, o goalOptions, candidates []*site.Torrent) (goalReport, error) {
	a := s.Account
	r := goalReport{ObservedAt: s.Now, RuleVerifiedAt: "2026-10-22 (Iloli FAQ)", TargetDays: o.Days, RequiredPoints: max(0, 1011000-a.SeedingPoints), CurrentRate: a.PointsPerHour, RequiredDownload: max(int64(0), 750*gib-a.DownloadedBytes), AgeWaitDays: max(0, 280-float64(s.Now-a.JoinedAt)/86400), SafetyRatio: o.Ratio, UserReserve: o.Reserve, Unposted: o.Unposted, Portfolio: []candidateReport{}, Limitations: []string{"Rules are a dated snapshot; rank retention conditions must be rechecked before declaring success.", "Budget uses rounded site counters, an explicit reporting-lag input and worst-case future incomplete bytes. Zero unposted input is an assumption, not proof that reporting has caught up.", "Free seeding does not fill the charged-download requirement. No charged task or magic exchange is performed.", "Ideal pool assumes mature <=27GiB torrents with one existing seeder and full eligibility; it is an optimistic feasibility bound, not a forecast.", "Portfolio uses listed sizes and fixed current peers/age; delayed completion, old-pool changes and promotion loss are not predicted."}}
	r.RequiredRate = r.RequiredPoints / (24 * o.Days)
	r.RequiredRateIncrease = max(0, r.RequiredRate-r.CurrentRate)
	for _, t := range s.Torrents {
		if isIloli(t) && !t.IsComplete() {
			var err error
			r.FutureExposure, err = addSize(r.FutureExposure, t.Size-t.SizeCompleted)
			if err != nil {
				return r, err
			}
		}
	}
	// Leave one hundredth GiB on both traffic counters for displayed rounding.
	budget := math.Floor((float64(a.UploadedBytes)-float64(gib)/100)/o.Ratio - float64(a.DownloadedBytes) - float64(gib)/100 - float64(o.Reserve) - float64(o.Unposted) - float64(r.FutureExposure))
	if budget > 0 {
		r.DownloadBudget = int64(min(budget, float64(math.MaxInt64-1024)))
	}
	r.RequiredDownloadFits = r.RequiredDownload <= r.DownloadBudget
	remaining := max(int64(0), min(128*gib-s.PilotBytes, s.Available, s.Quota-s.IloliBytes))
	h, _ := nexusphp.IloliSeederFactor(2)
	r.IdealPoolRate, _ = nexusphp.IloliPointsPerHour(a.FeaturedA+float64(remaining)/float64(gib)*h, a.FormulaE, a.FormulaD)
	r.IdealPoolMeetsTarget = r.AgeWaitDays <= o.Days && r.IdealPoolRate >= r.RequiredRate
	// Re-rank after every virtual addition: the logarithmic reward curve makes
	// a sum of marginals measured at the original A overstate portfolio rewards.
	virtual := *a
	selection := s
	selection.Account = &virtual
	used := map[string]bool{}
	oPilot := defaultOptions()
	oPilot.MaxAdd = 2
	for len(r.Portfolio) < oPilot.MaxAdd && selection.Downloading < oPilot.MaxDownloading {
		ranked := rankCandidates(candidates, selection, oPilot, map[string]int{})
		var picked *candidateReport
		for i := range ranked {
			if !used[ranked[i].ID] {
				picked = &ranked[i]
				break
			}
		}
		if picked == nil {
			break
		}
		c := *picked
		used[c.ID] = true
		row := currentCandidate(candidates, c.ID)
		if row == nil {
			continue
		}
		g, _ := nexusphp.IloliSeedAgeFactor(float64(virtual.ObservedAt-row.Time) / (7 * 86400))
		f, _ := nexusphp.IloliSeedSizeFactor(float64(row.Size) / float64(gib))
		h, _ := nexusphp.IloliSeederFactor(row.Seeders + 1)
		virtual.FeaturedA += g * f * h
		selection.Available -= c.Size
		selection.PilotBytes += c.Size
		selection.IloliBytes += c.Size
		selection.Downloading++
		r.Portfolio = append(r.Portfolio, c)
		r.PortfolioBytes += c.Size
	}
	r.PortfolioRate, _ = nexusphp.IloliPointsPerHour(virtual.FeaturedA, a.FormulaE, a.FormulaD)
	return r, nil
}
