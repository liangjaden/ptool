package assessment

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

const (
	MinBonusTorrentSize     int64 = 600 << 20
	SafeUploadLimit         int64 = 12000000
	LocalHRSeedingAllowance int64 = 100 * 3600
)

func niceptTestOptions() Options {
	adapter := &nexusphp.Site{SiteConfig: &config.SiteConfigStruct{Name: "nicept", Type: "nicept"}}
	policy, err := adapter.GetAssessmentPolicy()
	if err != nil {
		panic(err)
	}
	return optionsFromPolicy(policy)
}

func planTestSnapshot() Snapshot {
	const now int64 = 1800000000
	return Snapshot{
		Now: now, SiteName: "nicept",
		Assessment: &site.Assessment{
			Name: "newcomer", StartsAt: now - 3600, EndsAt: now + 30*24*3600,
			UploadedRequired: 200 * GiB, DownloadedRequired: 200 * GiB,
			SeedHoursRequired: 200, BonusRequired: 30000,
		},
		Account: &site.Status{}, HnR: &site.AssessmentHnR{Limit: 20},
		Client: &client.Status{FreeSpaceOnDisk: 1024 * GiB},
	}
}

func planTestCandidate(id string, size int64, charged bool) *site.Torrent {
	multiplier := float64(0)
	if charged {
		multiplier = 1
	}
	return &site.Torrent{
		Id: "nicept." + id, Name: "candidate " + id, Size: size,
		DownloadMultiplier: multiplier, UploadMultiplier: 1,
		Seeders: 10, Leechers: 10, HasHnR: true,
	}
}

func planTestRetained(s Snapshot, id int64, size, completed int64, charged bool) *client.Torrent {
	chargedMeta := int64(0)
	if charged {
		chargedMeta = 1
	}
	return &client.Torrent{
		Name: fmt.Sprint("retained ", id), Category: client.AssessmentCategoryPrefix + s.SiteName,
		Size: size, SizeTotal: size, SizeCompleted: completed,
		SeedingTime: LocalHRSeedingAllowance, Downloaded: size, Uploaded: 3 * size,
		Meta: map[string]int64{"id": id, "astart": s.Assessment.StartsAt, "acharged": chargedMeta},
	}
}

func requirePlan(t *testing.T, s Snapshot, candidates []*site.Torrent, o Options, reserve int64) *Plan {
	t.Helper()
	p, err := BuildPlan(s, candidates, o, reserve)
	if err != nil {
		t.Fatalf("BuildPlan failed: %v", err)
	}
	return p
}

func requireStoppedPlan(t *testing.T, p *Plan, reason string) {
	t.Helper()
	if len(p.Candidates) != 0 || !strings.Contains(p.Reason, reason) {
		t.Fatalf("expected stop containing %q; candidates=%d, reason=%q", reason, len(p.Candidates), p.Reason)
	}
}

func TestBuildPlanInitialFreePoolAndCandidateFilters(t *testing.T) {
	for name, mutate := range map[string]func(*site.Torrent){
		"paid even while free": func(t *site.Torrent) { t.Paid, t.Bought = true, true },
		"neutral":              func(t *site.Torrent) { t.Neutral = true },
		"no seeders":           func(t *site.Torrent) { t.Seeders = 0 },
		"negative seeders":     func(t *site.Torrent) { t.Seeders = -1 },
		"too small":            func(t *site.Torrent) { t.Size = MinBonusTorrentSize - 1 },
		"too large":            func(t *site.Torrent) { t.Size = 10*GiB + 1 },
		"zero upload credit":   func(t *site.Torrent) { t.UploadMultiplier = 0 },
		"negative credit":      func(t *site.Torrent) { t.UploadMultiplier = -1 },
		"NaN upload credit":    func(t *site.Torrent) { t.UploadMultiplier = math.NaN() },
		"infinite credit":      func(t *site.Torrent) { t.UploadMultiplier = math.Inf(1) },
		"partial discount":     func(t *site.Torrent) { t.DownloadMultiplier = 0.5 },
		"unknown discount":     func(t *site.Torrent) { t.DownloadMultiplier = math.NaN() },
		"already downloaded":   func(t *site.Torrent) { t.IsActive = true },
		"currently active":     func(t *site.Torrent) { t.IsCurrentActive = true },
		"missing ID":           func(t *site.Torrent) { t.Id = "" },
		"near promotion end":   func(t *site.Torrent) { t.DiscountEndTime = planTestSnapshot().Now + 24*3600 - 1 },
		"expired promotion":    func(t *site.Torrent) { t.DiscountEndTime = planTestSnapshot().Now - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := planTestCandidate("1", 5*GiB, false)
			mutate(candidate)
			p := requirePlan(t, planTestSnapshot(), []*site.Torrent{nil, candidate}, niceptTestOptions(), 0)
			requireStoppedPlan(t, p, "no eligible candidates")
		})
	}
	for _, size := range []int64{MinBonusTorrentSize, 10 * GiB} {
		t.Run(fmt.Sprint("accepted size ", size), func(t *testing.T) {
			s := planTestSnapshot()
			candidate := planTestCandidate("1", size, false)
			p := requirePlan(t, s, []*site.Torrent{candidate}, niceptTestOptions(), 0)
			if len(p.Candidates) != 1 || p.ChargedBudget != 0 {
				t.Fatalf("valid free H&R torrent should start without charged budget: %+v", p)
			}
		})
	}
}

func TestBuildPlanRequiresAtLeastOneDayOfKnownPromotion(t *testing.T) {
	s := planTestSnapshot()
	s.Account.UserUploaded = 1000 * GiB
	for _, test := range []struct {
		name    string
		charged bool
		expires int64
		want    int
	}{
		{"free expiry not identified", false, 0, 1},
		{"free no expiry text matched", false, -1, 1},
		{"free expires exactly one day later", false, s.Now + 24*3600, 1},
		{"free expires in less than one day", false, s.Now + 24*3600 - 1, 0},
		{"free expires far in the future", false, s.Now + 30*24*3600, 1},
		{"charged expiry not identified", true, 0, 1},
		{"charged no expiry text matched", true, -1, 1},
		{"charged expires exactly one day later", true, s.Now + 24*3600, 1},
		{"charged expires in less than one day", true, s.Now + 24*3600 - 1, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := planTestCandidate("1", GiB, test.charged)
			candidate.DiscountEndTime = test.expires
			p := requirePlan(t, s, []*site.Torrent{candidate}, niceptTestOptions(), 0)
			if len(p.Candidates) != test.want {
				t.Fatalf("got %d candidates, want %d; plan=%+v", len(p.Candidates), test.want, p)
			}
		})
	}
}

func TestBuildPlanHoldsUntilRetainedContentsAndProgressAreKnown(t *testing.T) {
	for name, mutate := range map[string]func(*client.Torrent){
		"zero selected size":          func(t *client.Torrent) { t.Size, t.SizeCompleted = 0, 0 },
		"negative selected size":      func(t *client.Torrent) { t.Size = -1 },
		"zero total size":             func(t *client.Torrent) { t.SizeTotal = 0 },
		"negative total size":         func(t *client.Torrent) { t.SizeTotal = -1 },
		"selected exceeds total":      func(t *client.Torrent) { t.SizeTotal = t.Size - 1 },
		"negative completion":         func(t *client.Torrent) { t.SizeCompleted = -1 },
		"completion exceeds selected": func(t *client.Torrent) { t.SizeCompleted = t.Size + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			s := planTestSnapshot()
			retained := planTestRetained(s, 90, GiB, GiB, false)
			mutate(retained)
			s.Torrents = []*client.Torrent{retained}
			p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, false)}, niceptTestOptions(), 0)
			requireStoppedPlan(t, p, "size/progress")
		})
	}
	// An unrelated site's metadata delay must not release a NicePT commitment
	// or prevent this site's otherwise valid admission.
	s := planTestSnapshot()
	s.Torrents = []*client.Torrent{{Category: "assessment-other", Size: 0, SizeTotal: 0}}
	p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, false)}, niceptTestOptions(), 0)
	if len(p.Candidates) != 1 {
		t.Fatalf("unrelated unknown metadata must not hold this pool: %+v", p)
	}
}

func TestBuildPlanChargedDownloadsNeedRatioBudgetAndOutstandingTarget(t *testing.T) {
	for _, test := range []struct {
		name       string
		uploaded   int64
		downloaded int64
		progress   int64
		want       int
	}{
		{"ratio exactly 1.2 after addition", 12 * GiB, 5 * GiB, 0, 1},
		{"one byte below ratio budget", 12*GiB - 1, 5 * GiB, 0, 0},
		{"no upload credit", 0, 0, 0, 0},
		{"target already fulfilled", 1000 * GiB, 0, 200 * GiB, 0},
		{"one final atomic torrent may fill target", 1000 * GiB, 0, 199 * GiB, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := planTestSnapshot()
			s.Account.UserUploaded, s.Account.UserDownloaded = test.uploaded, test.downloaded
			s.Assessment.Downloaded = test.progress
			p := requirePlan(t, s, []*site.Torrent{
				planTestCandidate("1", 5*GiB, true), planTestCandidate("2", 5*GiB, true),
			}, niceptTestOptions(), 0)
			if len(p.Candidates) != test.want {
				t.Fatalf("got %d charged candidates, want %d; plan=%+v", len(p.Candidates), test.want, p)
			}
		})
	}
}

func TestBuildPlanReservesFullChargedCommitmentWhileSiteReportsLag(t *testing.T) {
	for _, test := range []struct {
		name     string
		complete int64
		reported int64
		account  int64
		pending  int64
		budget   int64
	}{
		{"newly accepted", 0, 0, 10 * GiB, 10 * GiB, 0},
		{"partially reported", 5 * GiB, 2 * GiB, 12 * GiB, 8 * GiB, 0},
		{"complete but not reported", 10 * GiB, 0, 10 * GiB, 10 * GiB, 0},
		{"complete and reported", 10 * GiB, 10 * GiB, 20 * GiB, 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := planTestSnapshot()
			s.Account.UserUploaded, s.Account.UserDownloaded = 24*GiB, test.account
			s.Assessment.Downloaded = test.reported
			s.Torrents = []*client.Torrent{planTestRetained(s, 90, 10*GiB, test.complete, true)}
			s.Torrents[0].Meta["aend"], s.Torrents[0].Meta["dend"] = 10*GiB, 20*GiB
			p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", 3*GiB, true)}, niceptTestOptions(), 0)
			if p.Pool.ChargedCommitted != 10*GiB || p.PendingCharged != test.pending || p.ChargedBudget != test.budget {
				t.Fatalf("charged commitment not fully reserved: %+v", p)
			}
			want := 0
			if test.budget >= 3*GiB {
				want = 1
			}
			if len(p.Candidates) != want {
				t.Fatalf("got %d candidates, want %d", len(p.Candidates), want)
			}
		})
	}
	s := planTestSnapshot()
	s.Account.UserUploaded = 1000 * GiB
	s.Torrents = []*client.Torrent{planTestRetained(s, 90, 200*GiB, 200*GiB, true)}
	p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, true)}, niceptTestOptions(), 0)
	if p.RemainingTarget != 0 || p.PendingCharged != 200*GiB || len(p.Candidates) != 0 {
		t.Fatalf("committed target must prevent duplicate counted downloads while reporting lags: %+v", p)
	}
}

func TestBuildPlanReservesChargedDownloadsAboveExistingAssessmentProgress(t *testing.T) {
	for _, completed := range []int64{0, 4 * GiB, 5 * GiB} {
		t.Run(fmt.Sprint("locally completed ", completed), func(t *testing.T) {
			s := planTestSnapshot()
			s.Assessment.Downloaded = 190 * GiB
			s.Account.UserUploaded, s.Account.UserDownloaded = 234*GiB, 190*GiB
			committed := planTestRetained(s, 90, 5*GiB, completed, true)
			committed.Meta["aend"], committed.Meta["dend"] = 195*GiB, 195*GiB
			s.Torrents = []*client.Torrent{committed}
			p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", 5*GiB, true)}, niceptTestOptions(), 0)
			if p.PendingCharged != 5*GiB || p.ChargedBudget != 0 || p.RemainingTarget != 5*GiB || len(p.Candidates) != 0 {
				t.Fatalf("existing 190GiB must not hide an unreported 5GiB commitment: %+v", p)
			}
		})
	}
	// Once the account includes the previous commitment and new upload supports
	// the final 5GiB, admission must fill the target only once in this batch.
	s := planTestSnapshot()
	s.Assessment.Downloaded = 195 * GiB
	s.Account.UserUploaded, s.Account.UserDownloaded = 240*GiB, 195*GiB
	committed := planTestRetained(s, 90, 5*GiB, 5*GiB, true)
	committed.Meta["aend"], committed.Meta["dend"] = 195*GiB, 195*GiB
	s.Torrents = []*client.Torrent{committed}
	p := requirePlan(t, s, []*site.Torrent{
		planTestCandidate("1", 5*GiB, true), planTestCandidate("2", 5*GiB, true),
	}, niceptTestOptions(), 0)
	if p.PendingCharged != 0 || p.RemainingTarget != 5*GiB || len(p.Candidates) != 1 {
		t.Fatalf("the final counted target must not be spent twice: %+v", p)
	}
}

func TestBuildPlanLegacyChargedMetadataCannotUseUnrelatedSiteProgress(t *testing.T) {
	s := planTestSnapshot()
	s.Assessment.Downloaded = 100 * GiB
	s.Account.UserUploaded, s.Account.UserDownloaded = 132*GiB, 100*GiB
	s.Torrents = []*client.Torrent{planTestRetained(s, 90, 10*GiB, 10*GiB, true)}
	p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", 5*GiB, true)}, niceptTestOptions(), 0)
	if p.PendingCharged != 10*GiB || p.ChargedBudget != 0 || p.RemainingTarget != 90*GiB || len(p.Candidates) != 0 {
		t.Fatalf("unanchored charged tasks need a full conservative reservation: %+v", p)
	}
}

func TestInspectPoolAccountsForManualAndPausedTasks(t *testing.T) {
	s := planTestSnapshot()
	manual := planTestRetained(s, 1, 10*GiB, 4*GiB, false)
	manual.Category, manual.Tags, manual.Meta = "manual", []string{"site:nicept"}, nil
	manual.State = "paused"
	charged := planTestRetained(s, 2, 6*GiB, 6*GiB, true)
	other := planTestRetained(s, 3, 100*GiB, 0, true)
	other.Category = "assessment-other"
	p := InspectPool([]*client.Torrent{nil, manual, charged, other}, s.SiteName, s.Assessment.StartsAt, niceptTestOptions().Policy, nil)
	if p.Count != 2 || p.Size != 16*GiB || p.FreeSize != 10*GiB || p.Downloading != 1 ||
		p.ChargedCommitted != 6*GiB || p.ChargedRemaining != 6*GiB || p.LocalOpenHR != 1 || !p.IDs["2"] {
		t.Fatalf("manual task or paused obligation was omitted from retained pool: %+v", p)
	}
}

func TestBuildPlanAccumulatesBatchBudgets(t *testing.T) {
	for _, test := range []struct {
		name   string
		setup  func(*Snapshot)
		size   int64
		charge bool
		want   int
	}{
		{"free pool", func(s *Snapshot) {
			s.Torrents = []*client.Torrent{planTestRetained(*s, 90, 95*GiB, 95*GiB, false)}
		}, 3 * GiB, false, 1},
		{"charged ratio", func(s *Snapshot) {
			s.Account.UserUploaded = 12 * GiB
			s.Account.UserDownloaded = 2 * GiB
		}, 5 * GiB, true, 1},
		{"retained total quota", func(s *Snapshot) {
			s.Assessment.DownloadedRequired, s.Assessment.Downloaded = 400*GiB, 220*GiB
			s.Account.UserUploaded = 1000 * GiB
			s.Torrents = []*client.Torrent{
				planTestRetained(*s, 90, 92*GiB, 92*GiB, false),
				planTestRetained(*s, 91, 220*GiB, 220*GiB, true),
			}
			s.Torrents[1].Meta["aend"], s.Torrents[1].Meta["dend"] = 220*GiB, 220*GiB
		}, 5 * GiB, true, 1},
		{"retained count", func(s *Snapshot) {
			for id := int64(1); id <= 79; id++ {
				s.Torrents = append(s.Torrents, planTestRetained(*s, id, MinBonusTorrentSize, MinBonusTorrentSize, false))
			}
		}, GiB, false, 1},
		{"real available space", func(s *Snapshot) { s.Client.FreeSpaceOnDisk = 5 * GiB }, 3 * GiB, false, 1},
		{"concurrent slots", func(s *Snapshot) {
			s.Torrents = []*client.Torrent{planTestRetained(*s, 90, GiB, 0, false)}
		}, GiB, false, 1},
		{"site H&R headroom", func(s *Snapshot) { s.HnR.Inspecting = 15 }, GiB, false, 1},
		{"lower site H&R limit", func(s *Snapshot) { s.HnR.Limit, s.HnR.Inspecting = 10, 7 }, GiB, false, 1},
		{"two valid additions", func(s *Snapshot) {}, GiB, false, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := planTestSnapshot()
			test.setup(&s)
			p := requirePlan(t, s, []*site.Torrent{
				planTestCandidate("1001", test.size, test.charge), planTestCandidate("1002", test.size, test.charge),
				planTestCandidate("1003", test.size, test.charge),
			}, niceptTestOptions(), 0)
			if len(p.Candidates) != test.want {
				t.Fatalf("batch exceeded %s allowance: got %d, want %d; plan=%+v", test.name, len(p.Candidates), test.want, p)
			}
		})
	}
}

func TestBuildPlanRetainedQuotaIncludesFreeAndChargedPools(t *testing.T) {
	s := planTestSnapshot()
	s.Assessment.Downloaded = 220 * GiB
	s.Torrents = []*client.Torrent{
		planTestRetained(s, 90, 95*GiB, 95*GiB, false),
		planTestRetained(s, 91, 220*GiB, 220*GiB, true),
	}
	p := requirePlan(t, s, []*site.Torrent{
		planTestCandidate("1", 5*GiB, false), planTestCandidate("2", 6*GiB, false),
	}, niceptTestOptions(), 0)
	if p.Pool.Size != 315*GiB || len(p.Candidates) != 1 || p.Candidates[0].Size != 5*GiB {
		t.Fatalf("combined retained quota must admit exactly the final 5GiB: %+v", p)
	}
	s.Torrents = append(s.Torrents, planTestRetained(s, 92, 5*GiB, 5*GiB, false))
	p = requirePlan(t, s, []*site.Torrent{planTestCandidate("3", GiB, false)}, niceptTestOptions(), 0)
	requireStoppedPlan(t, p, "disk quota")
}

func TestBuildPlanStopConditions(t *testing.T) {
	for name, test := range map[string]struct {
		setup  func(*Snapshot)
		reason string
	}{
		"all four met": {func(s *Snapshot) {
			s.Assessment.Uploaded, s.Assessment.Downloaded = 200*GiB, 200*GiB
			s.Assessment.SeedHours, s.Assessment.Bonus = 200, 30000
		}, "targets met"},
		"not started": {func(s *Snapshot) { s.Now = s.Assessment.StartsAt - 1 }, "not started"},
		"deadline":    {func(s *Snapshot) { s.Now = s.Assessment.EndsAt }, "deadline reached"},
		"224 hours left": {func(s *Snapshot) {
			s.Assessment.EndsAt = s.Now + 224*3600
		}, "too close to deadline"},
		"NoAdd":         {func(s *Snapshot) { s.Client.NoAdd = true }, "NoAdd"},
		"unknown space": {func(s *Snapshot) { s.Client.FreeSpaceOnDisk = -1 }, "unknown"},
		"unmet H&R":     {func(s *Snapshot) { s.HnR.Unreached = 1 }, "unmet H&R"},
		"site H&R full": {func(s *Snapshot) { s.HnR.Inspecting = 16 }, "H&R admission"},
		"site plus untriggered H&R": {func(s *Snapshot) {
			s.HnR.Inspecting = 15
			s.Torrents = []*client.Torrent{planTestRetained(*s, 90, GiB, GiB/2, false)}
		}, "H&R admission"},
		"paused and error downloads": {func(s *Snapshot) {
			a, b := planTestRetained(*s, 90, GiB, 0, false), planTestRetained(*s, 91, GiB, 0, false)
			a.State, b.State = "paused", "error"
			s.Torrents = []*client.Torrent{a, b}
		}, "concurrency"},
		"retained count": {func(s *Snapshot) {
			for id := int64(1); id <= 80; id++ {
				s.Torrents = append(s.Torrents, planTestRetained(*s, id, MinBonusTorrentSize, MinBonusTorrentSize, false))
			}
		}, "torrent-count"},
		"local H&R full": {func(s *Snapshot) {
			for id := int64(1); id <= 16; id++ {
				torrent := planTestRetained(*s, id, GiB, GiB, false)
				torrent.SeedingTime, torrent.Uploaded = 0, 0
				s.Torrents = append(s.Torrents, torrent)
			}
		}, "H&R admission"},
	} {
		t.Run(name, func(t *testing.T) {
			s := planTestSnapshot()
			test.setup(&s)
			p := requirePlan(t, s, []*site.Torrent{planTestCandidate("100", GiB, false)}, niceptTestOptions(), 0)
			requireStoppedPlan(t, p, test.reason)
		})
	}
	s := planTestSnapshot()
	s.Assessment.EndsAt = s.Now + 224*3600 + 1
	p := requirePlan(t, s, []*site.Torrent{planTestCandidate("1", GiB, false)}, niceptTestOptions(), 0)
	if len(p.Candidates) != 1 {
		t.Fatalf("one second outside the seeding margin should remain eligible: %+v", p)
	}
}

func TestBuildPlanSpaceReserveAndSingleReclamationCandidate(t *testing.T) {
	s := planTestSnapshot()
	s.Client.FreeSpaceOnDisk, s.Client.UnfinishedSize = 20*GiB, 10*GiB
	candidates := []*site.Torrent{planTestCandidate("1", 3*GiB, false), planTestCandidate("2", 3*GiB, false)}
	p := requirePlan(t, s, candidates, niceptTestOptions(), 5*GiB)
	if p.AvailableSpace != 5*GiB || len(p.Candidates) != 1 {
		t.Fatalf("unfinished commitments and disk reserve must both count: %+v", p)
	}
	s.Client.FreeSpaceOnDisk = 0
	p = requirePlan(t, s, candidates, niceptTestOptions(), 0)
	if p.AvailableSpace != 0 || len(p.Candidates) != 1 {
		t.Fatalf("only one reclamation candidate may survive with no real space: %+v", p)
	}
}

func TestBuildPlanRejectsInvalidLimitsAndSnapshots(t *testing.T) {
	for name, mutate := range map[string]func(*Options){
		"three downloads":   func(o *Options) { o.MaxDownloading = 3 },
		"seventeen open HR": func(o *Options) { o.MaxOpenHR = 17 },
		"ratio below floor": func(o *Options) { o.MinRatio = 1.19 },
		"NaN ratio":         func(o *Options) { o.MinRatio = math.NaN() },
		"infinite ratio":    func(o *Options) { o.MinRatio = math.Inf(1) },
		"quota below free":  func(o *Options) { o.MaxDiskSize = o.FreePoolSize - 1 },
		"tiny free pool":    func(o *Options) { o.FreePoolSize = MinBonusTorrentSize - 1 },
		"tiny maximum size": func(o *Options) { o.TorrentMaxSize = MinBonusTorrentSize - 1 },
		"negative deadline": func(o *Options) { o.DeadlineMargin = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			o := niceptTestOptions()
			mutate(&o)
			if p, err := BuildPlan(planTestSnapshot(), nil, o, 0); err == nil || p != nil {
				t.Fatalf("invalid limits must fail closed: %+v, %v", p, err)
			}
		})
	}
	for name, mutate := range map[string]func(*Snapshot){
		"no assessment":           func(s *Snapshot) { s.Assessment = nil },
		"no account":              func(s *Snapshot) { s.Account = nil },
		"no H&R":                  func(s *Snapshot) { s.HnR = nil },
		"no client":               func(s *Snapshot) { s.Client = nil },
		"invalid range":           func(s *Snapshot) { s.Assessment.EndsAt = s.Assessment.StartsAt },
		"NaN seed target":         func(s *Snapshot) { s.Assessment.SeedHoursRequired = math.NaN() },
		"infinite bonus target":   func(s *Snapshot) { s.Assessment.BonusRequired = math.Inf(1) },
		"NaN seed progress":       func(s *Snapshot) { s.Assessment.SeedHours = math.NaN() },
		"infinite bonus progress": func(s *Snapshot) { s.Assessment.Bonus = math.Inf(1) },
		"negative traffic":        func(s *Snapshot) { s.Assessment.Downloaded = -1 },
		"negative account upload": func(s *Snapshot) { s.Account.UserUploaded = -1 },
		"negative H&R":            func(s *Snapshot) { s.HnR.Inspecting = -1 },
		"no H&R headroom":         func(s *Snapshot) { s.HnR.Limit = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			s := planTestSnapshot()
			mutate(&s)
			if p, err := BuildPlan(s, nil, niceptTestOptions(), 0); err == nil || p != nil {
				t.Fatalf("invalid snapshot must fail closed: %+v, %v", p, err)
			}
		})
	}
}

func TestBuildPlanDeduplicatesAndLeavesEveryTaskUnchanged(t *testing.T) {
	s := planTestSnapshot()
	s.Account.UserUploaded = 100 * GiB
	s.Torrents = []*client.Torrent{planTestRetained(s, 90, GiB, GiB, false)}
	candidates := []*site.Torrent{
		planTestCandidate("90", GiB, true), planTestCandidate("1", GiB, false),
		planTestCandidate("2", GiB, true), planTestCandidate("2", GiB, true),
	}
	before, err := json.Marshal(struct {
		Snapshot   Snapshot
		Candidates []*site.Torrent
	}{s, candidates})
	if err != nil {
		t.Fatal(err)
	}
	p := requirePlan(t, s, candidates, niceptTestOptions(), 0)
	var ids []string
	for _, candidate := range p.Candidates {
		ids = append(ids, candidate.Id)
	}
	if !reflect.DeepEqual(ids, []string{"nicept.2", "nicept.1"}) {
		t.Fatalf("must skip retained IDs, deduplicate this batch and prioritize counted target: %v", ids)
	}
	after, err := json.Marshal(struct {
		Snapshot   Snapshot
		Candidates []*site.Torrent
	}{s, candidates})
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("planning changed a retained task, client setting, assessment or candidate")
	}
}

func TestBuildPlanExtremeSiteHnRCountCannotWrapAround(t *testing.T) {
	s := planTestSnapshot()
	s.HnR.Inspecting = math.MaxInt
	s.Torrents = []*client.Torrent{planTestRetained(s, 90, GiB, 0, false)}
	p, err := BuildPlan(s, []*site.Torrent{planTestCandidate("1", GiB, false)}, niceptTestOptions(), 0)
	if err == nil && (p == nil || len(p.Candidates) != 0) {
		t.Fatalf("an extreme reported H&R count must reject admission rather than wrap: %+v", p)
	}
}

func TestBuildPlanExtremeSeedTargetCannotDisableDeadlineMargin(t *testing.T) {
	s := planTestSnapshot()
	s.Assessment.SeedHoursRequired = math.MaxFloat64
	p, err := BuildPlan(s, []*site.Torrent{planTestCandidate("1", GiB, false)}, niceptTestOptions(), 0)
	if err == nil && (p == nil || len(p.Candidates) != 0) {
		t.Fatalf("an impossible seed-hour target must reject admission rather than overflow its time margin: %+v", p)
	}
}
