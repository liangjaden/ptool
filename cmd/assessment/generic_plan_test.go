package assessment

import (
	"reflect"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

func genericPlanPolicy() site.AssessmentPolicy {
	return site.AssessmentPolicy{
		MinTorrentSize: 100 << 20, MaxTorrentSize: 2 * GiB,
		FreePoolSize: 2 * GiB, MaxDiskSize: 4 * GiB,
		MaxTorrents: 12, MaxDownloading: 3, MaxOpenHR: 0,
		MinRatio: 1.1, UploadLimit: 4_000_000,
		MinPromotionSeconds: 3600, DeadlineBufferSeconds: 3600,
	}
}

func genericPlanSnapshot(requirements ...site.AssessmentRequirement) Snapshot {
	const now int64 = 1800000000
	return Snapshot{
		Now: now, SiteName: "generic-other",
		Assessment: &site.Assessment{
			Name: "other newcomer requirements", StartsAt: now - 3600, EndsAt: now + 30*24*3600,
			Requirements: requirements,
		},
		Account: &site.Status{UserUploaded: 100 * GiB},
		Client:  &client.Status{FreeSpaceOnDisk: 20 * GiB},
	}
}

func genericPlanCandidate(id string, charged bool) *site.Torrent {
	multiplier := float64(0)
	if charged {
		multiplier = 1
	}
	return &site.Torrent{
		Id: "generic-other." + id, Size: 200 << 20,
		UploadMultiplier: 1, DownloadMultiplier: multiplier,
		Seeders: 5, Leechers: 10,
	}
}

func TestGenericPlanUsesPresentRequirementsAndOptionalHnR(t *testing.T) {
	for _, test := range []struct {
		name    string
		key     string
		target  float64
		charged bool
	}{
		{"upload only", site.AssessmentRequirementUpload, float64(GiB), false},
		{"counted download only", site.AssessmentRequirementDownload, float64(GiB), true},
		{"seed time only", site.AssessmentRequirementSeedHours, 48, false},
		{"bonus only", site.AssessmentRequirementBonus, 1000, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := genericPlanSnapshot(site.AssessmentRequirement{Key: test.key, Required: test.target})
			p := requirePlan(t, s, []*site.Torrent{genericPlanCandidate("1", test.charged)},
				optionsFromPolicy(genericPlanPolicy()), 0)
			if len(p.Candidates) != 1 || p.OpenHR != 0 {
				t.Fatalf("site subset should work without four metrics or H&R counters: %+v", p)
			}
		})
	}
}

func TestGenericPlanRequiresHnREvidenceOnlyWhenPolicyRequiresIt(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
	policy := genericPlanPolicy()
	policy.RequiresHnR, policy.MaxOpenHR = true, 4
	policy.LocalHRSeedSeconds, policy.LocalHRRatio = 24*3600, 2
	if _, err := BuildPlan(s, []*site.Torrent{genericPlanCandidate("1", false)}, optionsFromPolicy(policy), 0); err == nil {
		t.Fatal("H&R-required policy must reject an absent site H&R snapshot")
	}
	s.HnR = &site.AssessmentHnR{Limit: 10}
	p := requirePlan(t, s, []*site.Torrent{genericPlanCandidate("1", false)}, optionsFromPolicy(policy), 0)
	if len(p.Candidates) != 1 {
		t.Fatalf("valid H&R evidence should permit otherwise safe admission: %+v", p)
	}
}

func TestGenericPlanRejectsUnexpectedHnRWithoutHnRPolicy(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
	candidate := genericPlanCandidate("1", false)
	candidate.HasHnR = true
	p := requirePlan(t, s, []*site.Torrent{candidate}, optionsFromPolicy(genericPlanPolicy()), 0)
	if len(p.Candidates) != 0 {
		t.Fatalf("non-H&R policy cannot verify a candidate carrying an unexpected H&R obligation: %+v", p)
	}
}

func TestGenericPlanDoesNotAdmitCountedTrafficWithoutDownloadTarget(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
	p := requirePlan(t, s, []*site.Torrent{genericPlanCandidate("charged", true), genericPlanCandidate("free", false)},
		optionsFromPolicy(genericPlanPolicy()), 0)
	if len(p.Candidates) != 1 || p.Candidates[0].DownloadMultiplier != 0 || p.RemainingTarget != 0 {
		t.Fatalf("upload credit alone must not authorize pointless counted obligations: %+v", p)
	}
}

func TestGenericPlanHonorsDifferentSiteLimits(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
	policy := genericPlanPolicy()
	p := requirePlan(t, s, []*site.Torrent{
		genericPlanCandidate("1", false), genericPlanCandidate("2", false), genericPlanCandidate("3", false),
	}, optionsFromPolicy(policy), 0)
	if len(p.Candidates) != 3 {
		t.Fatalf("adapter policy should allow three 200MiB tasks rather than NicePT's 2/600MiB guards: %+v", p)
	}
	// A different site's ratio floor is also taken from its policy. At 1.1,
	// just over 11GiB upload permits 1GiB more after 9GiB charged; 1.2 would not.
	s = genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementDownload, Required: float64(GiB)})
	s.Account.UserUploaded, s.Account.UserDownloaded = 11*GiB+(1<<20), 9*GiB
	candidate := genericPlanCandidate("counted", true)
	candidate.Size = GiB
	p = requirePlan(t, s, []*site.Torrent{candidate}, optionsFromPolicy(policy), 0)
	if len(p.Candidates) != 1 {
		t.Fatalf("ratio1.1 policy must not inherit NicePT's ratio1.2 minimum: %+v", p)
	}
}

func TestGenericPlanHoldsUnsupportedUnmetRequirements(t *testing.T) {
	for _, met := range []bool{false, true} {
		custom := site.AssessmentRequirement{Key: "site_forum_posts", Required: 2}
		if met {
			custom.Current = 2
		}
		s := genericPlanSnapshot(
			site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)}, custom,
		)
		p := requirePlan(t, s, []*site.Torrent{genericPlanCandidate("1", false)}, optionsFromPolicy(genericPlanPolicy()), 0)
		if !met && (len(p.Candidates) != 0 || !strings.Contains(p.Reason, "unsupported")) {
			t.Fatalf("unimplemented site actions must remain an explicit Hold: %+v", p)
		}
		if met && len(p.Candidates) != 1 {
			t.Fatalf("already met extra site requirement must not block supported remaining work: %+v", p)
		}
	}
}

func TestGenericPlanPoolOwnershipIsSiteSpecific(t *testing.T) {
	s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
	s.Torrents = []*client.Torrent{
		{Category: client.AssessmentCategoryPrefix + s.SiteName, Size: 200 << 20, SizeTotal: 200 << 20,
			SizeCompleted: 200 << 20, Meta: map[string]int64{"id": 90, "astart": s.Assessment.StartsAt}},
		// A cross-seed task for the same site is not assessment-owned merely
		// because it carries the site association tag.
		{Category: "_iyuu", Tags: []string{"_xseed", "site:" + s.SiteName}, Size: 300 << 20, SizeTotal: 300 << 20,
			SizeCompleted: 300 << 20},
		// An unrelated NicePT tracker must not silently join every site's pool.
		{Category: "manual", TrackerDomain: "tracker.nicept.net", TrackerBaseDomain: "nicept.net"},
		// Post-assessment ordinary work keeps its own brush lifecycle.
		{Category: config.BRUSH_CAT, Tags: []string{"site:" + s.SiteName, "_post_assessment"}},
	}
	p := requirePlan(t, s, []*site.Torrent{genericPlanCandidate("1", false)}, optionsFromPolicy(genericPlanPolicy()), 0)
	if p.Pool.Count != 1 || p.Pool.Size != 200<<20 || len(p.Candidates) != 1 {
		t.Fatalf("foreign trackers and graduated ordinary tasks must stay outside retained pool: %+v", p)
	}
}

func TestGenericPlanDeadlineUsesOnlyPresentSeedTarget(t *testing.T) {
	for _, withSeedTarget := range []bool{false, true} {
		s := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
		s.Assessment.EndsAt = s.Now + 2*3600
		if withSeedTarget {
			s.Assessment.Requirements = append(s.Assessment.Requirements,
				site.AssessmentRequirement{Key: site.AssessmentRequirementSeedHours, Required: 4})
		}
		p := requirePlan(t, s, []*site.Torrent{genericPlanCandidate("1", false)}, optionsFromPolicy(genericPlanPolicy()), 0)
		if withSeedTarget {
			requireStoppedPlan(t, p, "deadline")
		} else if len(p.Candidates) != 1 {
			t.Fatalf("upload-only site must not inherit a nonexistent seed-hour deadline guard: %+v", p)
		}
	}
}

type genericCandidatesSite struct {
	site.Site
	calls      int
	pages      int
	candidates []*site.Torrent
}

func (s *genericCandidatesSite) GetName() string { return "generic-other" }

func (s *genericCandidatesSite) GetSiteConfig() *config.SiteConfigStruct {
	return &config.SiteConfigStruct{}
}

func (s *genericCandidatesSite) GetAssessmentCandidates(pages int) ([]*site.Torrent, error) {
	s.calls++
	s.pages = pages
	return s.candidates, nil
}

func TestGenericCandidateProviderOwnsSitePaging(t *testing.T) {
	candidate := genericPlanCandidate("1", false)
	si := &genericCandidatesSite{candidates: []*site.Torrent{candidate}}
	got, err := fetchCandidates(si, 2)
	if err != nil || si.calls != 1 || si.pages != 2 || len(got) != 1 || got[0] != candidate {
		t.Fatalf("common workflow must delegate paging instead of calling NexusPHP list URLs: got=%v calls=%d pages=%d err=%v",
			got, si.calls, si.pages, err)
	}
}

func TestGenericCandidateRejectsConflictingHnRRecords(t *testing.T) {
	first := genericPlanCandidate("1", false)
	second := *first
	second.HasHnR = true
	for _, records := range [][]*site.Torrent{{first, &second}, {&second, first}} {
		if got := currentCandidate(records, first.ID()); got != nil {
			t.Fatalf("conflicting H&R obligations must not depend on listing order: %+v", got)
		}
	}
}

type genericSnapshotSite struct {
	site.Site
	assessment *site.Assessment
	account    *site.Status
	calls      []string
}

func (s *genericSnapshotSite) GetName() string { return "generic-other" }

func (s *genericSnapshotSite) GetSiteConfig() *config.SiteConfigStruct {
	return &config.SiteConfigStruct{AssessmentEnabled: true, Timezone: "UTC"}
}

func (s *genericSnapshotSite) GetAssessmentPolicy() (site.AssessmentPolicy, error) {
	return genericPlanPolicy(), nil
}

func (s *genericSnapshotSite) GetAssessment() (*site.Assessment, error) {
	s.calls = append(s.calls, "assessment")
	return s.assessment, nil
}

func (s *genericSnapshotSite) PurgeCache() { s.calls = append(s.calls, "purge") }

func (s *genericSnapshotSite) GetStatus() (*site.Status, error) {
	s.calls = append(s.calls, "account")
	return s.account, nil
}

type genericSnapshotUnusedHnRSite struct {
	*genericSnapshotSite
	t *testing.T
}

func (s *genericSnapshotUnusedHnRSite) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	s.t.Fatal("non-H&R policy must not invoke combined H&R state collection")
	return nil, nil, nil
}

func (s *genericSnapshotUnusedHnRSite) GetAssessmentHnR() (*site.AssessmentHnR, error) {
	s.t.Fatal("non-H&R policy must not require unrelated H&R counters")
	return nil, nil
}

type genericSnapshotClient struct {
	client.Client
	status   *client.Status
	torrents []*client.Torrent
	calls    []string
}

func (c *genericSnapshotClient) PurgeCache() { c.calls = append(c.calls, "purge") }

func (c *genericSnapshotClient) GetStatus() (*client.Status, error) {
	c.calls = append(c.calls, "status")
	return c.status, nil
}

func (c *genericSnapshotClient) GetTorrents(state, category string, full bool) ([]*client.Torrent, error) {
	c.calls = append(c.calls, "torrents")
	return c.torrents, nil
}

func TestGenericSnapshotDoesNotRequireHnRCapabilities(t *testing.T) {
	for _, offersUnusedHnR := range []bool{false, true} {
		name := "without H&R capabilities"
		if offersUnusedHnR {
			name = "ignores unused H&R capabilities"
		}
		t.Run(name, func(t *testing.T) {
			source := genericPlanSnapshot(site.AssessmentRequirement{Key: site.AssessmentRequirementUpload, Required: float64(GiB)})
			base := &genericSnapshotSite{assessment: source.Assessment, account: source.Account}
			var si site.Site = base
			if offersUnusedHnR {
				si = &genericSnapshotUnusedHnRSite{genericSnapshotSite: base, t: t}
			} else if _, ok := si.(site.AssessmentHnRProvider); ok {
				t.Fatal("test site must not accidentally offer H&R capabilities")
			}
			ci := &genericSnapshotClient{status: source.Client}
			got, err := readSnapshot(ci, si, genericPlanPolicy())
			if err != nil || got.Assessment != source.Assessment || got.Account != source.Account ||
				got.Client != source.Client || got.HnR != nil || got.SiteName != si.GetName() || got.Now <= 0 {
				t.Fatalf("valid non-H&R site snapshot must succeed without H&R counters: %+v, %v", got, err)
			}
			if !reflect.DeepEqual(base.calls, []string{"assessment", "purge", "account"}) ||
				!reflect.DeepEqual(ci.calls, []string{"purge", "status", "torrents"}) {
				t.Fatalf("unexpected non-H&R snapshot reads: site=%v client=%v", base.calls, ci.calls)
			}
		})
	}
}

type genericProtectionClient struct {
	client.Client
	hashes  []string
	options []*client.TorrentOption
}

func (c *genericProtectionClient) ModifyTorrent(hash string, option *client.TorrentOption, meta map[string]int64) error {
	c.hashes = append(c.hashes, hash)
	c.options = append(c.options, option)
	return nil
}

func TestGenericProtectionKeepsGraduatedBrushTaskOutsideAssessment(t *testing.T) {
	si := &genericSnapshotSite{}
	ci := &genericProtectionClient{}
	torrents := []*client.Torrent{
		{InfoHash: "retained", Category: client.AssessmentCategoryPrefix + si.GetName()},
		{InfoHash: "new-ordinary", Category: config.BRUSH_CAT,
			Tags: []string{"site:" + si.GetName(), client.AssessmentGraduatedBrushTag}},
	}
	if err := protectExisting(ci, si, torrents); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ci.hashes, []string{"retained"}) || len(ci.options) != 1 {
		t.Fatalf("assessment maintenance must not adopt a fresh normal task after handoff: %v", ci.hashes)
	}
	option := ci.options[0]
	if !reflect.DeepEqual(option.Tags, []string{client.AssessmentTag, "nodel"}) ||
		!option.DisableSeedingLimits || option.UploadSpeedLimit != genericPlanPolicy().UploadLimit {
		t.Fatalf("existing non-H&R assessment task still requires its own retention protection: %+v", option)
	}
}
