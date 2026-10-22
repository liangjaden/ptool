package brush

import (
	"errors"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

type brushGateSite struct {
	site.Site
	cfg *config.SiteConfigStruct
}

func (s *brushGateSite) GetSiteConfig() *config.SiteConfigStruct { return s.cfg }

type assessmentBrushGateSite struct {
	brushGateSite
	snapshots []*site.Assessment
	errors    []error
	calls     int
	onFetch   func()
}

func (s *assessmentBrushGateSite) GetAssessment() (*site.Assessment, error) {
	if s.onFetch != nil {
		s.onFetch()
	}
	index := s.calls
	s.calls++
	var assessment *site.Assessment
	var err error
	if len(s.snapshots) > 0 {
		assessment = s.snapshots[min(index, len(s.snapshots)-1)]
	}
	if len(s.errors) > 0 {
		err = s.errors[min(index, len(s.errors)-1)]
	}
	return assessment, err
}

func completedBrushAssessment() *site.Assessment {
	now := util.Now()
	return &site.Assessment{
		StartsAt: now - 7200, EndsAt: now - 3600, UpdatedAt: now,
		UploadedRequired: 10, Uploaded: 10, DownloadedRequired: 10, Downloaded: 10,
		SeedHoursRequired: 1, SeedHours: 1, BonusRequired: 1, Bonus: 1,
	}
}

func TestBrushAssessmentGateLifecycle(t *testing.T) {
	for _, name := range []string{
		"active partial", "passed before deadline", "deadline failed", "ended and passed",
		"empty snapshot", "invalid timestamps", "fetch failure", "legacy opt-in",
	} {
		t.Run(name, func(t *testing.T) {
			assessment := completedBrushAssessment()
			s := &assessmentBrushGateSite{
				brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
				snapshots:     []*site.Assessment{assessment},
			}
			want := false
			switch name {
			case "active partial":
				assessment.EndsAt, assessment.Uploaded = util.Now()+3600, 0
			case "passed before deadline":
				assessment.EndsAt = util.Now() + 3600
			case "deadline failed":
				assessment.Bonus = 0
			case "ended and passed":
				want = true
			case "empty snapshot":
				s.snapshots[0] = nil
			case "invalid timestamps":
				assessment.StartsAt = assessment.EndsAt + 1
			case "fetch failure":
				s.errors = []error{errors.New("https://example.invalid/?cookie=secret")}
			case "legacy opt-in":
				s.cfg.AssessmentEnabled, s.cfg.AssessmentOnly, want = false, true, true
			}
			ready, reason := brushAssessmentReady(s)
			if ready != want || s.calls != 1 || !ready && reason == "" {
				t.Fatalf("ready=%t reason=%q calls=%d, want ready=%t with one fresh query", ready, reason, s.calls, want)
			}
			if strings.Contains(reason, "secret") || strings.Contains(reason, "https:") {
				t.Fatalf("gate retained sensitive source diagnostics: %q", reason)
			}
		})
	}
}

func TestBrushAssessmentGateOnlyQueriesOptedInAccounts(t *testing.T) {
	ordinary := &assessmentBrushGateSite{
		brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{}},
		errors:        []error{errors.New("must never be called")},
	}
	if ready, reason := brushAssessmentReady(ordinary); !ready || ordinary.calls != 0 {
		t.Fatalf("ordinary brush queried assessment: ready=%t reason=%q calls=%d", ready, reason, ordinary.calls)
	}
	unsupported := &brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}}
	if ready, reason := brushAssessmentReady(unsupported); ready || reason == "" {
		t.Fatalf("unsupported opted-in source was allowed: ready=%t reason=%q", ready, reason)
	}
	unsupported.cfg.AssessmentEnabled = false
	if ready, reason := brushAssessmentReady(unsupported); !ready {
		t.Fatalf("ordinary source requires an assessment provider: %q", reason)
	}
}

func TestBrushAssessmentGateCannotBeForced(t *testing.T) {
	originalForce := force
	t.Cleanup(func() { force = originalForce })
	for _, forced := range []bool{false, true} {
		force = forced
		assessment := completedBrushAssessment()
		assessment.EndsAt = util.Now() + 3600
		s := &assessmentBrushGateSite{
			brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
			snapshots:     []*site.Assessment{assessment},
		}
		mutated := false
		allowed, err := executeBrushMutation(s, func() error { mutated = true; return nil })
		if allowed || mutated || err == nil {
			t.Fatalf("force=%t bypassed the assessment gate: allowed=%t mutated=%t err=%v", forced, allowed, mutated, err)
		}
	}
}

func TestBrushMutationRechecksAssessmentAfterPlanning(t *testing.T) {
	for _, operation := range []string{"delete", "stall", "resume", "modify", "add"} {
		for _, failure := range []string{"new active cycle", "fetch failure"} {
			t.Run(operation+"/"+failure, func(t *testing.T) {
				passed := completedBrushAssessment()
				active := completedBrushAssessment()
				active.EndsAt = util.Now() + 3600
				s := &assessmentBrushGateSite{
					brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
					snapshots:     []*site.Assessment{passed, active},
				}
				if failure == "fetch failure" {
					s.errors = []error{nil, errors.New("read failed with authenticated URL")}
				}
				if ready, reason := brushAssessmentReady(s); !ready {
					t.Fatalf("initial planning gate failed: %s", reason)
				}
				mutated := false
				allowed, err := executeBrushMutation(s, func() error { mutated = true; return nil })
				if allowed || mutated || err == nil || s.calls != 2 {
					t.Fatalf("stale plan executed %s: allowed=%t mutated=%t calls=%d err=%v", operation, allowed, mutated, s.calls, err)
				}
			})
		}
	}
}

func TestBrushMutationPreservesOrdinaryClientErrors(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		s := &assessmentBrushGateSite{
			brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: enabled}},
			snapshots:     []*site.Assessment{completedBrushAssessment()},
		}
		clientErr := errors.New("client rejected operation")
		allowed, err := executeBrushMutation(s, func() error { return clientErr })
		if !allowed || !errors.Is(err, clientErr) {
			t.Fatalf("enabled=%t changed client error semantics: allowed=%t err=%v", enabled, allowed, err)
		}
	}
}

type policyBrushGateSite struct {
	assessmentBrushGateSite
	policy    site.AssessmentPolicy
	policyErr error
}

func (s *policyBrushGateSite) GetAssessmentPolicy() (site.AssessmentPolicy, error) {
	return s.policy, s.policyErr
}

type hnrBrushGateSite struct {
	policyBrushGateSite
	hnr      *site.AssessmentHnR
	hnrErr   error
	hnrCalls int
}

func (s *hnrBrushGateSite) GetAssessmentHnR() (*site.AssessmentHnR, error) {
	s.hnrCalls++
	return s.hnr, s.hnrErr
}

type combinedBrushGateSite struct {
	hnrBrushGateSite
	stateCalls int
}

func (s *combinedBrushGateSite) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	s.stateCalls++
	return s.snapshots[0], s.hnr, s.hnrErr
}

func TestBrushHandoffChecksRequiredHnR(t *testing.T) {
	for _, name := range []string{"combined clear", "fallback clear", "unmet", "unknown", "invalid", "fetch failure", "policy failure", "invalid policy", "unsupported"} {
		t.Run(name, func(t *testing.T) {
			s := &combinedBrushGateSite{hnrBrushGateSite: hnrBrushGateSite{
				policyBrushGateSite: policyBrushGateSite{
					assessmentBrushGateSite: assessmentBrushGateSite{
						brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
						snapshots:     []*site.Assessment{completedBrushAssessment()},
					},
					policy: site.AssessmentPolicy{
						MinTorrentSize: 1, MaxTorrentSize: 10, MaxDiskSize: 100,
						MaxTorrents: 10, MaxDownloading: 2, MaxOpenHR: 16,
						MinRatio: 1.2, UploadLimit: 100, RequiresHnR: true,
					},
				},
				hnr: &site.AssessmentHnR{Limit: 20, UpdatedAt: util.Now()},
			}}
			var source site.Site = s
			want := false
			switch name {
			case "combined clear":
				want = true
			case "fallback clear":
				source, want = &s.hnrBrushGateSite, true
			case "unmet":
				s.hnr.Unreached = 1
			case "unknown":
				s.hnr = nil
			case "invalid":
				s.hnr.Limit = 0
			case "fetch failure":
				s.hnrErr = errors.New("https://private.invalid/?cookie=secret")
			case "policy failure":
				s.policyErr = errors.New("private policy error secret")
			case "invalid policy":
				s.policy.MaxDownloading = 0
			case "unsupported":
				source = &s.policyBrushGateSite
			}
			ready, reason := brushAssessmentReady(source)
			if ready != want || !ready && reason == "" || strings.Contains(reason, "secret") {
				t.Fatalf("ready=%t reason=%q want=%t", ready, reason, want)
			}
			if name == "combined clear" && (s.stateCalls != 1 || s.calls != 0 || s.hnrCalls != 0) {
				t.Fatalf("combined evidence was mixed with separate reads: state=%d assessment=%d H&R=%d", s.stateCalls, s.calls, s.hnrCalls)
			}
			if name == "fallback clear" && (s.stateCalls != 0 || s.calls != 1 || s.hnrCalls != 1) {
				t.Fatalf("fallback did not obtain both fresh snapshots: state=%d assessment=%d H&R=%d", s.stateCalls, s.calls, s.hnrCalls)
			}
		})
	}
}

func TestBrushFinalClientProtectionFollowsSiteProof(t *testing.T) {
	for _, name := range []string{"allowed", "new nodel", "new category", "NoDel", "status failure", "snapshot failure"} {
		t.Run(name, func(t *testing.T) {
			ci := &additionSpaceClient{
				status: &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB},
				torrents: []*client.Torrent{{
					InfoHash: "target", Category: config.BRUSH_CAT,
				}},
			}
			si := &assessmentBrushGateSite{
				brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
				snapshots:     []*site.Assessment{completedBrushAssessment()},
				onFetch: func() {
					ci.calls = append(ci.calls, "assessment")
					switch name {
					case "new nodel":
						ci.torrents[0].Tags = []string{config.TORRENT_NODEL_TAG}
					case "new category":
						ci.torrents[0].Category = "manual"
					case "NoDel":
						ci.status.NoDel = true
					case "status failure":
						ci.statusErr = errors.New("unavailable")
					case "snapshot failure":
						ci.torrentsErr = errors.New("unavailable")
					}
				},
			}
			mutated := false
			allowed, err := executeBrushMutation(si, func() error {
				targets, err := refreshBrushMutationTargets(ci, si, []string{"target"}, true)
				if err != nil || len(targets) == 0 {
					return err
				}
				mutated = true
				return nil
			})
			if !allowed || mutated != (name == "allowed") || len(ci.calls) < 3 || ci.calls[0] != "assessment" || ci.calls[1] != "purge" {
				t.Fatalf("stale client state used: allowed=%t mutated=%t calls=%v err=%v", allowed, mutated, ci.calls, err)
			}
		})
	}
}

func TestBrushFinalAdditionSpaceFollowsSiteProof(t *testing.T) {
	for _, name := range []string{"allowed", "disk consumed", "unknown space", "duplicate", "new NoAdd", "forced NoAdd", "new root"} {
		t.Run(name, func(t *testing.T) {
			ci := &additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB}}
			si := &assessmentBrushGateSite{
				brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
				snapshots:     []*site.Assessment{completedBrushAssessment()},
				onFetch: func() {
					ci.calls = append(ci.calls, "assessment")
					switch name {
					case "disk consumed":
						ci.status.FreeSpaceOnDisk = brushTestGiB
					case "unknown space":
						ci.status.FreeSpaceOnDisk = -1
					case "duplicate":
						ci.torrents = []*client.Torrent{{InfoHash: "target"}}
					case "new NoAdd", "forced NoAdd":
						ci.status.NoAdd = true
					case "new root":
						ci.rootExists = true
					}
				},
			}
			mutated := false
			allowed, err := executeBrushMutation(si, func() error {
				_, err := verifyBrushAdditionSpace(ci, map[string]int64{}, 5*brushTestGiB,
					&torrentutil.TorrentMeta{InfoHash: "target", Size: 10 * brushTestGiB}, name == "forced NoAdd")
				if err == nil {
					mutated = true
				}
				return err
			})
			want := name == "allowed" || name == "forced NoAdd"
			if !allowed || mutated != want || len(ci.calls) < 4 || ci.calls[0] != "assessment" || ci.calls[1] != "purge" {
				t.Fatalf("stale disk snapshot used: allowed=%t mutated=%t calls=%v err=%v", allowed, mutated, ci.calls, err)
			}
		})
	}
}
