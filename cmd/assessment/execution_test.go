package assessment

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type snapshotCauseSite struct {
	site.Site
	assessmentErr error
	hnrErr        error
	hnrCalls      int
}

func (s *snapshotCauseSite) GetAssessment() (*site.Assessment, error) {
	return &site.Assessment{}, s.assessmentErr
}

func (s *snapshotCauseSite) GetAssessmentHnR() (*site.AssessmentHnR, error) {
	s.hnrCalls++
	return nil, s.hnrErr
}

func TestReadSnapshotPreservesSanitizedAssessmentCauses(t *testing.T) {
	for _, test := range []struct {
		name     string
		progress bool
		prefix   string
	}{
		{"assessment progress", true, "assessment progress unavailable"},
		{"H&R status", false, "site H&R status unavailable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cause := errors.New("failed to fetch assessment page: HTTP status 503")
			si := &snapshotCauseSite{}
			if test.progress {
				si.assessmentErr = cause
			} else {
				si.hnrErr = cause
			}
			_, err := readSnapshot(nil, si)
			if !errors.Is(err, cause) || !strings.Contains(err.Error(), cause.Error()) ||
				!strings.Contains(err.Error(), test.prefix) {
				t.Fatalf("sanitized failure cause must survive snapshot wrapping: %v", err)
			}
			if test.progress && si.hnrCalls != 0 || !test.progress && si.hnrCalls != 1 {
				t.Fatalf("unexpected H&R requests after failed snapshot: %d", si.hnrCalls)
			}
		})
	}
}

type failingCandidateSite struct{ site.Site }

func (*failingCandidateSite) GetAssessmentCandidates(int) ([]*site.Torrent, error) {
	return []*site.Torrent{{Id: "partial"}}, errors.New("URL=https://example.invalid/?passkey=secret Cookie: secret")
}
func TestFetchCandidatesRejectsPartialResultAndUnsafeCause(t *testing.T) {
	got, err := fetchCandidates(&failingCandidateSite{}, 3)
	if got != nil || err == nil || strings.Contains(err.Error(), "secret") || errors.Unwrap(err) != nil {
		t.Fatalf("candidate failure must discard partial results and request details: got=%v err=%v", got, err)
	}
}
func TestFetchCandidatesRequiresSiteCapability(t *testing.T) {
	got, err := fetchCandidates(&executionProtectionSite{}, 3)
	if got != nil || !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatalf("unsupported site must not use guessed query syntax: %v %v", got, err)
	}
}

func TestCurrentCandidateRejectsConflictingAdmissionState(t *testing.T) {
	for name, mutate := range map[string]func(*site.Torrent){
		"H&R status":        func(t *site.Torrent) { t.HasHnR = !t.HasHnR },
		"paid":              func(t *site.Torrent) { t.Paid = true },
		"download credit":   func(t *site.Torrent) { t.DownloadMultiplier = 1 },
		"neutral":           func(t *site.Torrent) { t.Neutral = true },
		"upload credit":     func(t *site.Torrent) { t.UploadMultiplier = 0 },
		"promotion expiry":  func(t *site.Torrent) { t.DiscountEndTime -= 121 },
		"previous activity": func(t *site.Torrent) { t.IsActive = true },
		"current activity":  func(t *site.Torrent) { t.IsCurrentActive = true },
	} {
		t.Run(name, func(t *testing.T) {
			ordinary := site.Torrent{Id: "nicept.42", DownloadMultiplier: 0, UploadMultiplier: 1,
				DiscountEndTime: 1900000000}
			conflict := ordinary
			mutate(&conflict)
			for _, candidates := range [][]*site.Torrent{
				{nil, &ordinary, {Id: "nicept.43"}, &conflict},
				{&conflict, nil, &ordinary},
			} {
				if current := currentCandidate(candidates, "42"); current != nil {
					t.Fatalf("conflicting %s must reject admission regardless of page order: %+v", name, current)
				}
			}
		})
	}
}

func TestCurrentCandidateFindsOnlyConsistentMatchingID(t *testing.T) {
	first := &site.Torrent{Id: "nicept.42", DownloadMultiplier: 0, UploadMultiplier: 1, DiscountEndTime: 1900000000}
	second := *first
	second.Name = "another page's title"
	candidates := []*site.Torrent{nil, {Id: "nicept.43", Paid: true}, first, &second}
	current := currentCandidate(candidates, "42")
	if current == nil || current.ID() != "42" || current.Paid || current.DownloadMultiplier != 0 {
		t.Fatalf("consistent records for the requested ID should survive unrelated entries: %+v", current)
	}
	if current := currentCandidate(candidates, "missing"); current != nil {
		t.Fatalf("missing candidate must not fall back to another ID: %+v", current)
	}
}

func TestCurrentCandidateAllowsOnlyBoundedKnownExpiryDrift(t *testing.T) {
	const expiry = int64(1900000000)
	for _, test := range []struct {
		name       string
		expiries   []int64
		accepted   bool
		wantExpiry int64
	}{
		{"request drift", []int64{expiry + 7, expiry}, true, expiry},
		{"exactly 120 seconds", []int64{expiry + 120, expiry}, true, expiry},
		{"over 120 seconds", []int64{expiry + 121, expiry}, false, 0},
		{"known and zero", []int64{expiry, 0}, false, 0},
		{"known and minus one", []int64{expiry, -1}, false, 0},
		{"unknown markers", []int64{0, -1}, true, 0},
		{"three records span too far", []int64{expiry + 120, expiry + 240, expiry}, false, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, reverse := range []bool{false, true} {
				candidates := make([]*site.Torrent, len(test.expiries))
				originals := make([]site.Torrent, len(test.expiries))
				for i, end := range test.expiries {
					record := &site.Torrent{Id: "nicept.42", Name: "source record", DownloadMultiplier: 0,
						UploadMultiplier: 1, DiscountEndTime: end}
					index := i
					if reverse {
						index = len(candidates) - 1 - i
					}
					candidates[index], originals[index] = record, *record
				}
				current := currentCandidate(candidates, "42")
				if (current != nil) != test.accepted {
					t.Fatalf("reverse=%v: got candidate %+v, accepted=%v", reverse, current, test.accepted)
				}
				if current != nil {
					if test.wantExpiry > 0 && current.DiscountEndTime != test.wantExpiry {
						t.Fatalf("reverse=%v: expiry=%d, want earliest %d", reverse, current.DiscountEndTime, test.wantExpiry)
					}
					if test.wantExpiry <= 0 && current.DiscountEndTime > 0 {
						t.Fatalf("unknown expiry became known: %+v", current)
					}
					for _, source := range candidates {
						if current == source {
							t.Fatal("candidate must be a copy of its source record")
						}
					}
					current.Name, current.DiscountEndTime = "changed result", 1
				}
				for i, source := range candidates {
					if !reflect.DeepEqual(*source, originals[i]) {
						t.Fatalf("source record %d was mutated: %+v, original=%+v", i, source, originals[i])
					}
				}
			}
		})
	}
}

type executionProtectionSite struct {
	site.Site
	config *config.SiteConfigStruct
}

func (s *executionProtectionSite) GetAssessmentPolicy() (site.AssessmentPolicy, error) {
	return niceptTestOptions().Policy, nil
}
func (s *executionProtectionSite) MatchesAssessmentTracker(domain, base string) bool {
	return base == "nicept.net" || domain == "nicept.net" || strings.HasSuffix(domain, ".nicept.net")
}

func (s *executionProtectionSite) GetName() string                         { return "nicept" }
func (s *executionProtectionSite) GetSiteConfig() *config.SiteConfigStruct { return s.config }

type executionProtectionMutation struct {
	hash   string
	option client.TorrentOption
	meta   map[string]int64
}

type executionProtectionClient struct {
	client.Client
	mutations []executionProtectionMutation
	failAt    int
}

func (c *executionProtectionClient) ModifyTorrent(hash string, option *client.TorrentOption, meta map[string]int64) error {
	copy := *option
	copy.Tags = append([]string(nil), option.Tags...)
	c.mutations = append(c.mutations, executionProtectionMutation{hash, copy, meta})
	if len(c.mutations) == c.failAt {
		return errors.New("protection update failed")
	}
	return nil
}

func TestProtectExistingCoversLegacyAndAssessmentTasks(t *testing.T) {
	for name, limit := range map[string]int64{
		"default limit":                  0,
		"over site ceiling":              20000000,
		"preserve stricter site ceiling": 6000000,
		"unlimited configuration":        -1,
	} {
		t.Run(name, func(t *testing.T) {
			si := &executionProtectionSite{config: &config.SiteConfigStruct{TorrentUploadSpeedLimitValue: limit}}
			ci := &executionProtectionClient{}
			torrents := []*client.Torrent{
				nil,
				{InfoHash: "legacy", Category: config.BRUSH_CAT, Tags: []string{"site:nicept", "keep-user-label"}},
				{InfoHash: "assessment", Category: client.AssessmentCategoryPrefix + "nicept"},
				{InfoHash: "manual", Category: "manual", Tags: []string{"site:nicept"}, State: "paused"},
				{InfoHash: "tracker-base", Category: config.BRUSH_CAT, TrackerBaseDomain: "nicept.net"},
				{InfoHash: "tracker-host", Category: config.BRUSH_CAT, TrackerDomain: "nicept.net"},
				{InfoHash: "tracker-subdomain", Category: config.BRUSH_CAT, TrackerDomain: "tracker.nicept.net"},
				{InfoHash: "other-site", Category: config.BRUSH_CAT, Tags: []string{"site:other"}, TrackerDomain: "other.net"},
				{InfoHash: "other-assessment", Category: client.AssessmentCategoryPrefix + "other", Tags: []string{"site:other"}},
				{InfoHash: "lookalike-host", Category: config.BRUSH_CAT, TrackerDomain: "evilnicept.net"},
			}
			if err := protectExisting(ci, si, torrents); err != nil {
				t.Fatal(err)
			}
			wantHashes := []string{"legacy", "assessment", "manual", "tracker-base", "tracker-host", "tracker-subdomain"}
			var gotHashes []string
			wantLimit := SafeUploadLimit
			if limit > 0 && limit < wantLimit {
				wantLimit = limit
			}
			wantOption := client.TorrentOption{
				Tags: []string{client.AssessmentTag, "_hr", "nodel"}, DisableSeedingLimits: true,
				UploadSpeedLimit: wantLimit,
			}
			for _, mutation := range ci.mutations {
				gotHashes = append(gotHashes, mutation.hash)
				if !reflect.DeepEqual(mutation.option, wantOption) || mutation.meta != nil {
					t.Errorf("%s: protection must add all markers, disable stopping and cap upload without pausing or reclassifying: %+v, meta=%v",
						mutation.hash, mutation.option, mutation.meta)
				}
			}
			if !reflect.DeepEqual(gotHashes, wantHashes) {
				t.Fatalf("protected tasks=%v, want only %v", gotHashes, wantHashes)
			}
		})
	}
}

func TestProtectExistingStopsAfterFailedProtection(t *testing.T) {
	si := &executionProtectionSite{config: &config.SiteConfigStruct{}}
	ci := &executionProtectionClient{failAt: 2}
	torrents := []*client.Torrent{
		{InfoHash: "other", Tags: []string{"site:other"}},
		{InfoHash: "first", Category: config.BRUSH_CAT, Tags: []string{"site:nicept"}},
		{InfoHash: "fails", Category: client.AssessmentCategoryPrefix + "nicept"},
		{InfoHash: "must-not-run", TrackerBaseDomain: "nicept.net"},
	}
	if err := protectExisting(ci, si, torrents); err == nil {
		t.Fatal("failed protection must stop the assessment cycle")
	}
	var gotHashes []string
	for _, mutation := range ci.mutations {
		gotHashes = append(gotHashes, mutation.hash)
	}
	if !reflect.DeepEqual(gotHashes, []string{"first", "fails"}) {
		t.Fatalf("protection continued after failure or touched another site: %v", gotHashes)
	}
}

func addedTorrentVerificationFixture() (*client.Torrent, *client.TorrentOption, map[string]int64) {
	meta := map[string]int64{"id": 42, "astart": 1800000000, "acharged": 1, "aend": 195 * GiB, "dend": 195 * GiB}
	option := &client.TorrentOption{
		Name: "Original torrent title", Category: client.AssessmentCategoryPrefix + "nicept",
		Tags:             []string{"site:nicept", config.PRIVATE_TAG, client.AssessmentTag, "_hr", "nodel"},
		UploadSpeedLimit: SafeUploadLimit, DisableSeedingLimits: true,
	}
	created := &client.Torrent{
		Name: option.Name, Category: option.Category, Size: 5 * GiB, SizeTotal: 5 * GiB,
		SizeCompleted: GiB, UploadedSpeedLimit: SafeUploadLimit,
		Tags: append([]string(nil), option.Tags...), Meta: map[string]int64{},
		SeedingLimits: &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1,
			EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1},
	}
	for key, value := range meta {
		created.Meta[key] = value
	}
	return created, option, meta
}

func TestVerifyAddedTorrentRequiresCompleteVisibleReservation(t *testing.T) {
	for name, mutate := range map[string]func(*client.Torrent){
		"size not yet visible":                  func(t *client.Torrent) { t.Size = 0 },
		"wrong selected size":                   func(t *client.Torrent) { t.Size-- },
		"total not yet visible":                 func(t *client.Torrent) { t.SizeTotal = 0 },
		"wrong total size":                      func(t *client.Torrent) { t.SizeTotal++ },
		"negative completed":                    func(t *client.Torrent) { t.SizeCompleted = -1 },
		"completed past size":                   func(t *client.Torrent) { t.SizeCompleted = t.Size + 1 },
		"category missing":                      func(t *client.Torrent) { t.Category = "" },
		"category differs":                      func(t *client.Torrent) { t.Category = "_brush" },
		"metadata absent":                       func(t *client.Torrent) { t.Meta = nil },
		"unlimited upload":                      func(t *client.Torrent) { t.UploadedSpeedLimit = 0 },
		"negative upload limit":                 func(t *client.Torrent) { t.UploadedSpeedLimit = -1 },
		"upload limit too high":                 func(t *client.Torrent) { t.UploadedSpeedLimit = SafeUploadLimit + 1 },
		"seeding limits unknown":                func(t *client.Torrent) { t.SeedingLimits = nil },
		"ratio limit still active":              func(t *client.Torrent) { t.SeedingLimits.Ratio = 1 },
		"seed time still active":                func(t *client.Torrent) { t.SeedingLimits.SeedingMinutes = 60 },
		"inactive limit still active":           func(t *client.Torrent) { t.SeedingLimits.InactiveMinutes = 60 },
		"effective ratio still active":          func(t *client.Torrent) { t.SeedingLimits.EffectiveRatio = 1 },
		"effective seed time still active":      func(t *client.Torrent) { t.SeedingLimits.EffectiveSeedingMinutes = 60 },
		"effective inactive limit still active": func(t *client.Torrent) { t.SeedingLimits.EffectiveInactiveMinutes = 60 },
	} {
		t.Run(name, func(t *testing.T) {
			created, option, meta := addedTorrentVerificationFixture()
			mutate(created)
			if err := verifyAddedTorrent(created, 5*GiB, option, meta); err == nil {
				t.Fatalf("%s must stop the cycle before another addition", name)
			}
		})
	}
	for _, tag := range []string{"site:nicept", config.PRIVATE_TAG, client.AssessmentTag, "_hr", "nodel"} {
		t.Run("missing tag "+tag, func(t *testing.T) {
			created, option, meta := addedTorrentVerificationFixture()
			var tags []string
			for _, existing := range created.Tags {
				if existing != tag {
					tags = append(tags, existing)
				}
			}
			created.Tags = tags
			if err := verifyAddedTorrent(created, 5*GiB, option, meta); err == nil {
				t.Fatalf("missing %s must stop the cycle even though the category is protected", tag)
			}
		})
	}
	for _, key := range []string{"id", "astart", "acharged", "aend", "dend"} {
		for _, missing := range []bool{true, false} {
			name := "different metadata " + key
			if missing {
				name = "missing metadata " + key
			}
			t.Run(name, func(t *testing.T) {
				created, option, meta := addedTorrentVerificationFixture()
				if missing {
					delete(created.Meta, key)
				} else {
					created.Meta[key]++
				}
				if err := verifyAddedTorrent(created, 5*GiB, option, meta); err == nil {
					t.Fatalf("unverified %s must keep the next budget reservation unavailable", key)
				}
			})
		}
	}
	created, option, meta := addedTorrentVerificationFixture()
	if err := verifyAddedTorrent(nil, 5*GiB, option, meta); err == nil {
		t.Fatal("a task not yet visible must stop the cycle")
	}
	if err := verifyAddedTorrent(created, 5*GiB, nil, meta); err == nil {
		t.Fatal("missing expected options must stop the cycle")
	}
}

func TestVerifyAddedTorrentAcceptsVisibleFreeAndChargedTasks(t *testing.T) {
	for _, free := range []bool{false, true} {
		for _, limit := range []int64{SafeUploadLimit, SafeUploadLimit / 2} {
			created, option, meta := addedTorrentVerificationFixture()
			created.UploadedSpeedLimit = limit
			if free {
				meta["acharged"] = 0
				delete(meta, "aend")
				delete(meta, "dend")
				delete(created.Meta, "acharged")
				delete(created.Meta, "aend")
				delete(created.Meta, "dend")
			}
			if err := verifyAddedTorrent(created, 5*GiB, option, meta); err != nil {
				t.Fatalf("visible task with free=%t and upload limit=%d must verify: %v", free, limit, err)
			}
		}
	}
}

type addedTorrentPollingClient struct {
	client.Client
	purges  int
	reads   int
	hashes  []string
	onPurge func()
	read    func(int) (*client.Torrent, error)
}

func (c *addedTorrentPollingClient) PurgeCache() {
	c.purges++
	if c.onPurge != nil {
		c.onPurge()
	}
}

func (c *addedTorrentPollingClient) GetTorrent(hash string) (*client.Torrent, error) {
	c.reads++
	c.hashes = append(c.hashes, hash)
	return c.read(c.reads)
}

func TestWaitForAddedTorrentAllowsDelayedVisibilityAndFields(t *testing.T) {
	visible, option, meta := addedTorrentVerificationFixture()
	partial := *visible
	partial.Meta = nil
	ci := &addedTorrentPollingClient{read: func(attempt int) (*client.Torrent, error) {
		switch attempt {
		case 1:
			return nil, nil
		case 2:
			return nil, errors.New("temporary client response error")
		case 3:
			return &partial, nil
		default:
			return visible, nil
		}
	}}
	if err := waitForAddedTorrent(context.Background(), ci, "new-hash", 5*GiB, option, meta, time.Nanosecond); err != nil {
		t.Fatalf("visibility and reservation delays should be retried: %v", err)
	}
	if ci.reads != 4 || ci.purges != 4 || !reflect.DeepEqual(ci.hashes, []string{"new-hash", "new-hash", "new-hash", "new-hash"}) {
		t.Fatalf("each read must refresh only the already-added hash: reads=%d purges=%d hashes=%v", ci.reads, ci.purges, ci.hashes)
	}
}

func TestWaitForAddedTorrentStopsAtTenReadOnlyAttempts(t *testing.T) {
	_, option, meta := addedTorrentVerificationFixture()
	ci := &addedTorrentPollingClient{read: func(int) (*client.Torrent, error) { return nil, nil }}
	if err := waitForAddedTorrent(context.Background(), ci, "new-hash", 5*GiB, option, meta, time.Nanosecond); err == nil {
		t.Fatal("an invisible task must not release the next addition's reservation")
	}
	if ci.reads != 10 || ci.purges != 10 {
		t.Fatalf("visibility retry must be bounded to ten refreshed requests: reads=%d purges=%d", ci.reads, ci.purges)
	}
}

func TestWaitForAddedTorrentAlreadyCanceledDoesNotRequest(t *testing.T) {
	_, option, meta := addedTorrentVerificationFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ci := &addedTorrentPollingClient{read: func(int) (*client.Torrent, error) {
		t.Fatal("canceled context must not issue a client read")
		return nil, nil
	}}
	if err := waitForAddedTorrent(ctx, ci, "new-hash", 5*GiB, option, meta, time.Nanosecond); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if ci.purges != 0 || ci.reads != 0 {
		t.Fatalf("already canceled call touched the client: reads=%d purges=%d", ci.reads, ci.purges)
	}
}

func TestWaitForAddedTorrentCanceledAfterPurgeDoesNotRead(t *testing.T) {
	_, option, meta := addedTorrentVerificationFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ci := &addedTorrentPollingClient{
		onPurge: cancel,
		read: func(int) (*client.Torrent, error) {
			t.Fatal("cancellation before GetTorrent must prevent the request")
			return nil, nil
		},
	}
	if err := waitForAddedTorrent(ctx, ci, "new-hash", 5*GiB, option, meta, time.Nanosecond); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if ci.purges != 1 || ci.reads != 0 {
		t.Fatalf("canceled refresh issued a request: reads=%d purges=%d", ci.reads, ci.purges)
	}
}

func TestWaitForAddedTorrentCancellationInterruptsRetryInterval(t *testing.T) {
	_, option, meta := addedTorrentVerificationFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	firstRead := make(chan struct{})
	ci := &addedTorrentPollingClient{read: func(int) (*client.Torrent, error) {
		close(firstRead)
		return nil, nil
	}}
	go func() {
		<-firstRead
		cancel()
	}()
	if err := waitForAddedTorrent(ctx, ci, "new-hash", 5*GiB, option, meta, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interrupted retry wait, got %v", err)
	}
	if ci.reads != 1 || ci.purges != 1 {
		t.Fatalf("cancellation allowed another request: reads=%d purges=%d", ci.reads, ci.purges)
	}
}

func TestWaitForAddedTorrentDeadlineInterruptsRetryInterval(t *testing.T) {
	_, option, meta := addedTorrentVerificationFixture()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	ci := &addedTorrentPollingClient{read: func(int) (*client.Torrent, error) { return nil, nil }}
	if err := waitForAddedTorrent(ctx, ci, "new-hash", 5*GiB, option, meta, time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected visibility deadline, got %v", err)
	}
	if ci.reads > 1 || ci.purges > 1 {
		t.Fatalf("deadline allowed another request: reads=%d purges=%d", ci.reads, ci.purges)
	}
}
