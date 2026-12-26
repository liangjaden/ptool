package retention

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"github.com/sagan/ptool/util/torrentutil"
)

type fakeSite struct {
	site.Site
	account                                     *nexusphp.IloliRetentionSnapshot
	candidates                                  []*site.Torrent
	metadata                                    map[string][]byte
	accountCalls, candidateCalls, metadataCalls int
	metadataIDs                                 []string
	onCandidates                                func(int, []*site.Torrent) []*site.Torrent
	onAccount                                   func(int, *nexusphp.IloliRetentionSnapshot)
	accountErr, candidateErr, metadataErr       error
	candidateErrAt                              int
}

func (f *fakeSite) GetName() string { return "ilolicon" }
func (f *fakeSite) PurgeCache()     {}
func (f *fakeSite) GetSiteConfig() *config.SiteConfigStruct {
	return &config.SiteConfigStruct{Name: "ilolicon", Type: "ilolicon", BrushMaxDiskSizeValue: 5 * 1024 * gib}
}
func (f *fakeSite) GetIloliRetentionSnapshot() (*nexusphp.IloliRetentionSnapshot, error) {
	f.accountCalls++
	if f.onAccount != nil {
		f.onAccount(f.accountCalls, f.account)
	}
	return f.account, f.accountErr
}
func (f *fakeSite) GetIloliRetentionCandidates(int) ([]*site.Torrent, error) {
	f.candidateCalls++
	c := f.candidates
	if f.onCandidates != nil {
		c = f.onCandidates(f.candidateCalls, c)
	}
	if f.candidateErrAt == 0 || f.candidateErrAt == f.candidateCalls {
		return c, f.candidateErr
	}
	return c, nil
}
func (f *fakeSite) GetIloliRetentionValidationCandidates(pages int) ([]*site.Torrent, error) {
	return f.GetIloliRetentionCandidates(pages)
}
func (f *fakeSite) GetIloliRetentionMetadata(id string) ([]byte, error) {
	f.metadataCalls++
	f.metadataIDs = append(f.metadataIDs, id)
	return f.metadata["ilolicon."+id], f.metadataErr
}

type fakeClient struct {
	client.Client
	status         *client.Status
	torrents       []*client.Torrent
	created        map[string]*client.Torrent
	adds           int
	options        []*client.TorrentOption
	addErr         error
	onStatus       func(int, *client.Status)
	statusCalls    int
	missingCreated bool
}

func (f *fakeClient) GetName() string { return "local" }
func (f *fakeClient) PurgeCache()     {}
func (f *fakeClient) GetClientConfig() *config.ClientConfigStruct {
	return &config.ClientConfigStruct{Type: "qbittorrent"}
}
func (f *fakeClient) GetStatus() (*client.Status, error) {
	f.statusCalls++
	if f.onStatus != nil {
		f.onStatus(f.statusCalls, f.status)
	}
	return f.status, nil
}
func (f *fakeClient) GetTorrents(string, string, bool) ([]*client.Torrent, error) {
	return f.torrents, nil
}
func (f *fakeClient) TorrentRootPathExists(string) bool               { return false }
func (f *fakeClient) GetTorrent(hash string) (*client.Torrent, error) { return f.created[hash], nil }
func (f *fakeClient) AddTorrent(data []byte, o *client.TorrentOption, m map[string]int64) error {
	f.adds++
	f.options = append(f.options, o)
	if f.addErr != nil {
		return f.addErr
	}
	info, err := torrentutil.ParseTorrent(data)
	if err != nil {
		return err
	}
	created := &client.Torrent{InfoHash: info.InfoHash, Size: info.Size, SizeTotal: info.Size, Category: o.Category, Tags: slices.Clone(o.Tags), Meta: m}
	if o.DisableSeedingLimits {
		created.SeedingLimits = &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1, EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1}
	}
	f.created[info.InfoHash] = created
	if !f.missingCreated {
		f.torrents = append(f.torrents, created)
	}
	return nil
}

func fixture() (*fakeClient, *fakeSite, options) {
	now := time.Now().Unix()
	f := &fakeClient{status: &client.Status{FreeSpaceOnDisk: 1024 * gib}, created: map[string]*client.Torrent{}}
	s := &fakeSite{account: &nexusphp.IloliRetentionSnapshot{ObservedAt: now, JoinedAt: now - 365*86400, Rank: "Power User", UploadedBytes: 10 * 1024 * gib, DownloadedBytes: 1024 * gib, Wallet: 300000, SeedingPoints: 10000, PointsPerHour: 34, MagicPerHour: 700, FeaturedCount: 12, FeaturedSizeBytes: 300 * gib, FeaturedA: 100, FormulaE: 100, FormulaD: 1000}, metadata: map[string][]byte{}}
	return f, s, defaultOptions()
}

func candidate(id int, size int64) *site.Torrent {
	return &site.Torrent{Id: fmt.Sprintf("ilolicon.%d", id), Name: "sensitive-title-secret", Size: size, Time: time.Now().Unix() - 20*7*86400, Seeders: 2, UploadMultiplier: 1, Tags: []string{"精选", "动画", "iloli-category:405"}}
}

func metadata(t *testing.T, name string, size int64, private bool) []byte {
	t.Helper()
	info, err := bencode.Marshal(metainfo.Info{Name: name, Length: size, Private: &private, PieceLength: 1 << 20, Pieces: make([]byte, 20*((size+(1<<20)-1)/(1<<20)))})
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	m := metainfo.MetaInfo{InfoBytes: info}
	if err = m.Write(&b); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func addCandidate(t *testing.T, s *fakeSite, id int, listed, actual int64, private bool) {
	t.Helper()
	c := candidate(id, listed)
	s.candidates = append(s.candidates, c)
	s.metadata[c.Id] = metadata(t, fmt.Sprintf("sensitive-title-secret-%d", id), actual, private)
}

func TestPreviewDoesNotFetchMetadataOrMutateClient(t *testing.T) {
	f, s, o := fixture()
	addCandidate(t, s, 1, 24*gib, 24*gib, true)
	addCandidate(t, s, 2, 20*gib, 20*gib, true)
	addCandidate(t, s, 3, 10*gib, 10*gib, true)
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil {
		t.Fatal(err)
	}
	if f.adds != 0 || s.metadataCalls != 0 || len(r.Candidates) != 2 {
		t.Fatalf("preview requested metadata or changed client: adds=%d metadata=%d candidates=%d", f.adds, s.metadataCalls, len(r.Candidates))
	}
	for _, c := range r.Candidates {
		if c.Added || c.MetadataVerified {
			t.Fatal("preview must not claim metadata verification")
		}
	}
	var out bytes.Buffer
	if err = printReport(&out, r, true); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "sensitive-title-secret") {
		t.Fatal("JSON leaked a title")
	}
}

func TestApplySubmitsAtMostTwoProtectedFullTorrents(t *testing.T) {
	f, s, o := fixture()
	o.Apply = true
	for i := 1; i <= 3; i++ {
		addCandidate(t, s, i, 3*gib, 3*gib, true)
	}
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil {
		t.Fatal(err)
	}
	if f.adds != 2 || len(r.Candidates) != 2 || r.PilotCount != 2 || r.PilotBytes != 6*gib {
		t.Fatalf("unexpected pilot admission: adds=%d report=%+v", f.adds, r)
	}
	for _, o := range f.options {
		if o.Category != config.BRUSH_CAT || !o.DisableSeedingLimits || o.Pause || o.Resume {
			t.Fatal("new pilot tasks must retain full seeding without pause/resume")
		}
		for _, tag := range []string{"site:ilolicon", client.RetentionTag, "nodel", "_private"} {
			if !slices.Contains(o.Tags, tag) {
				t.Fatalf("missing protection %s", tag)
			}
		}
	}
	if s.candidateCalls != 3 || s.accountCalls != 3 {
		t.Fatalf("each addition must refresh account and promotion: candidates=%d account=%d", s.candidateCalls, s.accountCalls)
	}
	for _, id := range s.metadataIDs {
		if strings.HasPrefix(id, "ilolicon.") || strings.Contains(id, "/") {
			t.Fatalf("scoped metadata provider must receive a numeric candidate ID: %q", id)
		}
	}
}

func TestUnknownOrExhaustedEvidenceHoldsWithoutMetadata(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*fakeClient, *fakeSite, *options)
	}{
		{"unknown disk", func(f *fakeClient, s *fakeSite, o *options) { f.status.FreeSpaceOnDisk = -1 }},
		{"NoAdd", func(f *fakeClient, s *fakeSite, o *options) { f.status.NoAdd = true }},
		{"target reached", func(f *fakeClient, s *fakeSite, o *options) { s.account.PointsPerHour = 100 }},
		{"stale account", func(f *fakeClient, s *fakeSite, o *options) { s.account.ObservedAt -= 3600 }},
		{"account error", func(f *fakeClient, s *fakeSite, o *options) { s.accountErr = errors.New("secret cookie") }},
		{"unknown existing metadata", func(f *fakeClient, s *fakeSite, o *options) { f.torrents = []*client.Torrent{{Size: 0, SizeTotal: 0}} }},
		{"paused downloads reserve space", func(f *fakeClient, s *fakeSite, o *options) {
			f.status.FreeSpaceOnDisk = 90 * gib
			f.torrents = []*client.Torrent{{State: "paused", Size: 40 * gib, SizeTotal: 40 * gib, SizeCompleted: gib}}
		}},
		{"two paused Iloli downloads", func(f *fakeClient, s *fakeSite, o *options) {
			for i := 0; i < 2; i++ {
				f.torrents = append(f.torrents, &client.Torrent{State: "paused", Size: 3 * gib, SizeTotal: 3 * gib, Tags: []string{"site:ilolicon"}})
			}
		}},
		{"site quota includes unrelated categories", func(f *fakeClient, s *fakeSite, o *options) {
			n := int64(5*1024) * gib
			f.torrents = []*client.Torrent{{Size: n, SizeTotal: n, SizeCompleted: n, Category: "manual", Tags: []string{"site:ilolicon"}}}
		}},
		{"unprotected pilot", func(f *fakeClient, s *fakeSite, o *options) {
			f.torrents = []*client.Torrent{{Size: 3 * gib, SizeTotal: 3 * gib, SizeCompleted: 3 * gib, Tags: []string{"site:ilolicon", client.RetentionTag}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s, o := fixture()
			o.Apply = true
			addCandidate(t, s, 1, 3*gib, 3*gib, true)
			tc.change(f, s, &o)
			r, _ := execute(context.Background(), f, s, s, o)
			if f.adds != 0 || s.metadataCalls != 0 || r.Hold == "" {
				t.Fatalf("unsafe evidence allowed admission: %+v", r)
			}
		})
	}
}

func TestPrivateFullMetadataAndFinalRefreshBoundAdmission(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(*fakeClient, *fakeSite)
		reason string
	}{
		{"actual metadata too large", func(f *fakeClient, s *fakeSite) {
			s.metadata[s.candidates[0].Id] = metadata(t, "oversized", 28*gib, true)
		}, "size_range"},
		{"actual metadata public", func(f *fakeClient, s *fakeSite) { s.metadata[s.candidates[0].Id] = metadata(t, "public", 3*gib, false) }, "invalid_private_metadata"},
		{"promotion changed", func(f *fakeClient, s *fakeSite) {
			s.onCandidates = func(n int, c []*site.Torrent) []*site.Torrent {
				if n > 1 {
					copy := *c[0]
					copy.DownloadMultiplier = 1
					return []*site.Torrent{&copy}
				}
				return c
			}
		}, "price_hr_or_neutral"},
		{"featured badge disappeared", func(f *fakeClient, s *fakeSite) {
			s.onCandidates = func(n int, c []*site.Torrent) []*site.Torrent {
				if n > 1 {
					copy := *c[0]
					copy.Tags = []string{"动画"}
					return []*site.Torrent{&copy}
				}
				return c
			}
		}, "not_explicitly_featured"},
		{"NoAdd changed", func(f *fakeClient, s *fakeSite) {
			f.onStatus = func(n int, s *client.Status) {
				if n > 1 {
					s.NoAdd = true
				}
			}
		}, ""},
		{"hash duplicate anywhere", func(f *fakeClient, s *fakeSite) {
			info, _ := torrentutil.ParseTorrent(s.metadata[s.candidates[0].Id])
			f.torrents = []*client.Torrent{{InfoHash: info.InfoHash, Size: 3 * gib, SizeTotal: 3 * gib, SizeCompleted: 3 * gib, State: "paused", Category: "manual"}}
		}, "duplicate_hash"},
		{"exact size exceeds pilot remaining", func(f *fakeClient, s *fakeSite) {
			n := int64(126) * gib
			f.torrents = []*client.Torrent{{Size: n, SizeTotal: n, SizeCompleted: n, Tags: []string{"site:ilolicon", client.RetentionTag, "nodel"}}}
			s.candidates[0].Size = 2 * gib
		}, "pilot_budget"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s, o := fixture()
			o.Apply = true
			addCandidate(t, s, 1, 3*gib, 3*gib, true)
			tc.setup(f, s)
			r, err := execute(context.Background(), f, s, s, o)
			if err != nil {
				t.Fatal(err)
			}
			if f.adds != 0 {
				t.Fatal("unsafe final evidence admitted a torrent")
			}
			if tc.reason != "" && r.Rejected[tc.reason] == 0 {
				t.Fatalf("missing rejection %s: %+v", tc.reason, r)
			}
		})
	}
}

func TestAcceptedTaskMustAppearInRefreshedCompleteSnapshot(t *testing.T) {
	f, s, o := fixture()
	o.Apply = true
	f.missingCreated = true
	addCandidate(t, s, 1, 3*gib, 3*gib, true)
	addCandidate(t, s, 2, 3*gib, 3*gib, true)
	r, err := execute(context.Background(), f, s, s, o)
	if err == nil || f.adds != 1 || !strings.Contains(r.Hold, "prior addition") {
		t.Fatalf("missing complete reservation allowed another addition: adds=%d report=%+v err=%v", f.adds, r, err)
	}
}

func TestClientSubmissionFailureIsNotRetriedAndDoesNotLeakCause(t *testing.T) {
	f, s, o := fixture()
	o.Apply = true
	f.addErr = errors.New("https://secret.invalid/passkey=secret")
	addCandidate(t, s, 1, 3*gib, 3*gib, true)
	addCandidate(t, s, 2, 3*gib, 3*gib, true)
	r, err := execute(context.Background(), f, s, s, o)
	if err == nil || f.adds != 1 || strings.Contains(err.Error(), "secret") {
		t.Fatalf("ambiguous add must stop safely: adds=%d report=%+v err=%v", f.adds, r, err)
	}
}

func TestScopedMetadataFailureStopsWithoutRetryOrPartialAdmission(t *testing.T) {
	_, trusted := (&nexusphp.Site{}).GetIloliRetentionSnapshot()
	for _, tc := range []struct {
		name    string
		cause   error
		trusted bool
	}{
		{name: "raw metadata transport failure", cause: errors.New("URL=https://secret.invalid/?passkey=raw-secret Cookie: raw-secret")},
		{name: "trusted adapter diagnostic", cause: trusted, trusted: true},
		{name: "wrapped trusted diagnostic remains generic", cause: fmt.Errorf("Cookie: raw-secret: %w", trusted)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s, o := fixture()
			o.Apply = true
			addCandidate(t, s, 1, 3*gib, 3*gib, true)
			addCandidate(t, s, 2, 3*gib, 3*gib, true)
			// The fake returns valid metadata together with an error; even this
			// partial result must not be parsed, submitted, or retried.
			s.metadataErr = tc.cause
			r, err := execute(context.Background(), f, s, s, o)
			want := "candidate metadata unavailable"
			if tc.trusted {
				want += ": " + nexusphp.IloliRetentionSafeError(tc.cause)
			}
			if err == nil || err.Error() != want || r.Hold != want || f.adds != 0 || s.metadataCalls != 1 || s.candidateCalls != 1 || s.accountCalls != 1 || len(r.Candidates) != 0 {
				t.Fatalf("failed metadata request was retried or admitted: report=%+v err=%v gets=%d adds=%d", r, err, s.metadataCalls, f.adds)
			}
			if errors.Unwrap(err) != nil || strings.Contains(err.Error(), "raw-secret") || strings.Contains(err.Error(), "https://") {
				t.Fatalf("unsafe metadata cause escaped: %v", err)
			}
		})
	}
}

func TestCandidatePageFailuresExposeOnlyDirectTrustedDiagnostics(t *testing.T) {
	_, trusted := (&nexusphp.Site{}).GetIloliRetentionSnapshot()
	for _, stage := range []struct {
		name, prefix   string
		call, metadata int
	}{
		{name: "initial listing", prefix: "candidate pages unavailable", call: 1, metadata: 0},
		{name: "final refresh", prefix: "candidate refresh unavailable", call: 2, metadata: 1},
	} {
		for _, tc := range []struct {
			name    string
			cause   error
			trusted bool
		}{
			{name: "direct trusted adapter error", cause: trusted, trusted: true},
			{name: "raw provider error", cause: errors.New("URL=https://secret.invalid/?passkey=raw-secret Cookie: raw-secret title=raw-secret")},
			{name: "ordinary wrapper", cause: fmt.Errorf("Cookie: raw-secret: %w", trusted)},
		} {
			t.Run(stage.name+"/"+tc.name, func(t *testing.T) {
				f, s, o := fixture()
				o.Apply = true
				addCandidate(t, s, 1, 3*gib, 3*gib, true)
				addCandidate(t, s, 2, 3*gib, 3*gib, true)
				s.candidateErr = tc.cause
				s.candidateErrAt = stage.call
				r, err := execute(context.Background(), f, s, s, o)
				want := stage.prefix
				if tc.trusted {
					want += ": " + nexusphp.IloliRetentionSafeError(tc.cause)
				}
				if err == nil || err.Error() != want || r.Hold != want || f.adds != 0 || s.candidateCalls != stage.call || s.metadataCalls != stage.metadata || len(r.Candidates) != 0 {
					t.Fatalf("candidate failure was retried or admitted: report=%+v err=%v candidateGETs=%d metadataGETs=%d adds=%d", r, err, s.candidateCalls, s.metadataCalls, f.adds)
				}
				if errors.Unwrap(err) != nil {
					t.Fatal("candidate error retained an underlying cause")
				}
				for _, secret := range []string{"raw-secret", "https://", "passkey=", "Cookie:", "title="} {
					if strings.Contains(err.Error(), secret) {
						t.Fatalf("unsafe candidate detail escaped: %q", secret)
					}
				}
			})
		}
	}
}

func TestStatusOnlyNeverRequestsCandidates(t *testing.T) {
	f, s, o := fixture()
	o.StatusOnly = true
	o.Apply = true
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil || r.Mode != "status" || s.candidateCalls != 0 || s.metadataCalls != 0 || f.adds != 0 {
		t.Fatalf("status-only changed client: %+v %v", r, err)
	}
}

func TestPilotLimitsCannotBeRaisedByFlags(t *testing.T) {
	for _, change := range []func(*options){func(o *options) { o.MaxAdd = 3 }, func(o *options) { o.MaxDownloading = 3 }, func(o *options) { o.PoolSize = 129 * gib }, func(o *options) { o.MaxSize = 28 * gib }, func(o *options) { o.MinSize = gib }} {
		o := defaultOptions()
		change(&o)
		if o.validate() == nil {
			t.Fatalf("unsafe pilot option accepted: %+v", o)
		}
	}
}

func TestGoalReportUsesCumulativePointsSeparatelyFromWallet(t *testing.T) {
	f, s, o := fixture()
	s.account.SeedingPoints = 373839.2
	s.account.Wallet = 479605.8
	s.account.PointsPerHour = 27.13
	s.account.DownloadedBytes = 34834 * gib / 100
	s.account.UploadedBytes = 10646 * 1024 * gib / 1000
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	var r report
	updateReport(&r, snap, o)
	if r.RetentionPointsRemaining != 1011000-373839.2 || r.Wallet != 479605.8 || r.EstimatedPointsDays == nil || *r.EstimatedPointsDays < 978 || *r.EstimatedPointsDays > 980 || r.RetentionDownloadedRemaining != 750*gib-s.account.DownloadedBytes {
		t.Fatalf("goal report substituted wallet or magic rate for points: %+v", r)
	}
	s.account.PointsPerHour = 0
	snap.Account = s.account
	updateReport(&r, snap, o)
	if r.EstimatedPointsDays != nil {
		t.Fatal("zero point production must report unknown ETA")
	}
}

func TestCandidateRequiresVerifiedCategoryAndRewardBadges(t *testing.T) {
	f, s, o := fixture()
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	for _, tags := range [][]string{{"精选"}, {"精选", "iloli-category:405", "零魔"}, {"精选", "iloli-category:405", "分集"}, {"精选", "iloli-category:405", "LOLI"}} {
		c := candidate(42, 3*gib)
		c.Tags = tags
		if candidateReason(c, snap, o) == "" {
			t.Fatalf("unsafe reward/category evidence accepted: %v", tags)
		}
	}
}

func TestCandidateRejectsNegativePromotionDeadline(t *testing.T) {
	f, s, o := fixture()
	snap, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	c := candidate(42, 3*gib)
	c.DiscountEndTime = -1
	if reason := candidateReason(c, snap, o); reason != "invalid_promotion_deadline" {
		t.Fatalf("negative promotion deadline accepted: %q", reason)
	}
}

func TestCurrentCandidateRequiresConsistentPromotionDeadlineGroup(t *testing.T) {
	const base int64 = 2000000000
	for _, tc := range []struct {
		name      string
		deadlines []int64
		want      int64
		reject    bool
	}{
		{name: "120 second boundary", deadlines: []int64{base, base + 120}, want: base},
		{name: "120 second reverse", deadlines: []int64{base + 120, base}, want: base},
		{name: "121 second boundary", deadlines: []int64{base, base + 121}, reject: true},
		{name: "121 second reverse", deadlines: []int64{base + 121, base}, reject: true},
		{name: "descending group exceeds tolerance", deadlines: []int64{base + 200, base + 100, base}, reject: true},
		{name: "ascending group exceeds tolerance", deadlines: []int64{base, base + 100, base + 200}, reject: true},
		{name: "whole group at boundary", deadlines: []int64{base + 120, base + 60, base}, want: base},
		{name: "unknown remains unknown", deadlines: []int64{0, 0}, want: 0},
		{name: "unknown then negative", deadlines: []int64{0, -1}, reject: true},
		{name: "negative then unknown", deadlines: []int64{-1, 0}, reject: true},
		{name: "negative values disagree", deadlines: []int64{-1, -2}, reject: true},
		{name: "unknown then known", deadlines: []int64{0, base}, reject: true},
		{name: "known then unknown", deadlines: []int64{base, 0}, reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var all []*site.Torrent
			for _, deadline := range tc.deadlines {
				c := candidate(42, 3*gib)
				c.DiscountEndTime = deadline
				all = append(all, c)
			}
			got := currentCandidate(all, "42")
			if tc.reject {
				if got != nil {
					t.Fatalf("inconsistent deadline group accepted: %v", tc.deadlines)
				}
			} else if got == nil || got.DiscountEndTime != tc.want {
				t.Fatalf("deadline group did not retain earliest deadline: got=%+v want=%d", got, tc.want)
			}
			for i, c := range all {
				if c.DiscountEndTime != tc.deadlines[i] {
					t.Fatal("candidate evidence was mutated")
				}
			}
		})
	}
}

func TestPrivateMetadataRejectsIncompleteAndInvalidPieceLayout(t *testing.T) {
	private := true
	for _, info := range []metainfo.Info{
		{Name: "invalid", Length: 3 * gib, PieceLength: 0, Private: &private},
		{Name: "incomplete", Length: 3 * gib, PieceLength: 1 << 20, Pieces: make([]byte, 20), Private: &private},
		{Name: "negative", Length: -1, PieceLength: 1 << 20, Private: &private},
	} {
		data, err := bencode.Marshal(info)
		if err != nil {
			t.Fatal(err)
		}
		var b bytes.Buffer
		mi := metainfo.MetaInfo{InfoBytes: data}
		if err = mi.Write(&b); err != nil {
			t.Fatal(err)
		}
		if _, err = parsePrivateMetadata(b.Bytes()); err == nil {
			t.Fatal("invalid complete private metadata was accepted")
		}
	}
}

func TestReadSnapshotPreservesOnlyDirectTrustedAdapterDiagnostics(t *testing.T) {
	// An unsupported concrete adapter produces a safe diagnostic without any
	// HTTP request or test-only constructor for its private trusted error type.
	_, trusted := (&nexusphp.Site{}).GetIloliRetentionSnapshot()
	detail := nexusphp.IloliRetentionSafeError(trusted)
	if trusted == nil || detail == "" {
		t.Fatal("concrete Iloli adapter did not supply a trusted diagnostic")
	}
	for _, tc := range []struct {
		name       string
		cause      error
		wantDetail string
		nilAccount bool
	}{
		{name: "direct trusted diagnostic", cause: trusted, wantDetail: detail},
		{name: "arbitrary provider error", cause: errors.New("URL=https://secret.invalid/?passkey=raw-secret Cookie: raw-secret title=raw-secret")},
		{name: "ordinary wrapper around trusted diagnostic", cause: fmt.Errorf("Cookie: raw-secret: %w", trusted)},
		{name: "nil account without diagnostic", nilAccount: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s, _ := fixture()
			s.accountErr = tc.cause
			if tc.nilAccount {
				s.account = nil
			}
			_, err := readSnapshot(f, s, s)
			want := "Iloli account evidence unavailable"
			if tc.wantDetail != "" {
				want += ": " + tc.wantDetail
			}
			if err == nil || err.Error() != want || errors.Unwrap(err) != nil {
				t.Fatalf("unexpected diagnostic propagation: got=%v want=%q", err, want)
			}
			for _, secret := range []string{"raw-secret", "https://", "passkey=", "Cookie:", "title="} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("unsafe provider detail escaped: %q", secret)
				}
			}
		})
	}
}

func fastOptions() options {
	o := defaultOptions()
	o.FastValidation, o.MinSize, o.MaxSize, o.MaxAdd, o.MaxDownloading = true, gib, 8*gib, 4, 6
	return o
}

func TestFastValidationUsesSmallAvailableSamplesAndRetainsBounds(t *testing.T) {
	f, s, _ := fixture()
	o := fastOptions()
	o.Apply = true
	f.torrents = append(f.torrents, &client.Torrent{Size: 25 * gib, SizeTotal: 25 * gib, Tags: []string{"site:ilolicon", "_retention", "nodel"}})
	for i := 1; i <= 6; i++ {
		addCandidate(t, s, i, 2*gib, 2*gib, true)
		s.candidates[len(s.candidates)-1].Seeders = 10
	}
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil {
		t.Fatal(err)
	}
	if f.adds != 4 || r.Downloading != 5 || r.PilotBytes != 33*gib || r.Profile != "fast-validation" {
		t.Fatalf("unexpected fast pilot: %+v adds=%d", r, f.adds)
	}
	for _, option := range f.options {
		if !option.DisableSeedingLimits || !slices.Contains(option.Tags, "_retention_fast") || !slices.Contains(option.Tags, "_retention") || !slices.Contains(option.Tags, "nodel") {
			t.Fatal("fast samples lost protection or profile attribution")
		}
	}
	for _, change := range []func(*options){
		func(o *options) { o.MaxAdd = 5 }, func(o *options) { o.MaxDownloading = 7 },
		func(o *options) { o.MinSize = gib - 1 }, func(o *options) { o.MaxSize = 8*gib + 1 }, func(o *options) { o.PoolSize = 129 * gib },
	} {
		bad := fastOptions()
		change(&bad)
		if bad.validate() == nil {
			t.Fatalf("unbounded fast option: %+v", bad)
		}
	}
}

func TestFastValidationPrefersCompletionProxyAndRechecksAdmission(t *testing.T) {
	f, s, _ := fixture()
	o := fastOptions()
	large, small := candidate(1, 8*gib), candidate(2, gib)
	large.Seeders, small.Seeders = 3, 10
	s.candidates = []*site.Torrent{large, small}
	r, err := execute(context.Background(), f, s, s, o)
	if err != nil || len(r.Candidates) != 2 || r.Candidates[0].ID != "2" || r.Candidates[0].CompletionPriority <= 0 {
		t.Fatalf("fast selection did not prefer smaller available sample: %+v %v", r, err)
	}
	snapshot, err := readSnapshot(f, s, s)
	if err != nil {
		t.Fatal(err)
	}
	for _, seeders := range []int64{1, 2, 21} {
		bad := *small
		bad.Seeders = seeders
		if candidateReason(&bad, snapshot, o) != "seeder_range" {
			t.Fatal("unverified source range accepted")
		}
	}
	// A candidate that loses sources between metadata and submission is rejected.
	s.metadata[small.Id] = metadata(t, "fast-refresh", gib, true)
	s.candidates = []*site.Torrent{small}
	s.candidateCalls = 0
	s.onCandidates = func(n int, rows []*site.Torrent) []*site.Torrent {
		if n == 2 {
			copy := *rows[0]
			copy.Seeders = 1
			return []*site.Torrent{&copy}
		}
		return rows
	}
	o.Apply = true
	r, err = execute(context.Background(), f, s, s, o)
	if err != nil || f.adds != 0 || r.Rejected["seeder_range"] != 1 {
		t.Fatalf("stale fast candidate added: %+v %v", r, err)
	}
}
