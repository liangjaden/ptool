package retention

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

func (f *fakeSite) GetIloliRetentionObservationRows(pages int, _ bool) ([]*site.Torrent, error) {
	return f.GetIloliRetentionCandidates(pages)
}

func watchFixture(id string) (*client.Torrent, *watchTask) {
	t := &client.Torrent{InfoHash: strings.Repeat(id, 40)[:40], Size: gib, SizeTotal: gib, Category: config.BRUSH_CAT, State: "downloading", Tags: []string{"site:ilolicon", client.RetentionTag, config.TORRENT_NODEL_TAG, config.PRIVATE_TAG, "_retention_fast"}, Meta: map[string]int64{"id": parseID(id)}, SeedingLimits: &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1, EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1}}
	w := &watchTask{ID: id, Hash: t.InfoHash, Size: gib, Fast: true, Deadline: 20000}
	return t, w
}

type watchFakeClient struct {
	*fakeClient
	pauses       int
	onFresh      func(*client.Torrent)
	trackerErr   bool
	trackers     client.TorrentTrackers
	clientConfig *config.ClientConfigStruct
}

func (f *watchFakeClient) GetTorrentFresh(hash string) (*client.Torrent, error) {
	t := f.created[hash]
	if f.onFresh != nil {
		f.onFresh(t)
	}
	return t, nil
}
func (f *watchFakeClient) PauseTorrents(hashes []string) error {
	f.pauses++
	for _, h := range hashes {
		f.created[h].State = "paused"
	}
	return nil
}
func (f *watchFakeClient) GetTorrentTrackers(string) (client.TorrentTrackers, error) {
	if f.trackerErr {
		return f.trackers, errors.New("tracker read failed")
	}
	if f.trackers != nil {
		return f.trackers, nil
	}
	return client.TorrentTrackers{{Status: "working", Url: "https://a.x-anime.cc/hidden"}}, nil
}

func (f *watchFakeClient) GetClientConfig() *config.ClientConfigStruct {
	if f.clientConfig != nil {
		return f.clientConfig
	}
	return f.fakeClient.GetClientConfig()
}

func watchCompletedFixture(ids ...string) (*watchFakeClient, *fakeSite, *watchState, int64) {
	f, p, _ := fixture()
	now := time.Now().Unix()
	s := newWatchState("local")
	s.AccountFingerprint = strings.Repeat("a", 64)
	p.account.AccountFingerprint = s.AccountFingerprint
	p.account.ObservedAt = now
	for _, id := range ids {
		tor, w := watchFixture(id)
		tor.SizeCompleted, tor.State = tor.Size, "seeding"
		w.Deadline, w.CompletedAt = now+86400, now-1801
		f.torrents = append(f.torrents, tor)
		f.created[tor.InfoHash] = tor
		s.Tasks[id] = w
		row := candidate(int(parseID(id)), gib)
		row.ActivityState, row.DiscountEndTime = "seeding", w.Deadline
		p.candidates = append(p.candidates, row)
	}
	return &watchFakeClient{fakeClient: f}, p, s, now
}

func TestWatchBoundedObservationRejectsMissingOrConflictingEvidence(t *testing.T) {
	for _, mode := range []string{"missing", "conflicting", "failed"} {
		t.Run(mode, func(t *testing.T) {
			fc, p, s, now := watchCompletedFixture("1", "2", "3")
			s.Observations = []watchObservation{{At: now - 1800, IDs: []string{"1", "2"}, Points: p.account.SeedingPoints - 1}}
			p.onCandidates = func(_ int, rows []*site.Torrent) []*site.Torrent {
				if mode == "conflicting" {
					changed := *rows[0]
					changed.ActivityState = "uploading"
					return append(append([]*site.Torrent{}, rows...), &changed)
				}
				return rows[1:]
			}
			if mode == "failed" {
				// The real adapter returns an error, rather than partial rows,
				// when its multi-page scan discovers conflicting duplicate evidence.
				p.candidateErr = errors.New("candidate snapshot changed")
			}
			if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 3}, time.Now); err != nil {
				t.Fatal(err)
			}
			if p.candidateCalls != 1 || s.Tasks["1"].SiteSeeding || s.Tasks["1"].CoverageGap != 1 || s.FastPassed {
				t.Fatalf("bounded scan accepted missing or conflicting evidence: calls=%d seeding=%v gap=%d passed=%v",
					p.candidateCalls, s.Tasks["1"].SiteSeeding, s.Tasks["1"].CoverageGap, s.FastPassed)
			}
		})
	}
}

func TestWatchTrackerEvidenceRequiresKnownHostAndSuccessfulRead(t *testing.T) {
	for _, tc := range []struct {
		name, address, status, message string
		readError, wantOK              bool
	}{
		{"known tracker", "https://a.x-anime.cc/announce", "working", "", false, true},
		{"foreign tracker", "https://unrelated.invalid/announce", "working", "", false, false},
		{"host suffix spoof", "https://a.x-anime.cc.unrelated.invalid/announce", "working", "", false, false},
		{"unverified protocol", "http://a.x-anime.cc/announce", "working", "", false, false},
		{"working with failure", "https://a.x-anime.cc/announce", "working", "", true, false},
		{"updating", "https://a.x-anime.cc/announce", "updating", "", false, false},
		{"reported error", "https://a.x-anime.cc/announce", "working", "tracker rejected announce", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc, p, s, _ := watchCompletedFixture("1", "2")
			fc.trackers = client.TorrentTrackers{{Url: tc.address, Status: tc.status, Msg: tc.message}}
			fc.trackerErr = tc.readError
			if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, time.Now); err != nil {
				t.Fatal(err)
			}
			for _, w := range s.Tasks {
				if got := w.TrackerOKAt > 0; got != tc.wantOK {
					t.Fatalf("tracker evidence accepted=%v want=%v", got, tc.wantOK)
				}
			}
			if got := len(s.Observations) > 0; got != tc.wantOK {
				t.Fatalf("qualified observation=%v want=%v", got, tc.wantOK)
			}
		})
	}
}

func TestWatchTrackerFailureCannotReuseEarlierSuccessfulObservation(t *testing.T) {
	fc, p, s, now := watchCompletedFixture("1", "2")
	first := now - 1800
	p.account.ObservedAt = first
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, func() time.Time { return time.Unix(first, 0) }); err != nil {
		t.Fatal(err)
	}
	if len(s.Observations) != 1 {
		t.Fatal("missing first qualified observation")
	}
	p.account.ObservedAt = now
	p.account.SeedingPoints++
	fc.trackerErr = true
	fc.trackers = client.TorrentTrackers{{Url: "https://a.x-anime.cc/announce", Status: "working"}}
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, func() time.Time { return time.Unix(now, 0) }); err != nil {
		t.Fatal(err)
	}
	if s.FastPassed || len(s.Observations) != 1 {
		t.Fatal("failed current tracker read reused older evidence to accept a second observation")
	}
}

func TestWatchSlowSiteReadsCannotSupplyMissingCreditObservationTime(t *testing.T) {
	_, p, s, now := watchCompletedFixture("1", "2")
	first := now - 1800
	s.Observations = []watchObservation{{At: first, IDs: []string{"1", "2"}, Points: p.account.SeedingPoints - 1}}
	for _, w := range s.Tasks {
		w.Complete, w.ProtectionOK, w.SiteSeeding = true, true, true
		w.TrackerOK = true
		w.ObservedAt, w.SiteObservedAt, w.TrackerOKAt = now, now, now
	}
	// Account evidence is still within the 300s freshness bound, but only
	// 1600s separate the account counters. Later site reads must not turn that
	// interval into the required 1800s of post-completion credit observation.
	p.account.ObservedAt = now - 200
	addWatchObservation(s, p.account, now)
	if s.FastPassed {
		t.Fatal("network processing time was counted as account observation spacing")
	}
}

func TestWatchAccountMismatchCannotPauseUsingNewAccountPromotion(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	fc, p, s, _ := watchCompletedFixture("1")
	tor := fc.torrents[0]
	tor.SizeCompleted, tor.State = 0, "downloading"
	p.account.AccountFingerprint = strings.Repeat("b", 64)
	p.candidates[0].DownloadMultiplier = 1
	err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Apply: true, Pages: 1}, time.Now)
	if err == nil || fc.pauses != 0 || p.candidateCalls != 0 {
		t.Fatalf("changed-account promotion was consumed: pauses=%d candidateReads=%d err=%v", fc.pauses, p.candidateCalls, err)
	}
}

func TestWatchAccountFailureDoesNotRetainStaleAllSettled(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1")
	fc.torrents[0].SizeCompleted, fc.torrents[0].State = 0, "downloading"
	s.AllSettled = true
	p.accountErr = errors.New("temporary account read failure")
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, time.Now); err == nil || s.AllSettled {
		t.Fatalf("active incomplete task was considered settled: settled=%v err=%v", s.AllSettled, err)
	}
}

func TestWatchClientBindingSeparatesEndpointAndAccount(t *testing.T) {
	base := config.ClientConfigStruct{Type: "qbittorrent", Url: "https://qb.invalid/private/", Username: "alice", Password: "marker-password"}
	f := &watchFakeClient{clientConfig: &base}
	first, err := watchClientBinding(f)
	if err != nil || len(first) != 64 || strings.Contains(first, "marker") {
		t.Fatalf("invalid client identity digest: %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*config.ClientConfigStruct)
		same   bool
	}{
		{"host case", func(c *config.ClientConfigStruct) { c.Url = "https://QB.INVALID/private/" }, true},
		{"password rotation", func(c *config.ClientConfigStruct) { c.Password = "new-password" }, true},
		{"different host", func(c *config.ClientConfigStruct) { c.Url = "https://different.invalid/private/" }, false},
		{"different port", func(c *config.ClientConfigStruct) { c.Url = "https://qb.invalid:8443/private/" }, false},
		{"different reverse proxy path", func(c *config.ClientConfigStruct) { c.Url = "https://qb.invalid/another/" }, false},
		{"different user", func(c *config.ClientConfigStruct) { c.Username = "bob" }, false},
		{"different adapter", func(c *config.ClientConfigStruct) { c.Type = "another" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := base
			tc.change(&changed)
			got, err := watchClientBinding(&watchFakeClient{clientConfig: &changed})
			if err != nil || (got == first) != tc.same {
				t.Fatalf("binding equality=%v want=%v err=%v", got == first, tc.same, err)
			}
		})
	}
}

func TestWatchGuardPreflightAndReadback(t *testing.T) {
	for _, mode := range []string{"pause", "completed", "protected_changed", "dry_run"} {
		t.Run(mode, func(t *testing.T) {
			oldDir := config.ConfigDir
			config.ConfigDir = t.TempDir()
			defer func() { config.ConfigDir = oldDir }()
			tor, w := watchFixture("1")
			f := &watchFakeClient{fakeClient: &fakeClient{created: map[string]*client.Torrent{tor.InfoHash: tor}}}
			if mode == "completed" {
				f.onFresh = func(t *client.Torrent) { t.SizeCompleted = t.Size; t.State = "seeding" }
			}
			if mode == "protected_changed" {
				f.onFresh = func(t *client.Torrent) { t.Tags = []string{"site:ilolicon"} }
			}
			err := guardWatchTask(context.Background(), f, w, "free_deadline_within_two_hours", mode != "dry_run")
			if mode == "protected_changed" {
				if err == nil {
					t.Fatal("changed protection accepted")
				}
			} else if err != nil {
				t.Fatal(err)
			}
			expected := 0
			if mode == "pause" {
				expected = 1
				if !w.Paused {
					t.Fatal("readback missing")
				}
			}
			if f.pauses != expected {
				t.Fatalf("pauses=%d", f.pauses)
			}
		})
	}
}

func TestWatchDeadlineMissingIsNotFreeOrExtension(t *testing.T) {
	tor, w := watchFixture("1")
	w.Deadline = 10000
	if got := keepEarlier(w.Deadline, 12000); got != 10000 {
		t.Fatal(got)
	}
	if got := keepEarlier(w.Deadline, -1); got != 10000 {
		t.Fatal(got)
	}
	if got := watchPauseReason(w, tor, nil, 3000); got != "known_deadline_near_evidence_missing" {
		t.Fatal(got)
	}
	tor.SizeCompleted = tor.Size
	if got := watchPauseReason(w, tor, &site.Torrent{DownloadMultiplier: 1}, 11000); got != "" {
		t.Fatal("completed task paused")
	}
}

func TestWatchCreditRequiresRepeatedEnrollmentAfterCompletion(t *testing.T) {
	s := newWatchState("local")
	for _, id := range []string{"1", "2"} {
		_, w := watchFixture(id)
		w.Complete = true
		w.CompletedAt = 100
		w.TrackerOKAt = 110
		w.TrackerOK = true
		w.ObservedAt = 110
		w.ProtectionOK = true
		w.SiteSeeding = true
		w.SiteObservedAt = 110
		s.Tasks[id] = w
	}
	a := &nexusphp.IloliRetentionSnapshot{ObservedAt: 110, SeedingPoints: 500, PointsPerHour: 27, FeaturedCount: 123}
	addWatchObservation(s, a, 110)
	if s.FastPassed {
		t.Fatal("first sample passed")
	}
	for _, w := range s.Tasks {
		w.SiteObservedAt = 1909
		w.TrackerOKAt = 1909
		w.ObservedAt = 1909
	}
	a.SeedingPoints = 501
	a.ObservedAt = 1909
	addWatchObservation(s, a, 1909)
	if s.FastPassed {
		t.Fatal("less than 30 minutes passed")
	}
	for _, w := range s.Tasks {
		w.SiteObservedAt = 1910
		w.TrackerOKAt = 1910
		w.ObservedAt = 1910
	}
	a.SeedingPoints = 500
	a.ObservedAt = 1910
	addWatchObservation(s, a, 1910)
	if s.FastPassed {
		t.Fatal("no cumulative credit passed")
	}
	a.SeedingPoints = 501
	a.ObservedAt = 1911
	for _, w := range s.Tasks {
		w.SiteObservedAt, w.TrackerOKAt, w.ObservedAt = 1911, 1911, 1911
	}
	addWatchObservation(s, a, 1911)
	if !s.FastPassed {
		t.Fatal("completed enrollment and later credit not accepted")
	}
}

func TestWatchWholePoolIncreaseAndUploadingAreInsufficient(t *testing.T) {
	s := newWatchState("local")
	_, w := watchFixture("1")
	w.Complete = true
	w.ProtectionOK = true
	w.CompletedAt = 10
	w.TrackerOKAt = 20
	w.ObservedAt = 20
	w.SiteObservedAt = 20
	s.Tasks[w.ID] = w
	addWatchObservation(s, &nexusphp.IloliRetentionSnapshot{SeedingPoints: 99999}, 20)
	if len(s.Observations) > 0 || s.FastPassed {
		t.Fatal("unattributed points accepted")
	}
}

func TestWatchStatePersistenceAndImport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, created, err := loadWatchState(path, "local")
	if err != nil || !created {
		t.Fatal(err)
	}
	_, w := watchFixture("1")
	s.Tasks[w.ID] = w
	if err = saveWatchState(path, s); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	if info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
	loaded, created, err := loadWatchState(path, "local")
	if err != nil || created || loaded.Tasks["1"].Deadline != 20000 {
		t.Fatal(err)
	}
	if _, _, err = loadWatchState(path, "different"); err == nil {
		t.Fatal("different client reused state")
	}
	data, _ := json.Marshal(map[string]any{"torrents": []*watchTask{w}})
	legacy := filepath.Join(t.TempDir(), "old.json")
	os.WriteFile(legacy, data, 0600)
	imported := newWatchState("local")
	if err = importWatchState(imported, legacy); err != nil {
		t.Fatal(err)
	}
	if imported.Tasks["1"].Deadline != 20000 || len(imported.Observations) > 0 {
		t.Fatal("wrong import")
	}
	os.WriteFile(path, []byte("{broken"), 0600)
	if _, _, err = loadWatchState(path, "local"); err == nil {
		t.Fatal("corrupt state reset")
	}
}

func TestWatchGuardsDeadlineDespiteAccountFailure(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	f, p, _ := fixture()
	tor, w := watchFixture("1")
	now := time.Now().Unix()
	w.Deadline = now + 120
	f.torrents = []*client.Torrent{tor}
	f.created[tor.InfoHash] = tor
	fc := &watchFakeClient{fakeClient: f}
	s := newWatchState("local")
	s.Tasks[w.ID] = w
	p.accountErr = context.DeadlineExceeded
	err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Apply: true, Pages: 1}, time.Now)
	if err == nil || fc.pauses != 1 || !w.Paused {
		t.Fatalf("err=%v pauses=%d paused=%v", err, fc.pauses, w.Paused)
	}
	if s.Failures["account"] != 1 {
		t.Fatal("failure not recorded")
	}
}

func TestWatchStateRejectsHistoricalEvidenceWithoutIdentityBindings(t *testing.T) {
	for _, mode := range []string{"missing client binding", "missing account binding", "passed without bindings", "both bindings present"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			s := newWatchState("local")
			_, w := watchFixture("1")
			s.Tasks[w.ID] = w
			s.ClientFingerprint, s.AccountFingerprint = strings.Repeat("a", 64), strings.Repeat("b", 64)
			s.Observations = []watchObservation{{At: 100, IDs: []string{"1"}, Points: 500}}
			switch mode {
			case "missing client binding":
				s.ClientFingerprint = ""
			case "missing account binding":
				s.AccountFingerprint = ""
			case "passed without bindings":
				s.ClientFingerprint, s.AccountFingerprint = "", ""
				s.Observations, s.FastPassed = nil, true
			}
			if err := saveWatchState(path, s); err != nil {
				t.Fatal(err)
			}
			_, _, err := loadWatchState(path, "local")
			if (err == nil) != (mode == "both bindings present") {
				t.Fatalf("historical identity binding accepted unexpectedly: mode=%s err=%v", mode, err)
			}
		})
	}
}

func TestWatchAttentionUsesActualAdapterAuthenticationCategories(t *testing.T) {
	for _, detail := range []string{"Iloli evidence phase=candidate_fetch page=0 HTTP=200 category=login_required: page contains a login form", "Iloli evidence phase=candidate_fetch page=0 HTTP=403 category=http_status: page could not be read", "Iloli evidence phase=candidate_parse page=0 HTTP=0 category=parser_unavailable: Iloli torrent parser is unavailable"} {
		s := newWatchState("local")
		s.ErrorDetails = map[string]string{"fast_candidates": detail}
		if watchAttentionError(s) == nil {
			t.Fatal("explicit authentication/parse failure was not surfaced")
		}
	}
	s := newWatchState("local")
	s.ErrorDetails = map[string]string{"fast_candidates": "Iloli evidence phase=candidate_fetch page=0 HTTP=0 category=transport_timeout: page could not be read"}
	s.Failures["fast_candidates"] = 1
	if watchAttentionError(s) != nil {
		t.Fatal("one transient failure escalated")
	}
}
