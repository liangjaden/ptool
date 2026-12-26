package brush

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
	log "github.com/sirupsen/logrus"
)

func TestRatioAdmissionSkipsOversizedDiskCandidateForOneThatFits(t *testing.T) {
	c, s := ratioFixture(t)
	c.status.FreeSpaceOnDisk = 2048
	large := *s.rows[0]
	large.Id, large.DownloadUrl, large.Size, large.Seeders, large.Leechers = "piggo.2", "2", 4096, 1, 100
	s.rows = append([]*site.Torrent{&large}, s.rows...)
	added, err := runRatioBrush(context.Background(), c, s, cycleOptions{})
	if err != nil || added != 1 || c.adds != 1 || s.downloads != 1 || c.torrents[0].Meta["id"] != 1 {
		t.Fatalf("fit candidate was missed: added=%d downloads=%d err=%v", added, s.downloads, err)
	}
}

func TestRatioAdmissionExplainsEmptyScanAndDiskReservation(t *testing.T) {
	c, s := ratioFixture(t)
	var output bytes.Buffer
	previousOutput, previousLevel := log.StandardLogger().Out, log.GetLevel()
	log.SetOutput(&output)
	log.SetLevel(log.InfoLevel)
	t.Cleanup(func() { log.SetOutput(previousOutput); log.SetLevel(previousLevel) })
	large := *s.rows[0]
	large.Size = s.cfg.BrushTorrentMaxSizeLimitValue + 1
	s.rows[0].Leechers = 0
	s.rows = append(s.rows, &large)
	if n, err := runRatioBrush(context.Background(), c, s, cycleOptions{DryRun: true}); err != nil || n != 0 || s.downloads != 0 {
		t.Fatalf("empty preview mutated or failed: %d %v", n, err)
	}
	for _, want := range []string{"scanned=2 eligible=0", "above_size_limit", "no_download_demand", "disk: free=", "attempts=0 added=0"} {
		if !strings.Contains(output.String(), want) {
			t.Fatalf("missing diagnostic %q: %s", want, output.String())
		}
	}
	c.status.UnfinishedSize = c.status.FreeSpaceOnDisk
	output.Reset()
	if _, err := runRatioBrush(context.Background(), c, s, cycleOptions{}); err != nil || s.downloads != 0 || !strings.Contains(output.String(), "no disk budget") {
		t.Fatalf("unfinished reservations were not explained: %v %s", err, output.String())
	}
}

func TestRatioBudgetReservesPostedTrafficAllAdmissionsAndOtherDownloads(t *testing.T) {
	now := util.Now()
	p := &site.RatioBrushPolicy{MinRatio: 2, DownloadReserve: 20, MaxAdds: 1}
	snap := &site.RatioBrushSnapshot{AccountID: "a", UploadedLowerBound: 1000, DownloadedUpperBound: 10, ObservedAt: now}
	ledger := &ratioLedger{Reservations: map[string]ratioReservation{"accepted": {Size: 100, Stage: "accepted", Client: "other-client"}}}
	jobs := []*client.Torrent{
		{InfoHash: "accepted", Tags: []string{client.RatioBrushTag, "site:piggo"}, Size: 100, SizeTotal: 100, SizeCompleted: 100},
		{InfoHash: "manual", TrackerBaseDomain: "piggo.me", Size: 80, SizeTotal: 100, SizeCompleted: 70},
		{InfoHash: "old-complete", TrackerBaseDomain: "piggo.me", Size: 10000, SizeTotal: 10000, SizeCompleted: 10000},
	}
	budget, err := ratioDownloadBudget(snap, p, ledger, jobs, "piggo", now)
	if err != nil || budget != 270 {
		t.Fatalf("budget=%d err=%v", budget, err)
	}
	// An admitted task's disappearance or completion cannot free the debt.
	if next, err := ratioDownloadBudget(snap, p, ledger, nil, "piggo", now); err != nil || next != 370 {
		t.Fatalf("lost persistent reservation: %d %v", next, err)
	}
	for _, name := range []string{"HR unread", "stale", "untracked API task", "overflow", "bad ratio"} {
		t.Run(name, func(t *testing.T) {
			copy := *snap
			policy := *p
			rows := jobs
			switch name {
			case "HR unread":
				copy.HRUnread = 1
			case "stale":
				copy.ObservedAt = now - 61
			case "untracked API task":
				rows = append(append([]*client.Torrent{}, jobs...), &client.Torrent{InfoHash: "untracked", Tags: []string{client.RatioBrushTag}})
			case "overflow":
				copy.UploadedLowerBound = math.MaxInt64
				policy.MinRatio = 0.5
			case "bad ratio":
				policy.MinRatio = math.NaN()
			}
			if _, err := ratioDownloadBudget(&copy, &policy, ledger, rows, "piggo", now); err == nil {
				t.Fatal("unsafe budget accepted")
			}
		})
	}
	for _, up := range []int64{259, 260, 261} {
		copy := *snap
		copy.UploadedLowerBound = up
		if fit := ratioObligationsFit(&copy, p, ledger, nil, "piggo"); fit != (up >= 260) {
			t.Fatalf("exact boundary up=%d fit=%v", up, fit)
		}
	}
}

type ratioFakeSource struct {
	site.Site
	cfg                     *config.SiteConfigStruct
	policy                  site.RatioBrushPolicy
	snapshot                site.RatioBrushSnapshot
	rows                    []*site.Torrent
	contents                []byte
	reads, downloads, lists int
	onRead                  func(int, *site.RatioBrushSnapshot)
}

func (s *ratioFakeSource) GetName() string                         { return "piggo" }
func (s *ratioFakeSource) GetSiteConfig() *config.SiteConfigStruct { return s.cfg }
func (s *ratioFakeSource) GetRatioBrushPolicy() (*site.RatioBrushPolicy, error) {
	return &s.policy, nil
}
func (s *ratioFakeSource) GetRatioBrushSnapshot() (*site.RatioBrushSnapshot, error) {
	s.reads++
	v := s.snapshot
	v.ObservedAt = util.Now()
	if s.onRead != nil {
		s.onRead(s.reads, &v)
	}
	return &v, nil
}
func (s *ratioFakeSource) GetLatestTorrents(bool) ([]*site.Torrent, error) {
	s.lists++
	return s.rows, nil
}
func (s *ratioFakeSource) DownloadTorrent(string) ([]byte, string, string, error) {
	s.downloads++
	return s.contents, "", "1", nil
}

type ratioFakeClient struct {
	additionSpaceClient
	cfg                                            config.ClientConfigStruct
	adds, resumes                                  int
	addErr                                         error
	missingProtection, missingLimits, ignoreResume bool
	completeOnAdd                                  bool
	onAdd                                          func()
	onFresh                                        func(int, *client.Torrent)
	freshReads                                     int
	resumeErr                                      error
}

func (c *ratioFakeClient) GetName() string                             { return "local" }
func (c *ratioFakeClient) GetClientConfig() *config.ClientConfigStruct { return &c.cfg }
func (c *ratioFakeClient) AddTorrent(body []byte, option *client.TorrentOption, meta map[string]int64) error {
	c.adds++
	if c.addErr != nil {
		return c.addErr
	}
	info, _ := torrentutil.ParseTorrent(body)
	if !option.Pause || !option.DisableSeedingLimits {
		panic("new API task must be admitted paused with seed limits disabled")
	}
	job := &client.Torrent{InfoHash: info.InfoHash, Size: info.Size, SizeTotal: info.Size, State: "paused", Category: option.Category, Tags: append([]string{}, option.Tags...), Meta: meta,
		SeedingLimits: &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1, EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1}}
	if c.missingProtection {
		job.Tags = []string{"site:piggo"}
	}
	if c.missingLimits {
		job.SeedingLimits = nil
	}
	if c.completeOnAdd {
		job.SizeCompleted = job.Size
		job.State = "completed"
	}
	c.torrents = append(c.torrents, job)
	if c.onAdd != nil {
		c.onAdd()
	}
	return nil
}
func (c *ratioFakeClient) GetTorrentFresh(hash string) (*client.Torrent, error) {
	for _, job := range c.torrents {
		if job.InfoHash == hash {
			c.freshReads++
			if c.onFresh != nil {
				c.onFresh(c.freshReads, job)
			}
			return job, nil
		}
	}
	return nil, nil
}
func (c *ratioFakeClient) ResumeTorrents(hashes []string) error {
	c.resumes++
	if !c.ignoreResume {
		for _, job := range c.torrents {
			if job.InfoHash == hashes[0] {
				job.State = "downloading"
			}
		}
	}
	return c.resumeErr
}

func ratioFixture(t *testing.T) (*ratioFakeClient, *ratioFakeSource) {
	t.Helper()
	previous := config.ConfigDir
	oldObserve, oldInterval := ratioObservationTimeout, ratioObservationInterval
	ratioObservationTimeout, ratioObservationInterval = 50*time.Millisecond, time.Millisecond
	config.ConfigDir = t.TempDir()
	t.Cleanup(func() {
		config.ConfigDir = previous
		ratioObservationTimeout, ratioObservationInterval = oldObserve, oldInterval
	})
	body, err := bencode.Marshal(map[string]any{"announce": "https://tracker.example/announce", "info": map[string]any{"name": "ratio-test", "length": int64(1024), "piece length": int64(1024), "pieces": string(make([]byte, 20)), "private": int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	c := &ratioFakeClient{additionSpaceClient: additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 10000000}}, cfg: config.ClientConfigStruct{BrushMaxTorrents: 100, BrushMaxDownloadingTorrents: 6}}
	s := &ratioFakeSource{cfg: &config.SiteConfigStruct{Type: "piggo-api", BrushRatioBased: true, BrushTorrentMaxSizeLimitValue: 100000, BrushMaxDiskSizeValue: 1000000, TorrentUploadSpeedLimitValue: 1000000},
		policy: site.RatioBrushPolicy{MinRatio: 2, MaxAdds: 1}, snapshot: site.RatioBrushSnapshot{AccountID: "9", UploadedLowerBound: 100000, ObservedAt: util.Now()}, contents: body,
		rows: []*site.Torrent{{Id: "piggo.1", DownloadUrl: "1", Name: "ratio-test", Size: 1024, Seeders: 10, Leechers: 1, Time: util.Now(), UploadMultiplier: 1, DownloadMultiplier: 1, HasHnR: true, Paid: true, PolicyUnknown: true, DiscountEndTime: -1}}}
	return c, s
}

func TestRatioAdmissionPreservesHRUntilManualReview(t *testing.T) {
	c, s := ratioFixture(t)
	added, err := runRatioBrush(context.Background(), c, s, cycleOptions{})
	if err != nil || added != 1 || c.adds != 1 || c.resumes != 1 {
		t.Fatalf("added=%d client=%d resumes=%d err=%v", added, c.adds, c.resumes, err)
	}
	job := c.torrents[0]
	if !job.IsBrushProtected() || !job.HasTag(client.BrushHRPendingTag) || !job.SeedingLimits.Disabled() || findManagedBrushTorrent(c.torrents, job.InfoHash) != nil {
		t.Fatalf("new H&R task is not retained: %+v", job)
	}
	files, _ := filepath.Glob(filepath.Join(config.ConfigDir, "ratio-brush", "*.json"))
	if len(files) != 1 {
		t.Fatal("missing persistent account reservation")
	}
	ledger, err := loadRatioLedger(files[0], "piggo-api:9")
	if err != nil || len(ledger.Reservations) != 1 || ledger.Reservations[job.InfoHash].Size != 1024 {
		t.Fatalf("ledger=%+v err=%v", ledger, err)
	}
	// Zero unread mail and ample seeding time do not discharge the markers.
	job.SeedingTime = 9999999
	job.SizeCompleted = job.Size
	job.State = "seeding"
	if _, err = runRatioBrush(context.Background(), c, s, cycleOptions{Force: true}); err != nil || c.adds != 1 || c.resumes != 1 || !job.IsBrushProtected() {
		t.Fatalf("HR proof was fabricated: %v", err)
	}
}

func TestRatioAdmissionStopsOnLateAccountOrProtectionFailures(t *testing.T) {
	for _, name := range []string{"late ratio", "late HR mail", "account switch", "lost tags", "unknown seed limits", "resume budget falls", "resume ignored", "completed resume ignored", "uncertain add", "assessment"} {
		t.Run(name, func(t *testing.T) {
			c, s := ratioFixture(t)
			s.onRead = func(n int, v *site.RatioBrushSnapshot) {
				if n == 3 {
					switch name {
					case "late ratio":
						v.UploadedLowerBound = 100
					case "late HR mail":
						v.HRUnread = 1
					case "account switch":
						v.AccountID = "other"
					}
				}
				if n == 4 && name == "resume budget falls" {
					v.UploadedLowerBound = 0
				}
			}
			c.missingProtection = name == "lost tags"
			c.missingLimits = name == "unknown seed limits"
			c.ignoreResume = name == "resume ignored" || name == "completed resume ignored"
			c.completeOnAdd = name == "completed resume ignored"
			if name == "uncertain add" {
				c.addErr = errors.New("timeout")
			}
			if name == "assessment" {
				s.cfg.AssessmentEnabled = true
			}
			_, err := runRatioBrush(context.Background(), c, s, cycleOptions{Force: true})
			accountWide := name == "late ratio" || name == "late HR mail" || name == "account switch" || name == "assessment"
			if accountWide && err == nil {
				t.Fatal("account-wide gate was bypassed")
			}
			if !accountWide && err != nil {
				t.Fatalf("task-local observation blocked the account: %v", err)
			}
			if name != "resume ignored" && name != "completed resume ignored" && c.resumes != 0 {
				t.Fatal("unverified task was started")
			}
			if c.adds > 0 {
				files, _ := filepath.Glob(filepath.Join(config.ConfigDir, "ratio-brush", "*.json"))
				if len(files) != 1 {
					t.Fatal("uncertain admission lost its budget")
				}
				state, loadErr := loadRatioLedger(files[0], "piggo-api:9")
				if loadErr != nil || len(state.Reservations) != 1 {
					t.Fatalf("pending outcome must remain loadable for reconciliation: %v", loadErr)
				}
				for _, record := range state.Reservations {
					if record.Stage == "accepted" && !record.StartPending {
						t.Fatal("uncertain task was treated as fully started")
					}
				}
			}
		})
	}
}

func TestRatioPreviewAndNoBudgetDoNotDownloadMetadata(t *testing.T) {
	for _, name := range []string{"preview", "no budget", "NoAdd", "HR mail", "known paid"} {
		t.Run(name, func(t *testing.T) {
			c, s := ratioFixture(t)
			op := cycleOptions{DryRun: name == "preview"}
			switch name {
			case "no budget":
				s.snapshot.UploadedLowerBound = 0
			case "NoAdd":
				c.status.NoAdd = true
			case "HR mail":
				s.snapshot.HRUnread = 1
			case "known paid":
				s.rows[0].PolicyUnknown = false
			}
			_, err := runRatioBrush(context.Background(), c, s, op)
			if name == "HR mail" && (err == nil || !strings.Contains(err.Error(), "H&R")) {
				t.Fatalf("notification ignored: %v", err)
			}
			if c.adds != 0 || c.resumes != 0 || s.downloads != 0 {
				t.Fatalf("unexpected side effects: %d/%d/%d", c.adds, c.resumes, s.downloads)
			}
		})
	}
}

func ratioTestState(t *testing.T, record ratioReservation, hash string) (string, *ratioLedger) {
	t.Helper()
	path := filepath.Join(config.ConfigDir, "ratio-brush", fmt.Sprintf("%x.json", sha256.Sum256([]byte("piggo-api:9"))))
	state := &ratioLedger{Version: 1, Account: "piggo-api:9", Reservations: map[string]ratioReservation{hash: record}}
	if err := saveRatioLedger(path, state); err != nil {
		t.Fatal(err)
	}
	return path, state
}
func ratioExisting(t *testing.T, c *ratioFakeClient, s *ratioFakeSource, startPolicy string) (string, string) {
	t.Helper()
	tags := []string{"site:piggo", client.RatioBrushTag, client.BrushHRPendingTag, config.HR_TAG, config.TORRENT_NODEL_TAG}
	if err := c.AddTorrent(s.contents, &client.TorrentOption{Category: config.BRUSH_CAT, Tags: tags, Pause: true, DisableSeedingLimits: true}, map[string]int64{"id": 1}); err != nil {
		t.Fatal(err)
	}
	c.adds = 0
	job := c.torrents[0]
	path, _ := ratioTestState(t, ratioReservation{ID: "1", Client: "local", Size: job.Size, Stage: "prepared", StartPolicy: startPolicy, StartPending: startPolicy == "resume"}, job.InfoHash)
	return path, job.InfoHash
}
func TestRatioPreparedTaskRecoversWithoutRedownloadOrDuplicate(t *testing.T) {
	c, s := ratioFixture(t)
	path, hash := ratioExisting(t, c, s, "resume")
	for i := 0; i < 2; i++ {
		if _, err := runRatioBrush(context.Background(), c, s, cycleOptions{ReconcileOnly: true}); err != nil {
			t.Fatal(err)
		}
	}
	if c.adds != 0 || c.resumes != 1 || s.downloads != 0 || s.lists != 0 {
		t.Fatalf("recovery replayed work: adds=%d resumes=%d metadata=%d", c.adds, c.resumes, s.downloads)
	}
	state, err := loadRatioLedger(path, "piggo-api:9")
	if err != nil {
		t.Fatal(err)
	}
	r := state.Reservations[hash]
	if r.Stage != "accepted" || r.StartPending || r.Size != 1024 || !c.torrents[0].IsBrushProtected() {
		t.Fatalf("bad recovered state: %+v", r)
	}
}
func TestRatioUnknownSubmissionIsIsolatedButReservesAllBudgets(t *testing.T) {
	for _, name := range []string{"other candidate proceeds", "disk reserved"} {
		t.Run(name, func(t *testing.T) {
			c, s := ratioFixture(t)
			if name == "disk reserved" {
				c.status.FreeSpaceOnDisk = 4096
			}
			path, _ := ratioTestState(t, ratioReservation{ID: "999", Client: "local", Size: 4096, Stage: "prepared", StartPolicy: "resume", StartPending: true}, strings.Repeat("a", 40))
			added, err := runRatioBrush(context.Background(), c, s, cycleOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want := 1
			if name == "disk reserved" {
				want = 0
			}
			if added != want || c.adds != want || s.downloads != want {
				t.Fatalf("task-local unknown outcome blocked or overspent: added=%d metadata=%d", added, s.downloads)
			}
			state, err := loadRatioLedger(path, "piggo-api:9")
			if err != nil {
				t.Fatal(err)
			}
			if state.Reservations[strings.Repeat("a", 40)].Size != 4096 {
				t.Fatal("unknown submission lost its budget")
			}
		})
	}
}
func TestRatioAsyncAdmissionMaySettleAfterMoreThanFiveObservations(t *testing.T) {
	c, s := ratioFixture(t)
	c.onAdd = func() { c.torrents[0].State = "checking" }
	c.onFresh = func(n int, job *client.Torrent) {
		if n == 9 {
			job.State = "paused"
		}
	}
	added, err := runRatioBrush(context.Background(), c, s, cycleOptions{})
	if err != nil || added != 1 || c.resumes != 1 || c.freshReads < 9 {
		t.Fatalf("async settling was rejected: added=%d reads=%d err=%v", added, c.freshReads, err)
	}
}
func TestRatioRecoveryHonorsHoldLegacyAndPreview(t *testing.T) {
	for _, mode := range []string{"explicit hold", "legacy intent unknown", "preview", "NoAdd"} {
		t.Run(mode, func(t *testing.T) {
			c, s := ratioFixture(t)
			policy := "resume"
			if mode == "explicit hold" {
				policy = "hold"
			}
			if mode == "legacy intent unknown" {
				policy = ""
			}
			path, _ := ratioExisting(t, c, s, policy)
			before, _ := os.ReadFile(path)
			options := cycleOptions{ReconcileOnly: true, DryRun: mode == "preview"}
			if mode == "NoAdd" {
				c.status.NoAdd = true
			}
			if _, err := runRatioBrush(context.Background(), c, s, options); err != nil {
				t.Fatal(err)
			}
			if c.resumes != 0 || c.adds != 0 || s.downloads != 0 {
				t.Fatal("held or preview task was started")
			}
			after, _ := os.ReadFile(path)
			if (mode == "preview" || mode == "NoAdd") && !bytes.Equal(before, after) {
				t.Fatal("preview/NoAdd rewrote the ledger")
			}
		})
	}
}
func TestRatioStartupUncertaintyUsesReadbackAndBoundedRetry(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		t.Run(fmt.Sprint(acknowledged), func(t *testing.T) {
			c, s := ratioFixture(t)
			path, hash := ratioExisting(t, c, s, "resume")
			c.resumeErr = errors.New("write acknowledgement lost")
			c.ignoreResume = !acknowledged
			if _, err := runRatioBrush(context.Background(), c, s, cycleOptions{ReconcileOnly: true}); err != nil {
				t.Fatal(err)
			}
			if c.resumes != 1 {
				t.Fatal("expected exactly one start attempt")
			}
			if _, err := runRatioBrush(context.Background(), c, s, cycleOptions{ReconcileOnly: true}); err != nil || c.resumes != 1 {
				t.Fatalf("immediate duplicate start: %v", err)
			}
			state, err := loadRatioLedger(path, "piggo-api:9")
			if err != nil {
				t.Fatal(err)
			}
			record := state.Reservations[hash]
			if acknowledged {
				if record.StartPending {
					t.Fatal("successful readback was ignored")
				}
			} else {
				if !record.StartPending || record.Stage != "accepted" {
					t.Fatal("unknown start lost task accounting")
				}
				record.LastStartAttempt -= ratioStartRetrySeconds + 1
				state.Reservations[hash] = record
				if err := saveRatioLedger(path, state); err != nil {
					t.Fatal(err)
				}
				c.ignoreResume = false
				c.resumeErr = nil
				if _, err := runRatioBrush(context.Background(), c, s, cycleOptions{ReconcileOnly: true}); err != nil || c.resumes != 2 {
					t.Fatalf("bounded next-cycle retry did not recover: %v", err)
				}
			}
		})
	}
}
func TestRatioRecoveryRequiresProtectionAndFreshAccount(t *testing.T) {
	for _, mode := range []string{"missing protection", "HR notification", "account changed", "insufficient ratio", "insufficient disk", "late NoAdd", "late disk change"} {
		t.Run(mode, func(t *testing.T) {
			c, s := ratioFixture(t)
			_, _ = ratioExisting(t, c, s, "resume")
			switch mode {
			case "missing protection":
				c.torrents[0].Tags = []string{"site:piggo"}
			case "HR notification":
				s.snapshot.HRUnread = 1
			case "account changed":
				s.onRead = func(n int, v *site.RatioBrushSnapshot) {
					if n > 1 {
						v.AccountID = "other"
					}
				}
			case "insufficient ratio":
				s.snapshot.UploadedLowerBound = 0
			case "insufficient disk":
				c.status.FreeSpaceOnDisk = 512
			case "late NoAdd", "late disk change":
				s.onRead = func(n int, _ *site.RatioBrushSnapshot) {
					if n == 2 {
						if mode == "late NoAdd" {
							c.status.NoAdd = true
						} else {
							c.status.FreeSpaceOnDisk = 512
						}
					}
				}
			}
			_, _ = runRatioBrush(context.Background(), c, s, cycleOptions{ReconcileOnly: true})
			if c.resumes != 0 || c.adds != 0 || s.downloads != 0 {
				t.Fatal("recovery bypassed a live gate")
			}
		})
	}
}

func TestRatioAddPausedIntentSurvivesLaterNormalCycles(t *testing.T) {
	c, s := ratioFixture(t)
	if added, err := runRatioBrush(context.Background(), c, s, cycleOptions{AddPaused: true}); err != nil || added != 1 {
		t.Fatalf("paused admission failed: added=%d err=%v", added, err)
	}
	if _, err := runRatioBrush(context.Background(), c, s, cycleOptions{ReconcileOnly: true}); err != nil {
		t.Fatal(err)
	}
	if c.resumes != 0 || c.adds != 1 || s.downloads != 1 || !ratioTaskPaused(c.torrents[0]) {
		t.Fatal("normal recovery started an explicitly held admission")
	}
}
