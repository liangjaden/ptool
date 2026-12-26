package brush

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

type qingwaProgressFakeSite struct {
	site.Site
	cfg                                *config.SiteConfigStruct
	snapshot                           site.QingwaProgressSnapshot
	row                                *site.QingwaProgressCandidate
	body                               []byte
	reads, lists, downloads, refreshes int
	onRead                             func(int, *site.QingwaProgressSnapshot)
	onRefresh                          func(int, *site.QingwaProgressCandidate)
}

func (*qingwaProgressFakeSite) GetName() string                           { return "qingwa" }
func (s *qingwaProgressFakeSite) GetSiteConfig() *config.SiteConfigStruct { return s.cfg }
func (s *qingwaProgressFakeSite) GetQingwaProgressSnapshot() (*site.QingwaProgressSnapshot, error) {
	s.reads++
	copy := s.snapshot
	account := *s.snapshot.QingwaRetentionSnapshot
	account.ObservedAt = util.Now()
	copy.QingwaRetentionSnapshot = &account
	if s.onRead != nil {
		s.onRead(s.reads, &copy)
	}
	return &copy, nil
}
func (s *qingwaProgressFakeSite) GetQingwaProgressCandidates(int) ([]*site.QingwaProgressCandidate, error) {
	s.lists++
	c := *s.row
	row := *c.Torrent
	c.Torrent = &row
	c.ObservedAt = util.Now()
	return []*site.QingwaProgressCandidate{&c}, nil
}
func (s *qingwaProgressFakeSite) RefreshQingwaProgressCandidate(c *site.QingwaProgressCandidate) (*site.QingwaProgressCandidate, error) {
	s.refreshes++
	copy := *c
	row := *c.Torrent
	copy.Torrent = &row
	copy.ObservedAt = util.Now()
	if s.onRefresh != nil {
		s.onRefresh(s.refreshes, &copy)
	}
	return &copy, nil
}
func (s *qingwaProgressFakeSite) DownloadTorrentById(string) ([]byte, string, error) {
	s.downloads++
	return s.body, "test.torrent", nil
}

type qingwaProgressFakeClient struct {
	ratioFakeClient
	removed   int
	keepFiles bool
}

func (c *qingwaProgressFakeClient) MakeCategory(category, path string) error {
	if category != client.QingwaProgressCategory {
		panic("unexpected category")
	}
	return nil
}

func (c *qingwaProgressFakeClient) AddTagsToTorrents(hashes, tags []string) error {
	for _, hash := range hashes {
		t, _ := c.GetTorrentFresh(hash)
		t.Tags = append(t.Tags, tags...)
	}
	return nil
}
func (c *qingwaProgressFakeClient) RemoveTagsFromTorrents(hashes, tags []string) error {
	for _, hash := range hashes {
		t, _ := c.GetTorrentFresh(hash)
		t.Tags = util.Filter(t.Tags, func(tag string) bool {
			for _, remove := range tags {
				if tag == remove {
					return false
				}
			}
			return true
		})
	}
	return nil
}
func (c *qingwaProgressFakeClient) PauseTorrents(hashes []string) error {
	for _, hash := range hashes {
		t, _ := c.GetTorrentFresh(hash)
		t.State = "paused"
	}
	return nil
}
func (c *qingwaProgressFakeClient) GetTorrent(hash string) (*client.Torrent, error) {
	return c.GetTorrentFresh(hash)
}
func (c *qingwaProgressFakeClient) GetTorrentsByContentPath(path string) ([]*client.Torrent, error) {
	var rows []*client.Torrent
	for _, t := range c.torrents {
		if t.ContentPath == path {
			rows = append(rows, t)
		}
	}
	if c.keepFiles {
		rows = append(rows, &client.Torrent{InfoHash: "other-shared"})
	}
	return rows, nil
}
func (c *qingwaProgressFakeClient) DeleteTorrents(hashes []string, files bool) error {
	for _, hash := range hashes {
		var next []*client.Torrent
		for _, t := range c.torrents {
			if t.InfoHash == hash {
				c.removed++
				if files {
					c.status.FreeSpaceOnDisk += t.Size
				}
				continue
			}
			next = append(next, t)
		}
		c.torrents = next
	}
	return nil
}

func qingwaProgressFixture(t *testing.T) (*qingwaProgressFakeClient, *qingwaProgressFakeSite) {
	t.Helper()
	prior := config.ConfigDir
	config.ConfigDir = t.TempDir()
	t.Cleanup(func() { config.ConfigDir = prior })
	body, err := bencode.Marshal(map[string]any{"announce": "https://tracker.example.invalid/announce", "info": map[string]any{"name": "qingwa-progress-test", "length": int64(256 << 20), "piece length": int64(256 << 20), "pieces": string(make([]byte, 20)), "private": int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	now := util.Now()
	account := &site.QingwaRetentionSnapshot{AccountFingerprint: strings.Repeat("a", 64), ObservedAt: now, JoinedAt: now - 400*86400, Rank: 1, SeedingPoints: 284738.6, UploadedLower: 5500 << 30, UploadedUpper: 5501 << 30, DownloadedLower: 172 << 30, DownloadedUpper: 173 << 30}
	s := &qingwaProgressFakeSite{cfg: &config.SiteConfigStruct{Type: "qingwa", Url: "https://www.qingwapt.com/", BrushQingwaProgress: true, BrushTorrentMaxSizeLimitValue: 1 << 30, BrushMaxDiskSizeValue: 1 << 40},
		snapshot: site.QingwaProgressSnapshot{QingwaRetentionSnapshot: account, PointsPerHour: 42.141, BonusFactor: 0.995, EffectiveSeedBytes: 1412 << 30}, body: body}
	s.row = &site.QingwaProgressCandidate{AccountFingerprint: account.AccountFingerprint, ObservedAt: now, ListingPath: "torrents.php?page=0", Torrent: &site.Torrent{Id: "qingwa.42", Name: "qingwa-progress-test", DownloadUrl: "https://www.qingwapt.com/download.php?id=42&passkey=must-not-persist", Size: 256 << 20, Seeders: 3, Snatched: 20, Leechers: 1, Time: now - 30*86400, DownloadMultiplier: 1, UploadMultiplier: 1}}
	c := &qingwaProgressFakeClient{ratioFakeClient: ratioFakeClient{additionSpaceClient: additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 1 << 40}}, cfg: config.ClientConfigStruct{BrushMaxTorrents: 9999, BrushMaxDownloadingTorrents: 999, BrushMinDiskSpaceValue: 50 << 30}}}
	return c, s
}

func TestQingwaCombinedAdmissionUsesPausedMetadataAndPersistentWorstCaseReservation(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	r, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard)
	if err != nil || c.adds != 1 || c.resumes != 1 || r.Plan.Mode != "counted-download" {
		t.Fatalf("adds=%d resume=%d report=%+v err=%v", c.adds, c.resumes, r, err)
	}
	if c.torrents[0].Category != client.QingwaProgressCategory {
		t.Fatal("goal task exposed to legacy brush cleanup")
	}
	path := filepath.Join(config.ConfigDir, "qingwa-retention", "progress-"+s.snapshot.AccountFingerprint+".json")
	ledger, err := loadQingwaProgress(path, s.snapshot.AccountFingerprint, "local")
	if err != nil || len(ledger.Records) != 1 {
		t.Fatal(ledger, err)
	}
	for _, record := range ledger.Records {
		if record.Stage != "accepted" || record.AwaitingStart || record.Size != 256<<20 || record.Candidate.Torrent.DownloadUrl != "" {
			t.Fatal(record)
		}
	}
	data, _ := os.ReadFile(path)
	if strings.Contains(string(data), "must-not-persist") {
		t.Fatal("download credentials persisted")
	}
	c.torrents[0].SizeCompleted = c.torrents[0].Size
	c.torrents[0].State = "seeding"
	posted := s.snapshot.DownloadedUpper + 256<<20
	s.snapshot.DownloadedLower = posted
	s.snapshot.DownloadedUpper = posted
	next, err := readQingwaProgress(context.Background(), c, s, s, ledger)
	if err != nil || next.Reserved != 256<<20 {
		t.Fatal("completion or global counter growth erased a reservation", next, err)
	}
}

func TestQingwaCombinedFinalAdmissionRejectsLateChanges(t *testing.T) {
	for _, name := range []string{"NoAdd", "disk pressure", "new HR", "metadata above limit", "submission uncertain", "missing seed limits", "resume unconfirmed", "account switch"} {
		t.Run(name, func(t *testing.T) {
			c, s := qingwaProgressFixture(t)
			switch name {
			case "NoAdd":
				s.onRefresh = func(_ int, _ *site.QingwaProgressCandidate) {
					if s.downloads > 0 {
						c.status.NoAdd = true
					}
				}
			case "disk pressure":
				s.onRefresh = func(_ int, _ *site.QingwaProgressCandidate) {
					if s.downloads > 0 {
						c.status.FreeSpaceOnDisk = 50 << 30
					}
				}
			case "new HR":
				s.onRefresh = func(_ int, row *site.QingwaProgressCandidate) {
					if s.downloads > 0 {
						row.Torrent.HasHnR = true
					}
				}
			case "metadata above limit":
				s.cfg.BrushTorrentMaxSizeLimitValue = 200 << 20
				s.row.Torrent.Size = 128 << 20
			case "submission uncertain":
				c.addErr = errors.New("timeout")
			case "missing seed limits":
				c.missingLimits = true
			case "resume unconfirmed":
				c.ignoreResume = true
			case "account switch":
				s.onRead = func(_ int, a *site.QingwaProgressSnapshot) {
					if s.downloads > 0 {
						a.AccountFingerprint = strings.Repeat("b", 64)
					}
				}
			}
			_, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard)
			if name == "NoAdd" || name == "disk pressure" || name == "new HR" || name == "metadata above limit" || name == "account switch" {
				if c.adds != 0 {
					t.Fatalf("late %s allowed submission", name)
				}
			} else if err == nil {
				t.Fatal("uncertain mutation was accepted")
			}
			if name == "submission uncertain" {
				paths, _ := filepath.Glob(filepath.Join(config.ConfigDir, "qingwa-retention", "progress-*.json"))
				ledger, e := loadQingwaProgress(paths[0], s.snapshot.AccountFingerprint, "local")
				if e != nil || len(ledger.Records) != 1 {
					t.Fatal("lost prepared reservation", ledger, e)
				}
			}
		})
	}
}

func TestQingwaCombinedReadOnlyAndNoAddDoNotMutate(t *testing.T) {
	for _, name := range []string{"status", "preview", "NoAdd"} {
		t.Run(name, func(t *testing.T) {
			c, s := qingwaProgressFixture(t)
			if name == "NoAdd" {
				c.status.NoAdd = true
			}
			r, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{StatusOnly: name == "status", DryRun: name != "NoAdd", Pages: 1}, io.Discard)
			if err != nil || c.adds+c.resumes+c.removed != 0 {
				t.Fatal(r, err)
			}
			if name == "preview" && len(r.Candidates) == 0 {
				t.Fatal("read-only preview missed eligible counted candidate")
			}
			if name == "status" || name == "NoAdd" {
				if s.lists != 0 {
					t.Fatal("status/NoAdd scanned candidates")
				}
			}
			if name != "NoAdd" {
				entries, _ := os.ReadDir(config.ConfigDir)
				if len(entries) != 0 {
					t.Fatal("read-only operation wrote a journal")
				}
			}
		})
	}
}

func TestQingwaCombinedCountsOtherCategoriesAndPreservesOfficialQuota(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	ordinary := finalAdmissionTorrent("ordinary", "qingwa", 400<<30, true)
	official := finalAdmissionTorrent("official", "qingwa", 1<<40, true)
	official.Category = config.OFFICIAL_SEEDING_CAT_PREFIX + "qingwa"
	manual := finalAdmissionTorrent("manual", "", 200<<30, false)
	manual.Category = "user"
	manual.TrackerDomain = "tracker.qingwapt.com"
	manual.Tags = nil
	c.torrents = []*client.Torrent{ordinary, official, manual}
	ledger := &qingwaProgressLedger{Version: 1, Account: s.snapshot.AccountFingerprint, Client: "local", Records: map[string]*qingwaProgressRecord{}}
	r, err := readQingwaProgress(context.Background(), c, s, s, ledger)
	if err != nil || r.PoolBytes != 400<<30 || r.Pending != 200<<30 || r.Downloading != 1 || r.Available > c.status.FreeSpaceOnDisk-(250<<30) {
		t.Fatal(r, err)
	}
}

func TestQingwaCombinedDoesNotResumeUserPausedAcceptedJob(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	if _, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard); err != nil {
		t.Fatal(err)
	}
	c.torrents[0].State = "paused"
	before := c.resumes
	if _, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if c.resumes != before {
		t.Fatal("manual pause was mistaken for controller provenance")
	}
}

func TestQingwaCombinedGlobalClientLimitIsFinalGate(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	c.cfg.BrushMaxDownloadingTorrents = 1
	c.torrents = []*client.Torrent{finalAdmissionTorrent("other", "other", 1<<30, false)}
	if _, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if c.adds != 0 {
		t.Fatal("global client concurrency ignored")
	}
}

func TestQingwaRotationRetainsDebtAndRequiresRealSpace(t *testing.T) {
	for _, name := range []string{"allowed", "shared files", "protected", "recent", "uploading", "NoDel", "new HR", "marker removed"} {
		t.Run(name, func(t *testing.T) {
			c, s := qingwaProgressFixture(t)
			if _, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard); err != nil {
				t.Fatal(err)
			}
			job := c.torrents[0]
			job.SizeCompleted = job.Size
			job.State = "seeding"
			path := filepath.Join(config.ConfigDir, "qingwa-retention", "progress-"+s.snapshot.AccountFingerprint+".json")
			ledger, err := loadQingwaProgress(path, s.snapshot.AccountFingerprint, "local")
			if err != nil {
				t.Fatal(err)
			}
			ledger.Records[job.InfoHash].CompletedAt = util.Now() - 25*3600
			c.status.FreeSpaceOnDisk = (50 << 30) + (100 << 20)
			switch name {
			case "shared files":
				c.keepFiles = true
			case "protected":
				job.Tags = append(job.Tags, config.TORRENT_NODEL_TAG)
			case "recent":
				ledger.Records[job.InfoHash].CompletedAt = util.Now() - 3600
			case "uploading":
				job.UploadSpeed = 1
			case "NoDel":
				c.status.NoDel = true
			case "new HR":
				s.onRefresh = func(_ int, row *site.QingwaProgressCandidate) { row.Torrent.HasHnR = true }
			case "marker removed":
				job.Tags = util.Filter(job.Tags, func(tag string) bool { return tag != client.QingwaProgressTag })
			}
			r, err := readQingwaProgress(context.Background(), c, s, s, ledger)
			if err != nil {
				t.Fatal(err)
			}
			rotated, err := rotateQingwaProgress(context.Background(), c, s, s, path, ledger, r, 300<<20)
			if err != nil || rotated != (name == "allowed") {
				t.Fatal(rotated, err)
			}
			wantRemoved := 0
			if name == "allowed" || name == "shared files" {
				wantRemoved = 1
			}
			if c.removed != wantRemoved {
				t.Fatalf("removed=%d for %s", c.removed, name)
			}
			if ledger.Records[job.InfoHash].Size != 256<<20 {
				t.Fatal("rotation released persistent download debt")
			}
		})
	}
}

func TestQingwaBudgetPressurePausesOnlyOwnedIncompleteJobs(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	if _, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(config.ConfigDir, "qingwa-retention", "progress-"+s.snapshot.AccountFingerprint+".json")
	ledger, err := loadQingwaProgress(path, s.snapshot.AccountFingerprint, "local")
	if err != nil {
		t.Fatal(err)
	}
	completed := finalAdmissionTorrent("complete", "qingwa", 1<<30, true)
	manual := finalAdmissionTorrent("manual", "qingwa", 1<<30, false)
	manual.Category = "user"
	c.torrents = append(c.torrents, completed, manual)
	r, err := readQingwaProgress(context.Background(), c, s, s, ledger)
	if err != nil {
		t.Fatal(err)
	}
	if err = holdQingwaProgressPending(context.Background(), c, s, r); err != nil {
		t.Fatal(err)
	}
	if c.torrents[0].State != "paused" || !c.torrents[0].HasTag(client.QingwaRatioHoldTag) || completed.State != "seeding" || manual.State != "downloading" {
		t.Fatal("budget pause changed non-owned or completed contents")
	}
}

func TestQingwaRateObservationRequiresAnHourAndCannotFundAdmissions(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	ledger := &qingwaProgressLedger{Version: 1, Account: s.snapshot.AccountFingerprint, Client: "local", Records: map[string]*qingwaProgressRecord{}}
	r, err := readQingwaProgress(context.Background(), c, s, s, ledger)
	if err != nil {
		t.Fatal(err)
	}
	recordQingwaRates(r)
	start := ledger.RateSample.At
	r.Account.UploadedLower += 100 << 30
	r.Account.UploadedUpper += 100 << 30
	r.Account.DownloadedLower += 1 << 30
	r.Account.DownloadedUpper += 1 << 30
	r.Account.SeedingPoints += 50
	r.ObservedAt = start + 300
	recordQingwaRates(r)
	if ledger.Rates != nil {
		t.Fatal("five-minute stale counters became a rate estimate")
	}
	r.ObservedAt = start + 3600
	recordQingwaRates(r)
	if ledger.Rates == nil || ledger.Rates.WindowHours != 1 || ledger.Rates.PointsPerHour != 50 {
		t.Fatal(ledger.Rates)
	}
	baseline, err := readQingwaProgress(context.Background(), c, s, s, ledger)
	if err != nil {
		t.Fatal(err)
	}
	ledger.Rates.UploadedPerHour = 1e18
	next, err := readQingwaProgress(context.Background(), c, s, s, ledger)
	if err != nil || next.Plan.DownloadBudget != baseline.Plan.DownloadBudget {
		t.Fatal("future upload funded admission", next, err)
	}
}

func TestQingwaUpperRatioRepairKeepsCompleteUploadsPaused(t *testing.T) {
	c, s := qingwaProgressFixture(t)
	if _, err := RunQingwaProgress(context.Background(), c, s, QingwaProgressOptions{Pages: 1}, io.Discard); err != nil {
		t.Fatal(err)
	}
	job := c.torrents[0]
	job.SizeCompleted = job.Size
	job.State = "seeding"
	path := filepath.Join(config.ConfigDir, "qingwa-retention", "progress-"+s.snapshot.AccountFingerprint+".json")
	ledger, err := loadQingwaProgress(path, s.snapshot.AccountFingerprint, "local")
	if err != nil {
		t.Fatal(err)
	}
	ledger.Retention = site.QingwaRetentionState{Version: 1, Account: s.snapshot.AccountFingerprint, Retained: true, Holding: true}
	s.snapshot.Rank = 6
	s.snapshot.SeedingPoints = 650000
	s.snapshot.DownloadedLower = 4 << 40
	s.snapshot.DownloadedUpper = 4 << 40
	s.snapshot.UploadedLower = 25 << 40
	s.snapshot.UploadedUpper = 25 << 40
	job.State = "paused"
	job.Tags = append(job.Tags, client.QingwaRatioHoldTag)
	before := c.resumes
	if err = resumeQingwaProgressHeld(context.Background(), c, s, s, path, ledger); err != nil {
		t.Fatal(err)
	}
	if c.resumes != before || job.State != "paused" {
		t.Fatal("upper-ratio repair resumed completed uploads")
	}
}

func TestQingwaIsolatedCategoryStillHonorsUserProtection(t *testing.T) {
	s, c := qingwaControllerFixture(t)
	goal := finalAdmissionTorrent("goal", "frog", 1<<30, true)
	goal.Category = client.QingwaProgressCategory
	goal.Tags = append(goal.Tags, client.QingwaProgressTag)
	unowned := *goal
	unowned.InfoHash = "unowned"
	unowned.Tags = []string{"site:frog"}
	protected := *goal
	protected.InfoHash = "protected-goal"
	protected.Tags = append(append([]string{}, goal.Tags...), "nodel")
	c.torrents = append(c.torrents, goal, &unowned, &protected)
	_, err := prepareQingwaBrush(context.Background(), c, s, false)
	if err != nil || goal.State != "paused" || unowned.State == "paused" || protected.State == "paused" {
		t.Fatalf("goal=%s unowned=%s protected=%s err=%v", goal.State, unowned.State, protected.State, err)
	}
}

type qingwaDelayedReadbackClient struct {
	*qingwaProgressFakeClient
	reads int
}

func (c *qingwaDelayedReadbackClient) GetTorrentFresh(hash string) (*client.Torrent, error) {
	t, err := c.qingwaProgressFakeClient.GetTorrentFresh(hash)
	if t == nil || err != nil {
		return t, err
	}
	c.reads++
	copy := *t
	if c.reads <= 5 {
		copy.State = "checking"
	}
	return &copy, nil
}
func TestQingwaAdmissionWaitsForAsynchronousInitialChecking(t *testing.T) {
	c, _ := qingwaProgressFixture(t)
	c.torrents = []*client.Torrent{{InfoHash: "delayed", Category: client.QingwaProgressCategory, Tags: []string{"site:qingwa", client.QingwaProgressTag}, State: "paused", Size: 1, SizeTotal: 1, SeedingLimits: &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1, EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1}}}
	delayed := &qingwaDelayedReadbackClient{qingwaProgressFakeClient: c}
	if err := confirmQingwaProgressTask(context.Background(), delayed, "qingwa", "delayed", 1, true); err != nil || delayed.reads != 6 {
		t.Fatalf("reads=%d err=%v", delayed.reads, err)
	}
}
