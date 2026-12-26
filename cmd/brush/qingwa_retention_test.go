package brush

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

type qingwaTestSite struct {
	brushGateSite
	snapshot     *site.QingwaRetentionSnapshot
	err          error
	listingCalls int
}

func (*qingwaTestSite) GetName() string { return "frog" }
func (s *qingwaTestSite) GetQingwaRetentionSnapshot() (*site.QingwaRetentionSnapshot, error) {
	return s.snapshot, s.err
}
func (s *qingwaTestSite) GetLatestTorrents(bool) ([]*site.Torrent, error) {
	s.listingCalls++
	return nil, nil
}

type qingwaTestClient struct {
	additionSpaceClient
	paused, resumed []string
	ackPause        bool
	onTag           func(*client.Torrent)
}

func (*qingwaTestClient) GetName() string { return "local" }
func (c *qingwaTestClient) GetTorrent(hash string) (*client.Torrent, error) {
	for _, t := range c.torrents {
		if t.InfoHash == hash {
			return t, nil
		}
	}
	return nil, nil
}
func (c *qingwaTestClient) AddTagsToTorrents(hashes, tags []string) error {
	for _, hash := range hashes {
		t, _ := c.GetTorrent(hash)
		t.Tags = append(t.Tags, tags...)
		if c.onTag != nil {
			c.onTag(t)
		}
	}
	return nil
}
func (c *qingwaTestClient) RemoveTagsFromTorrents(hashes, tags []string) error {
	for _, hash := range hashes {
		t, _ := c.GetTorrent(hash)
		t.Tags = util.Filter(t.Tags, func(tag string) bool { return !slices.Contains(tags, tag) })
	}
	return nil
}
func (c *qingwaTestClient) PauseTorrents(hashes []string) error {
	c.paused = append(c.paused, hashes...)
	if c.ackPause {
		for _, hash := range hashes {
			t, _ := c.GetTorrent(hash)
			t.State = "paused"
		}
	}
	return nil
}
func (c *qingwaTestClient) ResumeTorrents(hashes []string) error {
	c.resumed = append(c.resumed, hashes...)
	for _, hash := range hashes {
		t, _ := c.GetTorrent(hash)
		t.State = "seeding"
	}
	return nil
}

func qingwaControllerFixture(t *testing.T) (*qingwaTestSite, *qingwaTestClient) {
	t.Helper()
	old := config.ConfigDir
	config.ConfigDir = t.TempDir()
	t.Cleanup(func() { config.ConfigDir = old })
	now := util.Now()
	s := &qingwaTestSite{brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{Type: "qingwa", Url: "https://www.qingwapt.com/"}},
		snapshot: &site.QingwaRetentionSnapshot{AccountFingerprint: strings.Repeat("a", 64), ObservedAt: now, JoinedAt: now - 400*86400,
			Rank: 6, SeedingPoints: 650000, DownloadedLower: 4 << 40, DownloadedUpper: 4 << 40, UploadedLower: 24<<40 - 1<<36, UploadedUpper: 24<<40 - 1<<36}}
	c := &qingwaTestClient{ackPause: true, additionSpaceClient: additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 100 << 40},
		torrents: []*client.Torrent{finalAdmissionTorrent("managed", "frog", 1<<30, true)}}}
	return s, c
}

func TestQingwaStopPausesOnlyOwnedUnprotectedBrushTasks(t *testing.T) {
	s, c := qingwaControllerFixture(t)
	manual := finalAdmissionTorrent("manual", "frog", 1<<30, true)
	manual.Category = "my-downloads"
	protected := finalAdmissionTorrent("protected", "frog", 1<<30, true)
	protected.Tags = append(protected.Tags, client.RetentionTag)
	hr := finalAdmissionTorrent("hr", "frog", 1<<30, true)
	hr.Tags = append(hr.Tags, config.HR_TAG)
	other := finalAdmissionTorrent("other", "other", 1<<30, true)
	paused := finalAdmissionTorrent("user-paused", "frog", 1<<30, true)
	paused.State = "paused"
	ambiguous := finalAdmissionTorrent("two-sites", "frog", 1<<30, true)
	ambiguous.Tags = append(ambiguous.Tags, "site:other")
	c.torrents = append(c.torrents, manual, protected, hr, other, paused, ambiguous)
	controller, err := prepareQingwaBrush(context.Background(), c, s, false)
	if err != nil || controller.decision.AllowBrush || !slices.Equal(c.paused, []string{"managed"}) {
		t.Fatalf("paused=%v controller=%+v err=%v", c.paused, controller, err)
	}
	if !c.torrents[0].IsBrushProtected() {
		t.Fatal("held contents can be reclaimed by another site")
	}
	path := filepath.Join(config.ConfigDir, "qingwa-retention", s.snapshot.AccountFingerprint+".json")
	state, err := readQingwaRetentionState(path)
	if err != nil || !state.Retained || !state.Holding {
		t.Fatal(state, err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("state permissions", info, err)
	}
}

func TestQingwaStopRechecksProtectionAndConfirmsActualPause(t *testing.T) {
	for _, name := range []string{"late protection", "pause unconfirmed"} {
		t.Run(name, func(t *testing.T) {
			s, c := qingwaControllerFixture(t)
			if name == "late protection" {
				c.onTag = func(task *client.Torrent) { task.Tags = append(task.Tags, config.TORRENT_NODEL_TAG) }
			} else {
				c.ackPause = false
			}
			_, err := prepareQingwaBrush(context.Background(), c, s, false)
			if name == "late protection" {
				if err != nil || len(c.paused) != 0 {
					t.Fatal(c.paused, err)
				}
			} else if err == nil {
				t.Fatal("completed but still seeding was treated as paused")
			}
		})
	}
}

func TestQingwaHoldingSurvivesRestartAndRefillsOnlyPolicyPausedTasks(t *testing.T) {
	s, c := qingwaControllerFixture(t)
	if _, err := prepareQingwaBrush(context.Background(), c, s, false); err != nil {
		t.Fatal(err)
	}
	manual := finalAdmissionTorrent("user-paused", "frog", 1<<30, true)
	manual.State = "paused"
	c.torrents = append(c.torrents, manual)
	s.snapshot.DownloadedLower = 12 << 40
	s.snapshot.DownloadedUpper = 12 << 40
	controller, err := prepareQingwaBrush(context.Background(), c, s, false)
	if err != nil || controller.decision.AllowBrush || len(c.resumed) != 0 {
		t.Fatal(controller, c.resumed, err)
	}
	// A manual job in another category/with no site tag creates downgrade risk.
	userDownload := finalAdmissionTorrent("user-download", "", 10<<40, false)
	userDownload.Category = "manual"
	userDownload.Tags = nil
	userDownload.TrackerDomain = "tracker.qingwapt.com"
	c.torrents = append(c.torrents, userDownload)
	controller, err = prepareQingwaBrush(context.Background(), c, s, false)
	if err != nil || !controller.decision.AllowBrush || !slices.Equal(c.resumed, []string{"managed"}) {
		t.Fatal(controller, c.resumed, err)
	}
	if c.torrents[0].HasTag(client.QingwaRatioHoldTag) || manual.State != "paused" {
		t.Fatal("resume provenance was lost")
	}
}

func TestQingwaDryRunAndFailureDoNotMutateClientOrJournal(t *testing.T) {
	for _, name := range []string{"dry-run", "evidence failure", "cancelled", "malformed state"} {
		t.Run(name, func(t *testing.T) {
			s, c := qingwaControllerFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch name {
			case "evidence failure":
				s.err = errors.New("secret transport data")
			case "cancelled":
				cancel()
			case "malformed state":
				dir := filepath.Join(config.ConfigDir, "qingwa-retention")
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, s.snapshot.AccountFingerprint+".json"), []byte("invalid"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			_, err := prepareQingwaBrush(ctx, c, s, name == "dry-run")
			if (err != nil) != (name != "dry-run") || len(c.paused)+len(c.resumed) != 0 || c.torrents[0].HasTag(client.QingwaRatioHoldTag) {
				t.Fatal(c.paused, c.resumed, err)
			}
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Fatal("raw provider error escaped")
			}
			if name == "dry-run" {
				entries, err := os.ReadDir(config.ConfigDir)
				if err != nil || len(entries) != 0 {
					t.Fatal("dry-run wrote persistent state")
				}
			}
		})
	}
}

func TestQingwaAccountSwitchAndStopThresholdRecheckedBeforeMutation(t *testing.T) {
	for _, name := range []string{"ceiling reached", "account changed"} {
		t.Run(name, func(t *testing.T) {
			s, c := qingwaControllerFixture(t)
			s.snapshot.UploadedLower = 20 << 40
			s.snapshot.UploadedUpper = 20 << 40
			controller, err := prepareQingwaBrush(context.Background(), c, s, false)
			if err != nil {
				t.Fatal(err)
			}
			if name == "ceiling reached" {
				s.snapshot.UploadedLower = 24 << 40
				s.snapshot.UploadedUpper = 24 << 40
			} else {
				s.snapshot.AccountFingerprint = strings.Repeat("b", 64)
			}
			if err = controller.beforeMutation(); err == nil {
				t.Fatal("stale scan bypassed latest policy")
			}
			if name == "account changed" && len(c.paused) != 0 {
				t.Fatal("account change operated old tasks")
			}
		})
	}
}

func TestQingwaFinalAdditionReservesWholeCandidateAndPendingBatch(t *testing.T) {
	s, c := qingwaControllerFixture(t)
	s.snapshot.UploadedLower = 20 << 40
	s.snapshot.UploadedUpper = 20 << 40
	controller, err := prepareQingwaBrush(context.Background(), c, s, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = controller.verifyAddition(1<<30, nil); err != nil {
		t.Fatal(err)
	}
	if err = controller.verifyAddition(1<<30, map[string]int64{"accepted": 13 << 40}); err == nil {
		t.Fatal("unseen prior admission was not reserved")
	}
}

func TestQingwaVerifiedHoldIsSuccessfulBrushCycleEvenWithForce(t *testing.T) {
	s, c := qingwaControllerFixture(t)
	err := runBrushCycle(context.Background(), c, []string{"frog"}, func(string) (site.Site, error) { return s, nil }, cycleOptions{Force: true, MaxSites: 1})
	if err != nil || s.listingCalls != 0 || !slices.Equal(c.paused, []string{"managed"}) {
		t.Fatal(s.listingCalls, c.paused, err)
	}
}

type qingwaCompletedStopClient struct{ *qingwaTestClient }

func (c *qingwaCompletedStopClient) PauseTorrents(hashes []string) error {
	if err := c.qingwaTestClient.PauseTorrents(hashes); err != nil {
		return err
	}
	for _, h := range hashes {
		task, _ := c.GetTorrent(h)
		if task.IsComplete() {
			task.State = "completed"
		}
	}
	return nil
}
func TestQingwaCompletedStopStateResumesOnlyControllerHolds(t *testing.T) {
	s, c := qingwaControllerFixture(t)
	qb := &qingwaCompletedStopClient{c}
	manual := finalAdmissionTorrent("manual-stopped", "frog", 1<<30, true)
	manual.State = "completed"
	c.torrents = append(c.torrents, manual)
	if _, err := prepareQingwaBrush(context.Background(), qb, s, false); err != nil {
		t.Fatal(err)
	}
	if c.torrents[0].State != "completed" || !c.torrents[0].HasTag(client.QingwaRatioHoldTag) || manual.HasTag(client.QingwaRatioHoldTag) {
		t.Fatal("stop provenance was not preserved")
	}
	s.snapshot.UploadedLower = 4<<40 + 1<<38
	s.snapshot.UploadedUpper = s.snapshot.UploadedLower
	if _, err := prepareQingwaBrush(context.Background(), qb, s, false); err != nil {
		t.Fatal(err)
	}
	if c.torrents[0].State != "seeding" || c.torrents[0].HasTag(client.QingwaRatioHoldTag) || manual.State != "completed" {
		t.Fatal("client completed-state hold did not restore correctly")
	}
}
