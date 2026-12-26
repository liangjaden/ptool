package assessment

import (
	"context"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type reclaimDeleteCall struct {
	hashes []string
	files  bool
}

// The mock keeps real free bytes independent of torrent sizes. In particular,
// deleting a task with shared contents need not release any filesystem space.
type reclaimTestClient struct {
	metadataCycleClient
	cfg           config.ClientConfigStruct
	status        client.Status
	torrents      []*client.Torrent
	statusReads   int
	onStatus      func(*reclaimTestClient, int)
	onDelete      func(*reclaimTestClient, string)
	deletes       []reclaimDeleteCall
	release       map[string]int64
	keepVisible   bool
	modifications []string
}

func cloneReclaimTorrent(t *client.Torrent) *client.Torrent {
	copy := *t
	copy.Tags = append([]string(nil), t.Tags...)
	copy.Meta = make(map[string]int64, len(t.Meta))
	for k, v := range t.Meta {
		copy.Meta[k] = v
	}
	return &copy
}

func (c *reclaimTestClient) GetName() string                             { return "reclaim-test" }
func (c *reclaimTestClient) GetClientConfig() *config.ClientConfigStruct { return &c.cfg }
func (c *reclaimTestClient) GetStatus() (*client.Status, error) {
	c.statusReads++
	if c.onStatus != nil {
		c.onStatus(c, c.statusReads)
	}
	s := c.status
	s.UnfinishedSize = 0
	for _, torrent := range c.torrents {
		s.UnfinishedSize += max(int64(0), max(torrent.Size, torrent.SizeTotal)-torrent.SizeCompleted)
	}
	return &s, nil
}
func (c *reclaimTestClient) GetTorrents(_ string, category string, _ bool) ([]*client.Torrent, error) {
	var out []*client.Torrent
	for _, torrent := range c.torrents {
		if category == "" || category == torrent.Category {
			out = append(out, cloneReclaimTorrent(torrent))
		}
	}
	return out, nil
}
func (c *reclaimTestClient) GetTorrent(hash string) (*client.Torrent, error) {
	for _, torrent := range c.torrents {
		if torrent.InfoHash == hash {
			return cloneReclaimTorrent(torrent), nil
		}
	}
	return c.metadataCycleClient.GetTorrent(hash)
}
func (c *reclaimTestClient) GetTorrentsByContentPath(path string) ([]*client.Torrent, error) {
	var out []*client.Torrent
	for _, torrent := range c.torrents {
		if torrent.ContentPath == path {
			out = append(out, cloneReclaimTorrent(torrent))
		}
	}
	return out, nil
}
func (c *reclaimTestClient) DeleteTorrents(hashes []string, files bool) error {
	c.deletes = append(c.deletes, reclaimDeleteCall{append([]string(nil), hashes...), files})
	for _, hash := range hashes {
		if !c.keepVisible {
			var kept []*client.Torrent
			for _, torrent := range c.torrents {
				if torrent.InfoHash != hash {
					kept = append(kept, torrent)
				}
			}
			c.torrents = kept
		}
		if files {
			c.status.FreeSpaceOnDisk += c.release[hash]
		}
		if c.onDelete != nil {
			c.onDelete(c, hash)
		}
	}
	return nil
}
func (c *reclaimTestClient) ModifyTorrent(hash string, option *client.TorrentOption, _ map[string]int64) error {
	c.modifications = append(c.modifications, hash)
	for _, torrent := range c.torrents {
		if torrent.InfoHash != hash {
			continue
		}
		for _, tag := range option.Tags {
			if !torrent.HasTag(tag) {
				torrent.Tags = append(torrent.Tags, tag)
			}
		}
		torrent.UploadedSpeedLimit = option.UploadSpeedLimit
		if option.DisableSeedingLimits {
			torrent.SeedingLimits = &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1,
				EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1}
		}
	}
	return nil
}

type reclaimTestSite struct {
	metadataCycleSite
	cfg            config.SiteConfigStruct
	candidates     []*site.Torrent
	candidateCalls int
	contents       []byte
}

func (s *reclaimTestSite) GetName() string                         { return "nicept" }
func (s *reclaimTestSite) GetSiteConfig() *config.SiteConfigStruct { return &s.cfg }
func (s *reclaimTestSite) GetAssessmentCandidates(int) ([]*site.Torrent, error) {
	s.candidateCalls++
	return s.candidates, nil
}
func (s *reclaimTestSite) DownloadTorrent(string) ([]byte, string, string, error) {
	s.downloadCalls++
	return s.contents, "", "", nil
}

func newReclaimFixture(t *testing.T, free int64) (*reclaimTestClient, *reclaimTestSite) {
	t.Helper()
	statsEnabled := config.Get().BrushEnableStats
	config.Get().BrushEnableStats = false
	t.Cleanup(func() { config.Get().BrushEnableStats = statsEnabled })
	return &reclaimTestClient{
			cfg: config.ClientConfigStruct{Type: "qbittorrent", BrushMinDiskSpaceValue: 50 * GiB,
				BrushSlowUploadSpeedTierValue: 100 * 1024, BrushMaxDownloadingTorrents: 20,
				BrushMaxTorrents: 100, BrushMinRatio: .2, BrushDefaultUploadSpeedLimitValue: GiB},
			status: client.Status{FreeSpaceOnDisk: free}, release: map[string]int64{},
		}, &reclaimTestSite{cfg: config.SiteConfigStruct{Name: "nicept", AssessmentOnly: true,
			BrushTorrentMaxSizeLimitValue: 1000 * GiB, BrushAcceptAnyFree: true}}
}

func reclaimSlowTorrent(hash string, size int64) *client.Torrent {
	now := time.Now().Unix()
	return &client.Torrent{InfoHash: hash, Name: "synthetic ordinary task", ContentPath: "/synthetic/" + hash,
		Category: config.BRUSH_CAT, State: "seeding", Atime: now - 7200, Ctime: now - 3600,
		Size: size, SizeTotal: size, SizeCompleted: size, Uploaded: GiB,
		Tags: []string{client.GenerateTorrentTagFromSite("ordinary-test")},
		Meta: map[string]int64{"sct": now - 1800, "sctu": GiB}}
}

func reclaimFixtureSnapshot(t *testing.T, ci *reclaimTestClient) Snapshot {
	t.Helper()
	s := planTestSnapshot()
	status, err := ci.GetStatus()
	if err != nil {
		t.Fatal(err)
	}
	torrents, err := ci.GetTorrents("", "", true)
	if err != nil {
		t.Fatal(err)
	}
	s.Client, s.Torrents, s.Now = status, torrents, time.Now().Unix()
	return s
}

func TestAssessmentReclaimDeletesOneAtATimeAndStopsAtActualSpace(t *testing.T) {
	ci, si := newReclaimFixture(t, 45*GiB)
	first, second := reclaimSlowTorrent("first", 10*GiB), reclaimSlowTorrent("second", 10*GiB)
	ci.torrents = []*client.Torrent{first, second}
	ci.release[first.InfoHash], ci.release[second.InfoHash] = 10*GiB, 10*GiB
	s := reclaimFixtureSnapshot(t, ci)
	if err := reclaimBrushSpace(context.Background(), ci, si, s, 0, io.Discard); err != nil {
		t.Fatal(err)
	}
	if len(ci.deletes) != 1 || len(ci.deletes[0].hashes) != 1 {
		t.Fatalf("one task restores the real reserve; extra planned deletions must not execute: %+v", ci.deletes)
	}
	if got := ci.status.FreeSpaceOnDisk; got != 55*GiB {
		t.Fatalf("unexpected actual free bytes: %d", got)
	}
}

func TestAssessmentReclaimUsesFreshAllClientCommitments(t *testing.T) {
	ci, si := newReclaimFixture(t, 60*GiB)
	first := reclaimSlowTorrent("ordinary unfinished", 30*GiB)
	first.State, first.Ctime, first.SizeCompleted = "downloading", 0, 10*GiB
	first.Meta["stt"] = time.Now().Unix() - 7200
	second := reclaimSlowTorrent("ordinary complete", 10*GiB)
	assessment := &client.Torrent{InfoHash: "assessment", Category: client.AssessmentCategoryPrefix + "nicept",
		State: "downloading", Size: 10 * GiB, SizeTotal: 10 * GiB, SizeCompleted: 5 * GiB,
		Meta: map[string]int64{}, Tags: []string{client.AssessmentTag, "_hr", "nodel"}}
	ci.torrents = []*client.Torrent{first, second, assessment}
	// Even if cross-seeding or sparse allocation releases no actual disk bytes,
	// removing the first task's 20GiB obligation legitimately restores reserve.
	if err := reclaimBrushSpace(context.Background(), ci, si, reclaimFixtureSnapshot(t, ci), 0, io.Discard); err != nil {
		t.Fatal(err)
	}
	if len(ci.deletes) != 1 || !reflect.DeepEqual(ci.deletes[0].hashes, []string{first.InfoHash}) {
		t.Fatalf("freshly released commitment should stop reclamation before deleting the second task: %+v", ci.deletes)
	}
	if ci.status.FreeSpaceOnDisk != 60*GiB {
		t.Fatal("fixture must not grant estimated physical bytes")
	}
}

func TestAssessmentReclaimRechecksPolicyBeforeEachDeletion(t *testing.T) {
	for _, change := range []string{"upload recovered", "new protection", "NoDel"} {
		t.Run(change, func(t *testing.T) {
			ci, si := newReclaimFixture(t, 40*GiB)
			ci.torrents = []*client.Torrent{reclaimSlowTorrent("first", GiB), reclaimSlowTorrent("second", GiB)}
			ci.release["first"], ci.release["second"] = GiB, GiB
			s := reclaimFixtureSnapshot(t, ci)
			ci.onDelete = func(c *reclaimTestClient, _ string) {
				for _, torrent := range c.torrents {
					switch change {
					case "upload recovered":
						torrent.UploadSpeed = 1024 * 1024
					case "new protection":
						torrent.Tags = append(torrent.Tags, "nodel")
					case "NoDel":
						c.status.NoDel = true
					}
				}
			}
			if err := reclaimBrushSpace(context.Background(), ci, si, s, 0, io.Discard); err != nil {
				t.Fatal(err)
			}
			if len(ci.deletes) != 1 || len(ci.deletes[0].hashes) != 1 {
				t.Fatalf("must rebuild the policy after the first deletion and respect %s: %+v", change, ci.deletes)
			}
		})
	}
}

func TestAssessmentReclaimRejectsStaleCandidatesAndUnsafeStatus(t *testing.T) {
	for _, change := range []string{"upload recovered", "new protection", "promotion hold", "assessment pool", "NoDel", "unknown space", "reserve restored"} {
		t.Run(change, func(t *testing.T) {
			ci, si := newReclaimFixture(t, 45*GiB)
			ci.torrents = []*client.Torrent{reclaimSlowTorrent("stale", 10*GiB)}
			s := reclaimFixtureSnapshot(t, ci)
			ci.onStatus = func(c *reclaimTestClient, _ int) {
				torrent := c.torrents[0]
				switch change {
				case "upload recovered":
					torrent.UploadSpeed = 1024 * 1024
				case "new protection":
					torrent.Tags = append(torrent.Tags, "nodel")
				case "promotion hold":
					torrent.SizeCompleted, torrent.Ctime = GiB, 0
					torrent.Meta["dcet"] = time.Now().Unix() + 60
				case "assessment pool":
					torrent.Tags = []string{client.GenerateTorrentTagFromSite("nicept")}
				case "NoDel":
					c.status.NoDel = true
				case "unknown space":
					c.status.FreeSpaceOnDisk = -1
				case "reserve restored":
					c.status.FreeSpaceOnDisk = 100 * GiB
				}
			}
			if err := reclaimBrushSpace(context.Background(), ci, si, s, 0, io.Discard); err != nil {
				t.Fatal(err)
			}
			if len(ci.deletes) != 0 {
				t.Fatalf("fresh %s must invalidate the stale reclaim plan: %+v", change, ci.deletes)
			}
		})
	}
}

func TestAssessmentReclaimStopsWithoutObservedImprovement(t *testing.T) {
	for _, mode := range []string{"shared files retained", "deleted task still visible", "filesystem did not release"} {
		t.Run(mode, func(t *testing.T) {
			ci, si := newReclaimFixture(t, 40*GiB)
			first, second := reclaimSlowTorrent("first", 10*GiB), reclaimSlowTorrent("second", 10*GiB)
			ci.torrents = []*client.Torrent{first, second}
			switch mode {
			case "shared files retained":
				xseed := reclaimSlowTorrent("manual xseed", first.Size)
				xseed.ContentPath, xseed.Category = first.ContentPath, "manual"
				ci.torrents = append(ci.torrents, xseed)
			case "deleted task still visible":
				ci.keepVisible = true
			}
			if err := reclaimBrushSpace(context.Background(), ci, si, reclaimFixtureSnapshot(t, ci), 0, io.Discard); err != nil {
				t.Fatal(err)
			}
			if len(ci.deletes) != 1 || len(ci.deletes[0].hashes) != 1 {
				t.Fatalf("unconfirmed proceeds must stop further deletion: %+v", ci.deletes)
			}
			if mode == "shared files retained" && ci.deletes[0].files {
				t.Fatal("cross-seeded contents must remain on disk")
			}
		})
	}
}

func TestAssessmentReclaimCancellationDoesNotDelete(t *testing.T) {
	for _, at := range []string{"before call", "during fresh status"} {
		t.Run(at, func(t *testing.T) {
			ci, si := newReclaimFixture(t, 40*GiB)
			ci.torrents = []*client.Torrent{reclaimSlowTorrent("ordinary", 10*GiB)}
			s := reclaimFixtureSnapshot(t, ci)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if at == "before call" {
				cancel()
			} else {
				ci.onStatus = func(*reclaimTestClient, int) { cancel() }
			}
			_ = reclaimBrushSpace(ctx, ci, si, s, 0, io.Discard)
			if len(ci.deletes) != 0 {
				t.Fatalf("cancelled operation deleted tasks: %+v", ci.deletes)
			}
		})
	}
}

func TestAssessmentExistingDownloadReclaimsBeforeAdmissionHold(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	for _, mode := range []string{"no candidates", "full slots", "space dropped while protecting", "dry run", "status only"} {
		t.Run(mode, func(t *testing.T) {
			dryRun, statusOnly, maxPages = mode == "dry run", mode == "status only", 1
			ci, si := newReclaimFixture(t, 55*GiB)
			now := time.Now().Unix()
			existing := &client.Torrent{InfoHash: "assessment", Category: client.AssessmentCategoryPrefix + "nicept",
				State: "downloading", Size: 20 * GiB, SizeTotal: 20 * GiB, SizeCompleted: 10 * GiB,
				Atime: now - 3600, Meta: map[string]int64{}, Tags: []string{client.AssessmentTag, "_hr", "nodel"}}
			ordinary := reclaimSlowTorrent("ordinary", 10*GiB)
			ci.torrents = []*client.Torrent{existing, ordinary}
			ci.release[ordinary.InfoHash] = 10 * GiB
			if mode == "space dropped while protecting" {
				ci.status.FreeSpaceOnDisk = 100 * GiB
				ci.onStatus = func(c *reclaimTestClient, read int) {
					if read == 2 {
						c.status.FreeSpaceOnDisk = 55 * GiB
					}
				}
			}
			o := niceptTestOptions()
			if mode == "full slots" {
				o.MaxDownloading = 1
				si.candidates = []*site.Torrent{planTestCandidate("new", GiB, false)}
			}
			if err := executeAssessmentCycle(context.Background(), io.Discard, ci, si, o); err != nil {
				t.Fatal(err)
			}
			wantDeletes := 1
			if dryRun || statusOnly {
				wantDeletes = 0
			}
			if len(ci.deletes) != wantDeletes || ci.addCalls != 0 {
				t.Fatalf("existing obligation maintenance should run before %s Hold: deletes=%+v adds=%d", mode, ci.deletes, ci.addCalls)
			}
			if wantDeletes == 1 && !reflect.DeepEqual(ci.deletes[0].hashes, []string{ordinary.InfoHash}) {
				t.Fatalf("maintenance touched the protected assessment task: %+v", ci.deletes)
			}
			if (dryRun || statusOnly) && len(ci.modifications) != 0 {
				t.Fatalf("read-only cycle modified existing task protection: %v", ci.modifications)
			}
		})
	}
}

func TestAssessmentSharedFilesCannotFundAdmissionOrRepeatedReclamation(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	dryRun, statusOnly, maxPages = false, false, 1
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	for _, existingDownload := range []bool{false, true} {
		t.Run(map[bool]string{false: "new admission", true: "existing obligation then admission"}[existingDownload], func(t *testing.T) {
			ci, si := newReclaimFixture(t, 45*GiB)
			first, second := reclaimSlowTorrent("first", 10*GiB), reclaimSlowTorrent("second", 10*GiB)
			xseed := reclaimSlowTorrent("manual xseed", first.Size)
			xseed.ContentPath, xseed.Category = first.ContentPath, "manual"
			ci.torrents = []*client.Torrent{first, second, xseed}
			if existingDownload {
				ci.status.FreeSpaceOnDisk = 55 * GiB
				ci.torrents = append(ci.torrents, &client.Torrent{InfoHash: "assessment",
					Category: client.AssessmentCategoryPrefix + "nicept", State: "downloading",
					Size: 20 * GiB, SizeTotal: 20 * GiB, SizeCompleted: 10 * GiB,
					Meta: map[string]int64{}, Tags: []string{client.AssessmentTag, "_hr", "nodel"}})
			}
			si.candidates = []*site.Torrent{planTestCandidate("123", GiB, false)}
			si.contents = metadataCycleTorrent(t)
			if err := executeAssessmentCycle(context.Background(), io.Discard, ci, si, niceptTestOptions()); err != nil {
				t.Fatal(err)
			}
			if ci.addCalls != 0 {
				t.Fatalf("estimated shared-file proceeds funded an addition: %d", ci.addCalls)
			}
			if len(ci.deletes) != 1 || !reflect.DeepEqual(ci.deletes[0].hashes, []string{first.InfoHash}) || ci.deletes[0].files {
				t.Fatalf("a no-release deletion must end reclamation for this cycle: %+v", ci.deletes)
			}
		})
	}
}

func TestAssessmentReclaimRealReleaseAllowsOneProtectedAddition(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	dryRun, statusOnly, maxPages = false, false, 1
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	ci, si := newReclaimFixture(t, 50*GiB)
	ordinary := reclaimSlowTorrent("ordinary", 10*GiB)
	ci.torrents = []*client.Torrent{ordinary}
	ci.release[ordinary.InfoHash] = 10 * GiB
	si.candidates = []*site.Torrent{planTestCandidate("123", GiB, false)}
	si.contents = metadataCycleTorrent(t)
	o := niceptTestOptions()
	o.MaxDownloading = 1
	if err := executeAssessmentCycle(context.Background(), io.Discard, ci, si, o); err != nil {
		t.Fatal(err)
	}
	if len(ci.deletes) != 1 || !reflect.DeepEqual(ci.deletes[0].hashes, []string{ordinary.InfoHash}) || !ci.deletes[0].files {
		t.Fatalf("expected one ordinary task's physical release before adding: %+v", ci.deletes)
	}
	if ci.status.FreeSpaceOnDisk != 60*GiB || ci.addCalls != 1 || ci.created == nil {
		t.Fatalf("one verified real release should fund one addition: free=%d adds=%d", ci.status.FreeSpaceOnDisk, ci.addCalls)
	}
	for _, tag := range []string{client.AssessmentTag, "_hr", "nodel", client.GenerateTorrentTagFromSite("nicept")} {
		if !ci.created.HasTag(tag) {
			t.Fatalf("accepted task lost retained protection %q: %+v", tag, ci.created)
		}
	}
}

func TestAssessmentNoDownloadAndNoCandidateDoesNotReclaim(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	dryRun, statusOnly, maxPages = false, false, 1
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	ci, si := newReclaimFixture(t, 40*GiB)
	ci.torrents = []*client.Torrent{reclaimSlowTorrent("ordinary", 10*GiB)}
	if err := executeAssessmentCycle(context.Background(), io.Discard, ci, si, niceptTestOptions()); err != nil {
		t.Fatal(err)
	}
	if len(ci.deletes) != 0 || ci.addCalls != 0 {
		t.Fatalf("no existing obligation or eligible candidate authorizes deletion: deletes=%+v adds=%d", ci.deletes, ci.addCalls)
	}
}
