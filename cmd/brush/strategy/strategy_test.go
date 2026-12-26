package strategy

import (
	"fmt"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const testGiB int64 = 1024 * 1024 * 1024
const testNow int64 = 10000000

type decisionFixture struct {
	status     *client.Status
	torrents   []*client.Torrent
	sites      []*site.Torrent
	siteOpts   *BrushSiteOptionStruct
	clientOpts *BrushClientOptionStruct
}

func newDecisionFixture() *decisionFixture {
	return &decisionFixture{
		status: &client.Status{FreeSpaceOnDisk: 100 * testGiB},
		siteOpts: &BrushSiteOptionStruct{
			Now: testNow, SiteName: "test", AcceptAnyFree: true,
			TorrentUploadSpeedLimit: 1024 * 1024,
			TorrentMaxSizeLimit:     1000 * testGiB, AllowAddTorrents: 20,
		},
		clientOpts: &BrushClientOptionStruct{
			MinDiskSpace: 5 * testGiB, SlowUploadSpeedTier: 100 * 1024,
			MaxDownloadingTorrents: 20, MaxTorrents: 100,
			MinRatio: 0.2, DefaultUploadSpeedLimit: testGiB,
		},
	}
}

func (f *decisionFixture) decide() *AlgorithmResult {
	return Decide(f.status, f.torrents, f.sites, f.siteOpts, f.clientOpts)
}

func testClientTorrent() *client.Torrent {
	return &client.Torrent{
		InfoHash: "existing", Name: "existing", Category: config.BRUSH_CAT,
		State: "seeding", Atime: testNow - 7200, Ctime: testNow - 3600,
		Size: 5 * testGiB, SizeTotal: 5 * testGiB, SizeCompleted: 5 * testGiB,
		UploadSpeed: 1024 * 1024, Uploaded: testGiB,
		Tags: []string{client.GenerateTorrentTagFromSite("test")},
		Meta: map[string]int64{},
	}
}

func testSiteTorrent(name string, size int64) *site.Torrent {
	return &site.Torrent{
		Name: name, DownloadUrl: "https://example.invalid/" + name,
		Time: testNow - 60, Size: size, UploadMultiplier: 1,
		Seeders: 1, Leechers: 2,
	}
}

func slowTorrent(torrent *client.Torrent) {
	torrent.UploadSpeed = 0
	torrent.Meta["sct"] = testNow - 1800
	torrent.Meta["sctu"] = torrent.Uploaded
}

type protectionScenario struct {
	name      string
	operation string
	setup     func(*decisionFixture, *client.Torrent)
}

func protectionScenarios() []protectionScenario {
	return []protectionScenario{
		{"error", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State, torrent.UploadSpeed = "error", 0
			f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
		}},
		{"no progress", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, 0
		}},
		{"disk pressure slow candidate", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			slowTorrent(torrent)
			f.status.FreeSpaceOnDisk = testGiB
		}},
		{"disk pressure stalled fallback", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, testGiB
			torrent.Meta["stt"] = testNow - 600
			f.status.FreeSpaceOnDisk = testGiB
		}},
		{"maximum count", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			slowTorrent(torrent)
			other := testClientTorrent()
			other.InfoHash = "healthy"
			f.torrents = append(f.torrents, other)
			f.clientOpts.MaxTorrents = 1
			f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
		}},
		{"site quota slow candidate", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			slowTorrent(torrent)
			f.siteOpts.SiteQuotaLimit = torrent.Size
			f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
		}},
		{"site quota stalled fallback", "delete", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, testGiB
			torrent.Meta["stt"] = testNow - 600
			f.siteOpts.SiteQuotaLimit = torrent.Size
			f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
		}},
		{"discount ending", "pause", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, testGiB
			torrent.Meta["dcet"] = testNow + 60
		}},
		{"slow upload download ratio", "stall", func(f *decisionFixture, torrent *client.Torrent) {
			slowTorrent(torrent)
			torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, testGiB
			torrent.DownloadSpeed = 1024 * 1024
		}},
		{"disk pressure stalls downloading", "stall", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, testGiB
			f.status.FreeSpaceOnDisk = testGiB
		}},
		{"set slow metadata", "modify", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.UploadSpeed = 0
		}},
		{"reset slow metadata", "modify", func(f *decisionFixture, torrent *client.Torrent) {
			slowTorrent(torrent)
			torrent.Meta["sctu"] = 0
		}},
		{"clear slow metadata", "modify", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.Meta["sct"] = testNow - 1800
			torrent.Meta["sctu"] = 0
		}},
		{"resume fast errored", "resume", func(f *decisionFixture, torrent *client.Torrent) {
			torrent.State = "error"
		}},
	}
}

func hasOperation(result *AlgorithmResult, operation, hash string) bool {
	switch operation {
	case "delete":
		for _, op := range result.DeleteTorrents {
			if op.InfoHash == hash {
				return true
			}
		}
	case "pause":
		for _, op := range result.PauseTorrents {
			if op.InfoHash == hash {
				return true
			}
		}
	case "stall":
		for _, op := range result.StallTorrents {
			if op.InfoHash == hash {
				return true
			}
		}
	case "modify":
		for _, op := range result.ModifyTorrents {
			if op.InfoHash == hash {
				return true
			}
		}
	case "resume":
		for _, op := range result.ResumeTorrents {
			if op.InfoHash == hash {
				return true
			}
		}
	}
	return false
}

func TestDecideProtectedTorrentsAreUntouched(t *testing.T) {
	for _, scenario := range protectionScenarios() {
		t.Run(scenario.name, func(t *testing.T) {
			for _, protected := range []bool{false, true} {
				f := newDecisionFixture()
				torrent := testClientTorrent()
				f.torrents = []*client.Torrent{torrent}
				scenario.setup(f, torrent)
				if protected {
					torrent.Tags = append(torrent.Tags, config.TORRENT_NODEL_TAG)
				}
				result := f.decide()
				if !protected {
					if !hasOperation(result, scenario.operation, torrent.InfoHash) {
						t.Fatalf("unprotected control did not produce %s: %+v", scenario.operation, result)
					}
					continue
				}
				for _, operation := range []string{"delete", "pause", "stall", "modify", "resume"} {
					if hasOperation(result, operation, torrent.InfoHash) {
						t.Errorf("protected torrent received %s", operation)
					}
				}
			}
		})
	}
}

func TestDecideNoDelPreventsEveryDeletionPath(t *testing.T) {
	for _, scenario := range protectionScenarios() {
		if scenario.operation != "delete" {
			continue
		}
		t.Run(scenario.name, func(t *testing.T) {
			f := newDecisionFixture()
			torrent := testClientTorrent()
			f.torrents = []*client.Torrent{torrent}
			scenario.setup(f, torrent)
			f.status.NoDel = true
			result := f.decide()
			if len(result.DeleteTorrents) != 0 || result.FreeSpaceChange != 0 {
				t.Fatalf("NoDel scheduled deletion or reclaimed space: %+v", result)
			}
		})
	}
}

func TestDecideProtectedTorrentsConsumeLimits(t *testing.T) {
	for _, limit := range []string{"concurrency", "total", "site quota"} {
		t.Run(limit, func(t *testing.T) {
			f := newDecisionFixture()
			torrent := testClientTorrent()
			torrent.Tags = append(torrent.Tags, config.TORRENT_NODEL_TAG)
			f.torrents = []*client.Torrent{torrent}
			f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
			switch limit {
			case "concurrency":
				torrent.State, torrent.Ctime, torrent.SizeCompleted = "downloading", 0, testGiB
				torrent.DownloadSpeed = 1024 * 1024
				f.clientOpts.MaxDownloadingTorrents = 1
			case "total":
				f.clientOpts.MaxTorrents = 1
			case "site quota":
				f.siteOpts.SiteQuotaLimit = torrent.Size
			}
			if result := f.decide(); len(result.AddTorrents) != 0 {
				t.Fatalf("protected existing torrent did not consume %s: %+v", limit, result.AddTorrents)
			}
		})
	}
}

func TestDecideAdditionReservesDiskSpace(t *testing.T) {
	tests := []struct {
		name             string
		free, unfinished int64
		sizes            []int64
		wantCount        int
		wantSize         int64
	}{
		{"existing unfinished reserved once", 10 * testGiB, 2 * testGiB, []int64{3 * testGiB}, 1, 3 * testGiB},
		{"single oversized candidate", 10 * testGiB, 2 * testGiB, []int64{4 * testGiB}, 0, 0},
		{"cumulative candidates and smaller fallback", 12 * testGiB, 2 * testGiB, []int64{3 * testGiB, 3 * testGiB, 2 * testGiB}, 2, 5 * testGiB},
		{"negative unfinished ignored", 6 * testGiB, -testGiB, []int64{testGiB}, 1, testGiB},
		{"unknown free space", -1, 0, []int64{testGiB}, 0, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newDecisionFixture()
			f.status.FreeSpaceOnDisk, f.status.UnfinishedSize = test.free, test.unfinished
			if test.unfinished > 0 {
				torrent := testClientTorrent()
				torrent.Size, torrent.SizeTotal = 4*testGiB, 4*testGiB
				torrent.SizeCompleted, torrent.Ctime, torrent.State = 2*testGiB, 0, "downloading"
				torrent.DownloadSpeed = 1024 * 1024
				f.torrents = []*client.Torrent{torrent}
			}
			for i, size := range test.sizes {
				f.sites = append(f.sites, testSiteTorrent(fmt.Sprint(i), size))
			}
			result := f.decide()
			var total int64
			for _, torrent := range result.AddTorrents {
				if torrent.Size <= 0 {
					t.Errorf("addition has no size: %+v", torrent)
				}
				total += torrent.Size
			}
			if len(result.AddTorrents) != test.wantCount || total != test.wantSize {
				t.Fatalf("got %d additions, %d bytes; want %d additions, %d bytes", len(result.AddTorrents), total, test.wantCount, test.wantSize)
			}
			if total > 0 && total > test.free-max(test.unfinished, 0)-f.clientOpts.MinDiskSpace {
				t.Fatalf("addition exceeded actual space budget: %d", total)
			}
		})
	}
}

func TestDecideDoesNotSpendExpectedDeletionSpace(t *testing.T) {
	f := newDecisionFixture()
	f.status.FreeSpaceOnDisk = testGiB
	torrent := testClientTorrent()
	torrent.Size, torrent.SizeTotal, torrent.SizeCompleted = 20*testGiB, 20*testGiB, 20*testGiB
	slowTorrent(torrent)
	f.torrents = []*client.Torrent{torrent}
	f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
	result := f.decide()
	if !hasOperation(result, "delete", torrent.InfoHash) {
		t.Fatal("low disk space did not schedule eligible reclamation")
	}
	if len(result.AddTorrents) != 0 {
		t.Fatalf("spent unconfirmed deletion space: %+v", result.AddTorrents)
	}
}

func TestDecideUnfinishedReservationsTriggerReclamation(t *testing.T) {
	for _, free := range []int64{10 * testGiB, 7 * testGiB} {
		t.Run(fmt.Sprint(free), func(t *testing.T) {
			f := newDecisionFixture()
			f.status.FreeSpaceOnDisk, f.status.UnfinishedSize = free, 8*testGiB
			torrent := testClientTorrent()
			slowTorrent(torrent)
			f.torrents = []*client.Torrent{torrent}
			result := f.decide()
			if !hasOperation(result, "delete", torrent.InfoHash) {
				t.Fatalf("pending downloads did not create disk pressure: %+v", result)
			}
		})
	}
}

func reservationReleaseFixture(path string) (*decisionFixture, *client.Torrent) {
	f := newDecisionFixture()
	f.status.FreeSpaceOnDisk, f.status.UnfinishedSize = 100*testGiB, 200*testGiB
	removed := testClientTorrent()
	removed.InfoHash, removed.State, removed.Ctime = "remove incomplete", "downloading", 0
	removed.Size, removed.SizeTotal, removed.SizeCompleted = 200*testGiB, 200*testGiB, 0
	removed.DownloadSpeed, removed.UploadSpeed = 0, 0

	retained := testClientTorrent()
	retained.InfoHash = "retain next deletion target"
	if path == "candidate" {
		// The no-progress task sorts before this otherwise eligible slow task.
		slowTorrent(retained)
	} else {
		// Neither task is a slow candidate or old enough for timed deletion;
		// both can only be selected by the stalled-incomplete fallback loop.
		removed.Size, removed.SizeTotal, removed.SizeCompleted = 205*testGiB, 205*testGiB, 5*testGiB
		removed.UploadSpeed = 1024 * 1024
		removed.Meta["stt"] = testNow - 60
		retained.State, retained.Ctime = "downloading", 0
		retained.Size, retained.SizeTotal, retained.SizeCompleted = 2*testGiB, 2*testGiB, testGiB
		retained.Meta["stt"] = testNow - 60
		f.status.UnfinishedSize += testGiB
	}

	healthy := testClientTorrent()
	healthy.InfoHash, healthy.State, healthy.Ctime = "retain healthy download", "downloading", 0
	healthy.SizeCompleted, healthy.DownloadSpeed = testGiB, 1024*1024
	// Its remaining 4 GiB are retained after reclaiming the large task.
	f.status.UnfinishedSize += 4 * testGiB
	resume := testClientTorrent()
	resume.InfoHash, resume.State = "resume healthy errored task", "error"
	f.torrents = []*client.Torrent{removed, retained, healthy, resume}
	f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
	return f, removed
}

func TestDecideDeletionReleasesIncompleteReservation(t *testing.T) {
	for _, path := range []string{"candidate", "stalled fallback"} {
		t.Run(path, func(t *testing.T) {
			f, removed := reservationReleaseFixture(path)
			result := f.decide()
			if len(result.DeleteTorrents) != 1 || result.DeleteTorrents[0].InfoHash != removed.InfoHash {
				t.Fatalf("deleting one incomplete task should relieve pressure: %+v", result.DeleteTorrents)
			}
			if result.FreeSpaceChange != removed.SizeCompleted {
				t.Fatalf("unfinished reservations counted as physical reclaimed bytes: got %d, want %d", result.FreeSpaceChange, removed.SizeCompleted)
			}
			if hasOperation(result, "stall", "retain healthy download") {
				t.Fatalf("released reservation did not prevent healthy download stalling: %+v", result.StallTorrents)
			}
			if !hasOperation(result, "resume", "resume healthy errored task") {
				t.Fatalf("resume pressure still includes the deleted reservation: %+v", result.ResumeTorrents)
			}
			if len(result.AddTorrents) != 0 || result.CanAddMore {
				t.Fatalf("released reservation funded an unconfirmed addition: %+v", result)
			}
		})
	}
}

func TestPlanSpaceReclaimReleasesIncompleteReservation(t *testing.T) {
	for _, path := range []string{"candidate", "stalled fallback"} {
		t.Run(path, func(t *testing.T) {
			f, removed := reservationReleaseFixture(path)
			before := *f.status
			result := PlanSpaceReclaim(f.status, f.torrents, f.siteOpts, f.clientOpts, 20*testGiB)
			if len(result.DeleteTorrents) != 1 || result.DeleteTorrents[0].InfoHash != removed.InfoHash {
				t.Fatalf("prospective commitment caused unnecessary extra deletions: %+v", result.DeleteTorrents)
			}
			if result.FreeSpaceChange != removed.SizeCompleted {
				t.Fatalf("reclamation reported reserved bytes as disk proceeds: got %d, want %d", result.FreeSpaceChange, removed.SizeCompleted)
			}
			if *f.status != before {
				t.Fatalf("reclamation changed the caller's commitments: before=%+v, after=%+v", before, f.status)
			}
			if len(result.AddTorrents)+len(result.StallTorrents)+len(result.ModifyTorrents)+len(result.ResumeTorrents) != 0 {
				t.Fatalf("reclamation returned non-deletion actions: %+v", result)
			}
		})
	}
}

func TestPlanSpaceReclaimReturnsOnlySafeDeletions(t *testing.T) {
	f := newDecisionFixture()
	f.status.FreeSpaceOnDisk, f.status.UnfinishedSize = 20*testGiB, 2*testGiB

	slow := testClientTorrent()
	slow.InfoHash = "eligible slow"
	slow.Size, slow.SizeTotal, slow.SizeCompleted = 10*testGiB, 10*testGiB, 10*testGiB
	slowTorrent(slow)

	protected := testClientTorrent()
	protected.InfoHash = "protected slow"
	protected.Tags = append(protected.Tags, config.TORRENT_NODEL_TAG)
	slowTorrent(protected)

	healthy := testClientTorrent()
	healthy.InfoHash = "healthy fast"
	otherCategory := testClientTorrent()
	otherCategory.InfoHash, otherCategory.Category = "other category slow", "manual downloads"
	slowTorrent(otherCategory)

	// These produce stall / metadata / resume decisions in Decide, but a
	// reclamation plan must never expose those actions to the caller.
	expiring := testClientTorrent()
	expiring.InfoHash, expiring.State, expiring.Ctime = "expiring", "downloading", 0
	expiring.SizeCompleted = testGiB
	expiring.Meta["dcet"] = testNow + 60
	firstSlow := testClientTorrent()
	firstSlow.InfoHash, firstSlow.UploadSpeed = "first slow observation", 0
	resume := testClientTorrent()
	resume.InfoHash, resume.State = "fast errored", "error"

	f.torrents = []*client.Torrent{slow, protected, healthy, expiring, firstSlow, resume, otherCategory, nil}
	result := PlanSpaceReclaim(f.status, f.torrents, f.siteOpts, f.clientOpts, 15*testGiB)
	if len(result.DeleteTorrents) != 1 || result.DeleteTorrents[0].InfoHash != slow.InfoHash {
		t.Fatalf("reclamation must select only the eligible slow torrent: %+v", result.DeleteTorrents)
	}
	if result.FreeSpaceChange != slow.SizeCompleted {
		t.Fatalf("unexpected estimated reclaim: %d", result.FreeSpaceChange)
	}
	if len(result.AddTorrents)+len(result.StallTorrents)+len(result.ModifyTorrents)+len(result.ResumeTorrents) != 0 {
		t.Fatalf("reclamation returned non-deletion actions: %+v", result)
	}
	if f.status.UnfinishedSize != 2*testGiB || f.status.FreeSpaceOnDisk != 20*testGiB {
		t.Fatalf("reclamation mutated the caller's status: %+v", f.status)
	}
}

func TestPlanSpaceReclaimKeepsSpaceAndProtectionBoundaries(t *testing.T) {
	for _, scenario := range []string{"enough space", "exact space", "NoDel", "protected only", "unknown free"} {
		t.Run(scenario, func(t *testing.T) {
			f := newDecisionFixture()
			f.status.FreeSpaceOnDisk, f.status.UnfinishedSize = 20*testGiB, 2*testGiB
			torrent := testClientTorrent()
			slowTorrent(torrent)
			f.torrents = []*client.Torrent{torrent}
			required := int64(15 * testGiB)
			switch scenario {
			case "enough space":
				required = testGiB
			case "exact space":
				required = 13 * testGiB
			case "NoDel":
				f.status.NoDel = true
			case "protected only":
				torrent.Tags = append(torrent.Tags, config.TORRENT_NODEL_TAG)
			case "unknown free":
				f.status.FreeSpaceOnDisk = -1
			}
			result := PlanSpaceReclaim(f.status, f.torrents, f.siteOpts, f.clientOpts, required)
			if len(result.DeleteTorrents)+len(result.AddTorrents)+len(result.StallTorrents)+len(result.ModifyTorrents)+len(result.ResumeTorrents) != 0 || result.FreeSpaceChange != 0 {
				t.Fatalf("%s produced actions or reclaim credit: %+v", scenario, result)
			}
		})
	}
}
