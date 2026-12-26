package brush

import (
	"errors"
	"reflect"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

func finalAdmissionTorrent(hash, source string, size int64, complete bool) *client.Torrent {
	t := &client.Torrent{InfoHash: hash, Category: config.BRUSH_CAT, Size: size, SizeTotal: size,
		Tags: []string{"site:" + source}, State: "downloading"}
	if complete {
		t.SizeCompleted, t.State = size, "seeding"
	}
	return t
}

func TestFinalBrushAdmissionRechecksActualLimits(t *testing.T) {
	for _, name := range []string{
		"allowed exact quota", "actual size exceeds quota", "actual size below minimum", "actual size above maximum",
		"deletion still visible", "retained other category consumes quota", "global count", "site count", "paused download slot",
		"unseen pending site quota", "unseen pending global count", "unseen pending concurrency", "unknown owned size",
		"visible pending without tags or category",
		"unknown unrelated download size",
		"fresh NoAdd", "fresh disk", "fresh unfinished", "duplicate", "root", "promotion elapsed", "download cap too slow",
	} {
		t.Run(name, func(t *testing.T) {
			ci := &additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 1000 * brushTestGiB},
				torrents: []*client.Torrent{finalAdmissionTorrent("existing", "test", 95*brushTestGiB, true)}}
			so := &strategy.BrushSiteOptionStruct{SiteName: "test", SiteQuotaLimit: 100 * brushTestGiB,
				TorrentMinSizeLimit: brushTestGiB, TorrentMaxSizeLimit: 10 * brushTestGiB}
			co := &strategy.BrushClientOptionStruct{MinDiskSpace: 5 * brushTestGiB, MaxTorrents: 100, MaxDownloadingTorrents: 20}
			info := &torrentutil.TorrentMeta{InfoHash: "new", RootDir: "new", Size: 5 * brushTestGiB}
			pending, pendingSites := map[string]int64{}, map[string]string{}
			meta, roots := map[string]int64{}, map[string]bool{}
			siteMax := int64(50)
			switch name {
			case "actual size exceeds quota":
				info.Size = 6 * brushTestGiB // the selected listing was only 5 GiB
			case "actual size below minimum":
				info.Size = brushTestGiB - 1
			case "actual size above maximum":
				so.SiteQuotaLimit, info.Size = 200*brushTestGiB, 10*brushTestGiB+1
			case "deletion still visible":
				ci.torrents = append(ci.torrents, finalAdmissionTorrent("planned-deletion", "test", 5*brushTestGiB, true))
			case "retained other category consumes quota":
				task := finalAdmissionTorrent("retained", "test", 5*brushTestGiB, true)
				task.Category = "manual"
				task.Tags = append(task.Tags, config.TORRENT_NODEL_TAG)
				ci.torrents = append(ci.torrents, task)
			case "global count":
				co.MaxTorrents = 1
			case "site count":
				siteMax = 1
			case "paused download slot":
				co.MaxDownloadingTorrents = 1
				task := finalAdmissionTorrent("paused", "other", brushTestGiB, false)
				task.State, task.Tags = "paused", []string{"site:other", config.TORRENT_NODEL_TAG}
				ci.torrents = append(ci.torrents, task)
			case "unseen pending site quota", "unseen pending global count", "unseen pending concurrency":
				pending["accepted"], pendingSites["accepted"] = 5*brushTestGiB, "test"
				if name == "unseen pending global count" {
					pendingSites["accepted"], co.MaxTorrents = "other", 2
				}
				if name == "unseen pending concurrency" {
					pendingSites["accepted"], co.MaxDownloadingTorrents = "other", 1
				}
			case "unknown owned size":
				ci.torrents[0].Size = 0
			case "unknown unrelated download size":
				ci.torrents = append(ci.torrents, &client.Torrent{InfoHash: "unknown", State: "downloading", Category: "manual"})
			case "visible pending without tags or category":
				pending["accepted"], pendingSites["accepted"] = 5*brushTestGiB, "test"
				ci.torrents = append(ci.torrents, &client.Torrent{InfoHash: "accepted", Size: 5 * brushTestGiB, SizeTotal: 5 * brushTestGiB})
			case "fresh NoAdd":
				ci.status.NoAdd = true
			case "fresh disk":
				ci.status.FreeSpaceOnDisk = 6 * brushTestGiB
			case "fresh unfinished":
				ci.status.FreeSpaceOnDisk = 20 * brushTestGiB
				ci.torrents = append(ci.torrents, finalAdmissionTorrent("recent", "other", 16*brushTestGiB, false))
			case "duplicate":
				info.InfoHash = "existing"
			case "root":
				roots[info.RootDir] = true
			case "promotion elapsed":
				meta["dcet"] = util.Now() + 20*60
			case "download cap too slow":
				meta["dcet"], ci.status.DownloadSpeedLimit = util.Now()+2*3600, 1024
			}
			_, err := verifyBrushAddition(ci, pending, pendingSites, roots, info, meta, so, co, siteMax, false)
			if (err == nil) != (name == "allowed exact quota") {
				t.Fatalf("final admission err=%v for %s", err, name)
			}
			if len(ci.calls) < 3 || !reflect.DeepEqual(ci.calls[:3], []string{"purge", "status", "torrents"}) {
				t.Fatalf("must read fresh complete client state: %v", ci.calls)
			}
		})
	}
}

func TestPendingBrushReservationRequiresFullSizeVisibility(t *testing.T) {
	for _, name := range []string{"hash only", "selected size only", "partial size", "invalid progress", "full visibility"} {
		t.Run(name, func(t *testing.T) {
			task := finalAdmissionTorrent("accepted", "test", 5*brushTestGiB, false)
			switch name {
			case "hash only":
				task.Size, task.SizeTotal = 0, 0
			case "selected size only":
				task.SizeTotal = 0
			case "partial size":
				task.Size--
			case "invalid progress":
				task.SizeCompleted = task.Size + 1
			}
			ci := &additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB}, torrents: []*client.Torrent{task}}
			pending := map[string]int64{"accepted": 5 * brushTestGiB}
			_, _, _, err := refreshBrushAdditionSpace(ci, pending, 0)
			if err != nil || (len(pending) == 0) != (name == "full visibility") {
				t.Fatalf("unverified task released reservation: %v, err=%v", pending, err)
			}
		})
	}
}

type promotionPauseClient struct {
	additionSpaceClient
	paused          []string
	pauseErr        error
	keepDownloading bool
}

func (c *promotionPauseClient) PauseTorrents(hashes []string) error {
	c.paused = append(c.paused, hashes...)
	if c.pauseErr == nil && !c.keepDownloading {
		for _, task := range c.torrents {
			for _, hash := range hashes {
				if task.InfoHash == hash {
					task.State = "paused"
				}
			}
		}
	}
	return c.pauseErr
}

func (c *promotionPauseClient) GetTorrent(hash string) (*client.Torrent, error) {
	if c.torrentsErr != nil {
		return nil, c.torrentsErr
	}
	for _, task := range c.torrents {
		if task.InfoHash == hash {
			return task, nil
		}
	}
	return nil, nil
}

type promotionReadbackClient struct {
	promotionPauseClient
	states []string
	reads  int
}

func (c *promotionReadbackClient) GetTorrent(hash string) (*client.Torrent, error) {
	state := c.states[min(c.reads, len(c.states)-1)]
	c.reads++
	if state == "missing" {
		return nil, nil
	}
	if state == "read failure" {
		return nil, errors.New("read failed")
	}
	task := *c.torrents[0]
	task.State = state
	if state == "completed" {
		task.SizeCompleted = task.Size
		task.State = "seeding"
	}
	return &task, nil
}

func TestPromotionPauseRequiresObservedStopWithoutRepeatingWrite(t *testing.T) {
	for _, test := range []struct {
		name      string
		states    []string
		wantReads int
		wantError bool
	}{
		{"immediate pause", []string{"downloading", "paused"}, 2, false},
		{"delayed pause", []string{"downloading", "downloading", "paused"}, 3, false},
		{"completes during pause", []string{"downloading", "completed"}, 2, false},
		{"HTTP success without pause", []string{"downloading"}, 4, true},
		{"readback unavailable", []string{"downloading", "read failure"}, 4, true},
		{"readback task missing", []string{"downloading", "missing"}, 4, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			task := finalAdmissionTorrent("target", "test", 5*brushTestGiB, false)
			task.Meta = map[string]int64{"dcet": util.Now() + 60}
			ci := &promotionReadbackClient{promotionPauseClient: promotionPauseClient{
				additionSpaceClient: additionSpaceClient{torrents: []*client.Torrent{task}}, keepDownloading: true}, states: test.states}
			err := pauseBrushPromotions(ci, []strategy.AlgorithmOperationTorrent{{InfoHash: "target"}})
			if (err != nil) != test.wantError || ci.reads != test.wantReads || len(ci.paused) != 1 {
				t.Fatalf("pause result err=%v reads=%d pause requests=%v", err, ci.reads, ci.paused)
			}
		})
	}
}

func TestBrushSiteQuotaCountsSelectedContentsOfPartialTorrent(t *testing.T) {
	task := finalAdmissionTorrent("partial", "test", 4*brushTestGiB, true)
	task.SizeTotal = 100 * brushTestGiB
	ci := &additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB}, torrents: []*client.Torrent{task}}
	_, err := verifyBrushAddition(ci, map[string]int64{}, map[string]string{}, map[string]bool{},
		&torrentutil.TorrentMeta{InfoHash: "new", Size: brushTestGiB}, nil,
		&strategy.BrushSiteOptionStruct{SiteName: "test", SiteQuotaLimit: 5 * brushTestGiB, TorrentMaxSizeLimit: 10 * brushTestGiB},
		&strategy.BrushClientOptionStruct{MaxTorrents: 100, MaxDownloadingTorrents: 20}, 100, false)
	if err != nil {
		t.Fatalf("deselected contents must not consume selected-content quota: %v", err)
	}
}

func TestBrushContentRootsUseSingleFileNames(t *testing.T) {
	first := &torrentutil.TorrentMeta{Files: []*torrentutil.TorrentMetaFile{{Path: "first.bin"}}}
	second := &torrentutil.TorrentMeta{Files: []*torrentutil.TorrentMetaFile{{Path: "second.bin"}}}
	ci := &additionSpaceClient{}
	reserved := map[string]bool{"first.bin": true}
	if !brushContentRootExists(ci, reserved, first) {
		t.Fatal("a pending single-file torrent's actual filename must stay reserved")
	}
	if brushContentRootExists(ci, reserved, second) {
		t.Fatal("different single files must not collide through the empty RootDir")
	}
	ci.rootExists = true
	if !brushContentRootExists(ci, nil, second) {
		t.Fatal("existing single-file contents must block ordinary brush admission")
	}
}

func TestPromotionPauseRechecksLiveStateAndPropagatesErrors(t *testing.T) {
	for _, name := range []string{"active", "old throttle", "completed", "user paused", "protected", "H&R", "moved", "promotion extended", "snapshot failure", "pause failure"} {
		t.Run(name, func(t *testing.T) {
			task := finalAdmissionTorrent("target", "test", 5*brushTestGiB, false)
			task.Meta = map[string]int64{"dcet": util.Now() + 60}
			ci := &promotionPauseClient{additionSpaceClient: additionSpaceClient{torrents: []*client.Torrent{task}}}
			switch name {
			case "old throttle":
				task.Meta["stt"] = util.Now() - 7200
			case "completed":
				task.SizeCompleted, task.State = task.Size, "seeding"
			case "user paused":
				task.State = "paused"
			case "protected":
				task.Tags = append(task.Tags, config.TORRENT_NODEL_TAG)
			case "H&R":
				task.Tags = append(task.Tags, config.HR_TAG)
			case "moved":
				task.Category = "manual"
			case "promotion extended":
				task.Meta["dcet"] = util.Now() + 7200
			case "snapshot failure":
				ci.torrentsErr = errors.New("offline")
			case "pause failure":
				ci.pauseErr = errors.New("pause rejected")
			}
			err := pauseBrushPromotions(ci, []strategy.AlgorithmOperationTorrent{{InfoHash: "target"}})
			wantPause := name == "active" || name == "old throttle" || name == "pause failure"
			if (len(ci.paused) == 1) != wantPause || (err != nil) != (name == "snapshot failure" || name == "pause failure") {
				t.Fatalf("pause=%v, err=%v", ci.paused, err)
			}
			if name == "pause failure" && !errors.Is(err, ci.pauseErr) {
				t.Fatal("pause rejection was swallowed")
			}
		})
	}
}
