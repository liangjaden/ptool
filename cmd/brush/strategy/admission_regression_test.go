package strategy

import (
	"fmt"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
)

func TestSiteCountOverageNeverDeletesAnotherSite(t *testing.T) {
	f := newDecisionFixture()
	aSlow, aFast, bSlow := testClientTorrent(), testClientTorrent(), testClientTorrent()
	aSlow.InfoHash, aFast.InfoHash, bSlow.InfoHash = "a-slow", "a-fast", "b-slow"
	bSlow.Tags = []string{"site:other"}
	slowTorrent(aSlow)
	slowTorrent(bSlow)
	bSlow.Ctime -= 3600 // the other site's slow torrent ranks first
	f.torrents = []*client.Torrent{bSlow, aSlow, aFast}
	f.siteOpts.AllowAddTorrents = -1
	f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
	got := f.decide()
	if len(got.DeleteTorrents) != 1 || got.DeleteTorrents[0].InfoHash != aSlow.InfoHash {
		t.Fatalf("site overage must remove only that site's eligible task: %+v", got.DeleteTorrents)
	}
	if len(got.AddTorrents) != 0 {
		t.Fatal("bringing the site down to its count limit must not create a free slot")
	}
	f.torrents, f.siteOpts.AllowAddTorrents = []*client.Torrent{bSlow, aFast}, 0
	if next := f.decide(); len(next.DeleteTorrents) != 0 {
		t.Fatalf("next cycle must not keep deleting the other site: %+v", next.DeleteTorrents)
	}
	// A separate global overage still permits its original cross-site cleanup.
	f.clientOpts.MaxTorrents = 1
	if next := f.decide(); len(next.DeleteTorrents) != 1 || next.DeleteTorrents[0].InfoHash != bSlow.InfoHash {
		t.Fatalf("global count cleanup was lost: %+v", next.DeleteTorrents)
	}
}

func TestPromotionAdmissionBoundaryMatchesPauseForBothScores(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		for _, seconds := range []int64{-1, 20 * 60, 3600, 3601} {
			t.Run(fmt.Sprintf("%s/%d", version, seconds), func(t *testing.T) {
				f := newDecisionFixture()
				f.siteOpts.ScoreV2, f.siteOpts.ScoreVersion = &BrushScoreV2Params{}, version
				candidate := testSiteTorrent("free", testGiB)
				candidate.DiscountEndTime = testNow + seconds
				f.sites = []*site.Torrent{candidate}
				want := 0
				if seconds > PromotionStopMarginSeconds {
					want = 1
				}
				if got := f.decide(); len(got.AddTorrents) != want {
					t.Fatalf("promotion with %d seconds remaining admitted=%d, want=%d", seconds, len(got.AddTorrents), want)
				}
			})
		}
	}
}

func TestExpiredPromotionRetainsIncompleteContents(t *testing.T) {
	for _, state := range []string{"downloading", "paused", "error", "checking"} {
		t.Run(state, func(t *testing.T) {
			f := newDecisionFixture()
			torrent := testClientTorrent()
			torrent.State, torrent.Ctime, torrent.SizeCompleted = state, 0, testGiB
			torrent.Meta["dcet"], torrent.Meta["stt"] = testNow-60, testNow-86400
			slowTorrent(torrent)
			f.torrents = []*client.Torrent{torrent}
			f.siteOpts.AllowAddTorrents, f.siteOpts.SiteQuotaLimit = -1, torrent.Size
			f.clientOpts.MaxTorrents, f.status.FreeSpaceOnDisk = 0, 0
			f.sites = []*site.Torrent{testSiteTorrent("new", testGiB)}
			got := f.decide()
			for _, op := range []string{"delete", "stall", "modify", "resume"} {
				if hasOperation(got, op, torrent.InfoHash) {
					t.Fatalf("expired incomplete task received %s under count/quota/disk pressure", op)
				}
			}
			if hasOperation(got, "pause", torrent.InfoHash) != (state == "downloading") {
				t.Fatalf("pause must target only an actively downloading task: %+v", got.PauseTorrents)
			}
		})
	}
	f := newDecisionFixture()
	complete := testClientTorrent()
	complete.Meta["dcet"] = testNow - 60
	f.torrents = []*client.Torrent{complete}
	if got := f.decide(); len(got.PauseTorrents) != 0 || PromotionHold(complete, testNow) {
		t.Fatal("completed promotion contents must remain seeding")
	}
}

func TestPromotionAdmissionAccountsForKnownDownloadCap(t *testing.T) {
	if PromotionAllowsDownload(testNow+7200, testNow, 3600, 1) {
		t.Fatal("best-case download must leave the full stop margin")
	}
	if !PromotionAllowsDownload(testNow+7201, testNow, 3600, 1) {
		t.Fatal("download plus stop margin fits")
	}
	if !PromotionAllowsDownload(0, testNow, testGiB, 1) {
		t.Fatal("unknown deadlines retain ordinary admission policy without implying permanent free status")
	}
}
