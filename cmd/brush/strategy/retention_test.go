package strategy

import (
	"testing"

	"github.com/sagan/ptool/client"
)

func TestRetentionPoolSurvivesBrushReclamation(t *testing.T) {
	for _, scenario := range protectionScenarios() {
		t.Run(scenario.name, func(t *testing.T) {
			f := newDecisionFixture()
			torrent := testClientTorrent()
			f.torrents = []*client.Torrent{torrent}
			scenario.setup(f, torrent)
			// No nodel tag: the durable pool marker must work independently,
			// including when a different site wants to reclaim the space.
			torrent.Tags = []string{"site:ilolicon", client.RetentionTag}
			for _, op := range []string{"delete", "pause", "stall", "modify", "resume"} {
				if hasOperation(f.decide(), op, torrent.InfoHash) {
					t.Fatalf("retention pool received %s during %s", op, scenario.name)
				}
			}
		})
	}
}

func TestRetentionPoolStillConsumesSiteQuota(t *testing.T) {
	f := newDecisionFixture()
	torrent := testClientTorrent()
	torrent.Tags = append(torrent.Tags, client.RetentionTag)
	f.torrents = []*client.Torrent{torrent}
	f.sites = append(f.sites, testSiteTorrent("new", testGiB))
	f.siteOpts.SiteQuotaLimit = torrent.Size
	if got := f.decide(); len(got.AddTorrents) != 0 {
		t.Fatal("retention protection must not create extra site quota")
	}
}
