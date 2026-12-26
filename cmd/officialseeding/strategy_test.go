package officialseeding

import (
	"fmt"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

type selectionClient struct {
	client.Client
	torrents []*client.Torrent
}

func (c *selectionClient) GetStatus() (*client.Status, error) {
	return &client.Status{FreeSpaceOnDisk: 1 << 40}, nil
}
func (c *selectionClient) GetTorrents(_, _ string, _ bool) ([]*client.Torrent, error) {
	return c.torrents, nil
}

type selectionSite struct {
	site.Site
	config config.SiteConfigStruct
	calls  int
}

func (s *selectionSite) GetSiteConfig() *config.SiteConfigStruct { return &s.config }
func (s *selectionSite) GetName() string                         { return "test" }
func (s *selectionSite) GetAllTorrents(_ string, _ bool, _, _ string) ([]*site.Torrent, string, error) {
	s.calls++
	var torrents []*site.Torrent
	for n := 1; n <= 30; n++ {
		torrents = append(torrents, &site.Torrent{Id: fmt.Sprint(n), Name: fmt.Sprint(n), Size: 1 << 30, Seeders: 1, Time: util.Now() - 86400*100})
	}
	return torrents, "more", nil
}

func TestCandidatePageRespectsRemainingSlots(t *testing.T) {
	category := config.OFFICIAL_SEEDING_CAT_PREFIX + "test"
	c := &selectionClient{torrents: []*client.Torrent{
		{InfoHash: "paused", Category: category, Size: 1 << 30, State: "paused", Seeders: 1},
		{InfoHash: "protected", Category: category, Size: 1 << 30, Tags: []string{client.RetentionTag}, Seeders: 1},
	}}
	s := &selectionSite{config: config.SiteConfigStruct{OfficialSeedingSizeValue: 100 << 30, OfficialSeedingMaxDownloadingTorrents: 5}}
	result, err := doOfficialSeeding(c, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.AddTorrents) != 3 || s.calls != 1 {
		t.Fatalf("30-item page with three slots: additions=%d pages=%d", len(result.AddTorrents), s.calls)
	}
}

func TestProtectedPausedTasksFillConcurrencyLimit(t *testing.T) {
	category := config.OFFICIAL_SEEDING_CAT_PREFIX + "test"
	c := &selectionClient{torrents: []*client.Torrent{
		{InfoHash: "paused", Category: category, Size: 1 << 30, State: "paused", Seeders: 1},
		{InfoHash: "protected", Category: category, Size: 1 << 30, Tags: []string{client.RetentionTag}, Seeders: 1},
	}}
	s := &selectionSite{config: config.SiteConfigStruct{OfficialSeedingSizeValue: 100 << 30, OfficialSeedingMaxDownloadingTorrents: 2}}
	result, err := doOfficialSeeding(c, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.AddTorrents) != 0 || s.calls != 0 {
		t.Fatal("queried candidates despite full unfinished limit")
	}
}

func TestFullPoolCanPlanRotation(t *testing.T) {
	category := config.OFFICIAL_SEEDING_CAT_PREFIX + "test"
	c := &selectionClient{torrents: []*client.Torrent{
		{InfoHash: "old", Category: category, Size: 100 << 30, SizeCompleted: 100 << 30, State: "seeding", Seeders: 20,
			Ctime: util.Now() - 86400*100, Tags: []string{client.GenerateTorrentTagFromSite("test")}},
	}}
	s := &selectionSite{config: config.SiteConfigStruct{OfficialSeedingSizeValue: 100 << 30, OfficialSeedingMaxDownloadingTorrents: 3}}
	result, err := doOfficialSeeding(c, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.AddTorrents) != 3 || len(result.DeleteTorrents) != 1 {
		t.Fatalf("full pool cannot rotate: additions=%d deletions=%d", len(result.AddTorrents), len(result.DeleteTorrents))
	}
}

func TestOfficialReclaimGuardUsesCurrentPeersAndActivity(t *testing.T) {
	now := util.Now()
	for _, test := range []struct {
		name     string
		seeders  int64
		state    string
		complete bool
		activity int64
		want     bool
	}{
		{"safe completed", 4, "seeding", true, now, true},
		{"peers dropped", 1, "seeding", true, now, false},
		{"user paused", 10, "paused", true, now, false},
		{"checking", 10, "checking", false, now - 4*3600, false},
		{"incomplete resumed", 10, "downloading", false, now, false},
		{"stale incomplete", 10, "downloading", false, now - 4*3600, true},
		{"activity unknown", 10, "downloading", false, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			current := &client.Torrent{Size: 10, SizeTotal: 10, State: test.state, Seeders: test.seeders, ActivityTime: test.activity}
			if test.complete {
				current.SizeCompleted = 10
			}
			if got := canReclaimOfficialTorrent(current, nil, now); got != test.want {
				t.Fatalf("reclaim=%t want=%t", got, test.want)
			}
		})
	}
}
