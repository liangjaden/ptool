package common

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util/torrentutil"
)

type seedingClient struct {
	client.Client
	torrents                 map[string]*client.Torrent
	status                   client.Status
	refreshes, adds, deletes int
	onRefresh                func(*seedingClient)
	onAdd                    func(*seedingClient, *client.Torrent)
	onFresh                  func(*seedingClient, string)
	deleteErr, addErr        error
	deleteVisible            bool
	deletedFiles             []bool
	config                   config.ClientConfigStruct
	onShared                 func(*seedingClient)
}

func (c *seedingClient) PurgeCache() {
	c.refreshes++
	if c.onRefresh != nil {
		c.onRefresh(c)
	}
}
func (c *seedingClient) GetTorrents(_, _ string, _ bool) ([]*client.Torrent, error) {
	var torrents []*client.Torrent
	for _, torrent := range c.torrents {
		torrents = append(torrents, torrent)
	}
	return torrents, nil
}
func (c *seedingClient) GetStatus() (*client.Status, error)          { copy := c.status; return &copy, nil }
func (c *seedingClient) GetClientConfig() *config.ClientConfigStruct { return &c.config }
func (c *seedingClient) TorrentRootPathExists(root string) bool {
	for _, torrent := range c.torrents {
		if strings.HasSuffix(torrent.ContentPath, "/"+root) {
			return true
		}
	}
	return false
}
func (c *seedingClient) GetTorrentFresh(hash string) (*client.Torrent, error) {
	if c.onFresh != nil {
		c.onFresh(c, hash)
	}
	return c.torrents[hash], nil
}
func (c *seedingClient) GetTorrentsByContentPath(path string) ([]*client.Torrent, error) {
	if c.onShared != nil {
		c.onShared(c)
	}
	var torrents []*client.Torrent
	for _, torrent := range c.torrents {
		if torrent.ContentPath == path {
			torrents = append(torrents, torrent)
		}
	}
	return torrents, nil
}
func (c *seedingClient) AddTorrent(contents []byte, option *client.TorrentOption, meta map[string]int64) error {
	c.adds++
	if c.addErr != nil {
		return c.addErr
	}
	t, err := torrentutil.ParseTorrent(contents)
	if err != nil {
		return err
	}
	torrent := &client.Torrent{InfoHash: t.InfoHash, Category: option.Category, Tags: option.Tags, Size: t.Size, SizeTotal: t.Size, Meta: meta}
	c.torrents[t.InfoHash] = torrent
	if c.onAdd != nil {
		c.onAdd(c, torrent)
	}
	return nil
}
func (c *seedingClient) DeleteTorrents(hashes []string, deleteFiles bool) error {
	c.deletes++
	c.deletedFiles = append(c.deletedFiles, deleteFiles)
	if c.deleteErr != nil {
		return c.deleteErr
	}
	if c.deleteVisible {
		return nil
	}
	for _, hash := range hashes {
		if deleteFiles {
			c.status.FreeSpaceOnDisk += c.torrents[hash].SizeCompleted
		}
		delete(c.torrents, hash)
	}
	return nil
}

type seedingSite struct {
	site.Site
	contents map[string][]byte
}

func (s *seedingSite) DownloadTorrent(id string) ([]byte, string, string, error) {
	return s.contents[id], "", id, nil
}

func seedingFixture(size int64, count int) (*seedingClient, *seedingSite, SeedingPlan) {
	c := &seedingClient{torrents: map[string]*client.Torrent{}, status: client.Status{FreeSpaceOnDisk: 1000}}
	s := &seedingSite{contents: map[string][]byte{}}
	p := SeedingPlan{Category: "pool", SourceTag: "site:test", Quota: 100, MaxUnfinished: 3,
		Option:     &client.TorrentOption{Category: "pool", Tags: []string{"site:test"}},
		CanReclaim: func(*client.Torrent, *site.Torrent, int64) bool { return true }}
	for n := 1; n <= count; n++ {
		id := fmt.Sprint(n)
		// One large piece is enough for these deliberately small test payloads.
		s.contents[id] = []byte(fmt.Sprintf("d4:infod6:lengthi%de4:name%d:%s12:piece lengthi1024e6:pieces20:01234567890123456789ee", size, len(id), id))
		p.Candidates = append(p.Candidates, &site.Torrent{Id: id, Size: 1, Name: id})
	}
	return c, s, p
}

func plannedSeedingDeletion(c *seedingClient, p *SeedingPlan, size int64) *client.Torrent {
	torrent := &client.Torrent{InfoHash: "old", Category: p.Category, Tags: []string{p.SourceTag},
		Size: size, SizeTotal: size, SizeCompleted: size, ContentPath: "/data/old", Meta: map[string]int64{"id": 99}}
	c.torrents[torrent.InfoHash] = torrent
	p.Reclaim = append(p.Reclaim, torrent)
	return torrent
}

func TestSeedingExecutionRejectsTrueMetadataSizeBeforeDeletion(t *testing.T) {
	for _, limit := range []string{"quota", "maximum", "minimum"} {
		t.Run(limit, func(t *testing.T) {
			c, s, p := seedingFixture(20, 1)
			switch limit {
			case "quota":
				p.Quota = 10
			case "maximum":
				p.MaxSize = 10
			case "minimum":
				p.MinSize = 30
			}
			plannedSeedingDeletion(c, &p, 100)
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
				t.Fatal("expected actual-size rejection")
			}
			if c.adds != 0 || c.deletes != 0 {
				t.Fatalf("unexpected writes: adds=%d deletes=%d", c.adds, c.deletes)
			}
		})
	}
}

func TestSeedingExecutionRotatesFullPoolUsingObservedSpace(t *testing.T) {
	c, s, p := seedingFixture(20, 1)
	plannedSeedingDeletion(c, &p, 100)
	c.status.FreeSpaceOnDisk = 0
	result, err := ExecuteSeeding(context.Background(), c, s, p)
	if err != nil {
		t.Fatal(err)
	}
	if c.deletes != 1 || c.adds != 1 || len(result.DeletedIDs) != 1 || result.DeletedIDs[0] != "99" {
		t.Fatalf("unexpected execution: %+v", result)
	}
}

func TestSeedingExecutionStopsOnFailedOrUnconfirmedDeletion(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		t.Run(fmt.Sprint(unknown), func(t *testing.T) {
			c, s, p := seedingFixture(20, 2)
			plannedSeedingDeletion(c, &p, 100)
			if unknown {
				c.deleteVisible = true
			} else {
				c.deleteErr = errors.New("delete failed")
			}
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
				t.Fatal("expected deletion failure")
			}
			if c.deletes != 1 || c.adds != 0 {
				t.Fatalf("continued after failed delete: deletes=%d adds=%d", c.deletes, c.adds)
			}
		})
	}
}

func TestSeedingExecutionDoesNotSpendSharedFileDeletion(t *testing.T) {
	c, s, p := seedingFixture(20, 1)
	old := plannedSeedingDeletion(c, &p, 100)
	c.torrents["crossseed"] = &client.Torrent{InfoHash: "crossseed", Category: "elsewhere", Size: 100, SizeTotal: 100, SizeCompleted: 100, ContentPath: old.ContentPath}
	c.status.FreeSpaceOnDisk = 0
	result, err := ExecuteSeeding(context.Background(), c, s, p)
	if err == nil {
		t.Fatal("expected insufficient physical space")
	}
	if c.adds != 0 || c.deletes != 1 || c.deletedFiles[0] || len(result.DeletedIDs) != 1 {
		t.Fatalf("spent projected space: %+v", result)
	}
}

func TestSeedingExecutionRechecksDeletionProtectionAndIdentity(t *testing.T) {
	for _, change := range []string{"protection", "category", "source", "nodel"} {
		t.Run(change, func(t *testing.T) {
			c, s, p := seedingFixture(20, 1)
			old := plannedSeedingDeletion(c, &p, 100)
			c.onFresh = func(_ *seedingClient, hash string) {
				if hash != "old" {
					return
				}
				switch change {
				case "protection":
					old.Tags = append(old.Tags, client.RetentionTag)
				case "category":
					old.Category = "other"
				case "source":
					old.Tags = nil
				}
			}
			if change == "nodel" {
				c.onRefresh = func(c *seedingClient) { c.status.NoDel = true }
			}
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
				t.Fatal("expected guard rejection")
			}
			if c.deletes != 0 || c.adds != 0 {
				t.Fatal("guard allowed mutation")
			}
		})
	}
}

func TestSeedingExecutionCountsAllUnfinishedAndCapsWrites(t *testing.T) {
	c, s, p := seedingFixture(1, 30)
	p.MaxUnfinished = 5
	c.torrents["paused"] = &client.Torrent{InfoHash: "paused", Category: p.Category, Size: 1, SizeTotal: 1, State: "paused"}
	c.torrents["protected"] = &client.Torrent{InfoHash: "protected", Category: p.Category, Size: 1, SizeTotal: 1, Tags: []string{client.RetentionTag}}
	if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
		t.Fatal("expected concurrency limit")
	}
	if c.adds != 3 {
		t.Fatalf("added %d, want three remaining slots", c.adds)
	}
}

func TestSeedingExecutionRefreshesExternalAdditions(t *testing.T) {
	for _, limit := range []string{"slots", "quota", "disk", "noadd"} {
		t.Run(limit, func(t *testing.T) {
			c, s, p := seedingFixture(20, 2)
			p.MaxUnfinished = 2
			c.onRefresh = func(c *seedingClient) {
				if c.adds == 0 {
					return
				}
				external := &client.Torrent{InfoHash: "external", Category: p.Category, Size: 1, State: "paused"}
				switch limit {
				case "quota":
					external.Size = 90
					external.SizeCompleted = 90
				case "disk":
					external.Category = "other"
					external.Size = 990
				case "noadd":
					c.status.NoAdd = true
				}
				external.SizeTotal = external.Size
				c.torrents[external.InfoHash] = external
			}
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
				t.Fatal("expected external state guard")
			}
			if c.adds != 1 {
				t.Fatalf("added %d after concurrent change", c.adds)
			}
		})
	}
}

func TestSeedingExecutionReservesSubmittedTasksMissingFromSnapshot(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprint(missing), func(t *testing.T) {
			c, s, p := seedingFixture(20, 2)
			c.status.FreeSpaceOnDisk = 30
			c.onRefresh = func(c *seedingClient) {
				if c.adds > 0 {
					if missing {
						c.torrents = map[string]*client.Torrent{}
					} else {
						for _, torrent := range c.torrents {
							torrent.Size = 0
						}
					}
				}
			}
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
				t.Fatal("expected pending commitment to consume space")
			}
			if c.adds != 1 {
				t.Fatalf("added %d despite pending commitment", c.adds)
			}
		})
	}
}

func TestSeedingExecutionCannotBudgetUnknownExternalSize(t *testing.T) {
	c, s, p := seedingFixture(20, 1)
	c.torrents["magnet"] = &client.Torrent{InfoHash: "magnet", Category: "other", State: "downloading"}
	if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
		t.Fatal("expected unknown commitment rejection")
	}
	if c.adds != 0 || c.deletes != 0 {
		t.Fatal("mutated before unknown commitment resolved")
	}
}

func TestSeedingExecutionStopsOnUnknownAdd(t *testing.T) {
	for _, requestError := range []bool{false, true} {
		t.Run(fmt.Sprint(requestError), func(t *testing.T) {
			c, s, p := seedingFixture(20, 2)
			if requestError {
				c.addErr = errors.New("response lost")
			} else {
				c.onAdd = func(c *seedingClient, t *client.Torrent) { delete(c.torrents, t.InfoHash) }
			}
			if _, err := ExecuteSeeding(context.Background(), c, s, p); err == nil {
				t.Fatal("expected unknown addition failure")
			}
			if c.adds != 1 || c.deletes != 0 {
				t.Fatal("continued after ambiguous add")
			}
		})
	}
}
