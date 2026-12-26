package brush

import (
	"errors"
	"reflect"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const brushTestGiB int64 = 1024 * 1024 * 1024

type additionSpaceClient struct {
	client.Client
	status      *client.Status
	torrents    []*client.Torrent
	statusErr   error
	torrentsErr error
	calls       []string
	queryState  string
	queryCat    string
	queryAll    bool
	rootExists  bool
}

func (c *additionSpaceClient) PurgeCache() { c.calls = append(c.calls, "purge") }

func (c *additionSpaceClient) GetStatus() (*client.Status, error) {
	c.calls = append(c.calls, "status")
	return c.status, c.statusErr
}

func (c *additionSpaceClient) GetTorrents(state, category string, all bool) ([]*client.Torrent, error) {
	c.calls = append(c.calls, "torrents")
	c.queryState, c.queryCat, c.queryAll = state, category, all
	return c.torrents, c.torrentsErr
}

func (c *additionSpaceClient) TorrentRootPathExists(string) bool {
	c.calls = append(c.calls, "root")
	return c.rootExists
}

func TestFindManagedBrushTorrent(t *testing.T) {
	for _, test := range []struct {
		name     string
		category string
		tags     []string
		want     bool
	}{
		{"ordinary brush", config.BRUSH_CAT, nil, true},
		{"other category", "manual", nil, false},
		{"assessment category", client.AssessmentCategoryPrefix + "nicept", nil, false},
		{"nodel tag", config.BRUSH_CAT, []string{config.TORRENT_NODEL_TAG}, false},
		{"HR tag", config.BRUSH_CAT, []string{config.HR_TAG}, false},
		{"assessment tag", config.BRUSH_CAT, []string{client.AssessmentTag}, false},
		{"non-opted NicePT source", config.BRUSH_CAT, []string{"site:nicept"}, true},
		{"non-opted global HR source", config.BRUSH_CAT, []string{"site:carpt"}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			match := &client.Torrent{InfoHash: "target", Category: test.category, Tags: test.tags}
			unrelated := &client.Torrent{InfoHash: "other", Category: config.BRUSH_CAT}
			result := findManagedBrushTorrent([]*client.Torrent{nil, unrelated, match}, "target")
			if test.want && result != match {
				t.Fatalf("expected managed matching torrent, got %+v", result)
			}
			if !test.want && result != nil {
				t.Fatalf("returned unmanaged or protected torrent: %+v", result)
			}
		})
	}
	if result := findManagedBrushTorrent(nil, "missing"); result != nil {
		t.Fatalf("missing torrent returned %+v", result)
	}
	if result := findManagedBrushTorrent([]*client.Torrent{nil, {InfoHash: "other", Category: config.BRUSH_CAT}}, "missing"); result != nil {
		t.Fatalf("nonmatching torrent returned %+v", result)
	}
}

func TestRefreshBrushAdditionSpaceReservesUnseenPending(t *testing.T) {
	for _, test := range []struct {
		name        string
		unfinished  int64
		pending     map[string]int64
		visible     []*client.Torrent
		wantSpace   int64
		wantPending map[string]int64
	}{
		{
			name: "one unseen", unfinished: 20 * brushTestGiB,
			pending:   map[string]int64{"a": 15 * brushTestGiB},
			wantSpace: 55 * brushTestGiB, wantPending: map[string]int64{"a": 15 * brushTestGiB},
		},
		{
			name: "visible pending already counted by status", unfinished: 35 * brushTestGiB,
			pending:   map[string]int64{"a": 15 * brushTestGiB},
			visible:   []*client.Torrent{{InfoHash: "a", Category: config.BRUSH_CAT, Size: 15 * brushTestGiB, SizeTotal: 15 * brushTestGiB}},
			wantSpace: 55 * brushTestGiB, wantPending: map[string]int64{},
		},
		{
			name: "multiple unseen", unfinished: 20 * brushTestGiB,
			pending:   map[string]int64{"a": 15 * brushTestGiB, "b": 10 * brushTestGiB},
			wantSpace: 45 * brushTestGiB, wantPending: map[string]int64{"a": 15 * brushTestGiB, "b": 10 * brushTestGiB},
		},
		{
			name: "some visible across categories", unfinished: 35 * brushTestGiB,
			pending:   map[string]int64{"a": 15 * brushTestGiB, "b": 10 * brushTestGiB},
			visible:   []*client.Torrent{nil, {InfoHash: "a", Category: client.AssessmentCategoryPrefix + "nicept", Size: 15 * brushTestGiB, SizeTotal: 15 * brushTestGiB}},
			wantSpace: 45 * brushTestGiB, wantPending: map[string]int64{"b": 10 * brushTestGiB},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &additionSpaceClient{
				status:   &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB, UnfinishedSize: test.unfinished},
				torrents: test.visible,
			}
			status, torrents, available, err := refreshBrushAdditionSpace(c, test.pending, 10*brushTestGiB)
			if err != nil {
				t.Fatal(err)
			}
			if status != c.status || !reflect.DeepEqual(torrents, c.torrents) || available != test.wantSpace {
				t.Fatalf("got status=%+v torrents=%+v available=%d; want available=%d", status, torrents, available, test.wantSpace)
			}
			if !reflect.DeepEqual(test.pending, test.wantPending) {
				t.Fatalf("pending=%v; want %v", test.pending, test.wantPending)
			}
			if !reflect.DeepEqual(c.calls, []string{"purge", "status", "torrents"}) {
				t.Fatalf("did not refresh both snapshots in order: %v", c.calls)
			}
			if c.queryState != "" || c.queryCat != "" || !c.queryAll {
				t.Fatalf("expected all-client torrent snapshot, got %q/%q/%t", c.queryState, c.queryCat, c.queryAll)
			}
		})
	}
}

func TestRefreshBrushAdditionSpacePendingAppearsAcrossBatches(t *testing.T) {
	pending := map[string]int64{"a": 15 * brushTestGiB, "b": 10 * brushTestGiB}
	c := &additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB, UnfinishedSize: 20 * brushTestGiB}}
	for step := 0; step < 3; step++ {
		switch step {
		case 1:
			c.status.UnfinishedSize += 15 * brushTestGiB
			c.torrents = []*client.Torrent{{InfoHash: "a", Size: 15 * brushTestGiB, SizeTotal: 15 * brushTestGiB}}
		case 2:
			c.status.UnfinishedSize += 10 * brushTestGiB
			c.torrents = append(c.torrents, &client.Torrent{InfoHash: "b", Size: 10 * brushTestGiB, SizeTotal: 10 * brushTestGiB})
		}
		_, _, available, err := refreshBrushAdditionSpace(c, pending, 10*brushTestGiB)
		if err != nil {
			t.Fatal(err)
		}
		if available != 45*brushTestGiB || len(pending) != 2-step {
			t.Fatalf("step %d: available=%d pending=%v; expected constant budget and %d pending", step, available, pending, 2-step)
		}
	}
}

func TestRefreshBrushAdditionSpaceFailsClosed(t *testing.T) {
	for _, scenario := range []string{"status error", "torrent error", "nil status", "unknown free", "insufficient actual free"} {
		t.Run(scenario, func(t *testing.T) {
			c := &additionSpaceClient{
				status:   &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB, UnfinishedSize: 20 * brushTestGiB},
				torrents: []*client.Torrent{{InfoHash: "a"}},
			}
			pending := map[string]int64{"a": 15 * brushTestGiB}
			wantError := true
			switch scenario {
			case "status error":
				c.statusErr = errors.New("status unavailable")
			case "torrent error":
				c.torrentsErr = errors.New("torrents unavailable")
			case "nil status":
				c.status = nil
			case "unknown free":
				c.status.FreeSpaceOnDisk = -1
				wantError = false
			case "insufficient actual free":
				// No anticipated deletion is available to fund this addition.
				c.status.FreeSpaceOnDisk = 5 * brushTestGiB
				wantError = false
			}
			_, _, available, err := refreshBrushAdditionSpace(c, pending, 10*brushTestGiB)
			if (err != nil) != wantError || available != 0 {
				t.Fatalf("available=%d err=%v; want zero space, error=%t", available, err, wantError)
			}
			if wantError && !reflect.DeepEqual(pending, map[string]int64{"a": 15 * brushTestGiB}) {
				t.Fatalf("failed refresh consumed pending reservation: %v", pending)
			}
		})
	}
}

func TestBrushAdditionNeedsHRProtection(t *testing.T) {
	for _, test := range []struct {
		name    string
		config  config.SiteConfigStruct
		sources []*site.Torrent
		want    bool
	}{
		{"ordinary global HR unchanged", config.SiteConfigStruct{GlobalHnR: true}, nil, false},
		{"ordinary individual HR unchanged", config.SiteConfigStruct{BrushAllowHr: true}, []*site.Torrent{{DownloadUrl: "target", HasHnR: true}}, false},
		{"global HR", config.SiteConfigStruct{GlobalHnR: true, AssessmentEnabled: true}, nil, true},
		{"individual HR", config.SiteConfigStruct{BrushAllowHr: true, AssessmentEnabled: true}, []*site.Torrent{{DownloadUrl: "target", HasHnR: true}}, true},
		{"ordinary torrent in mixed source", config.SiteConfigStruct{BrushAllowHr: true}, []*site.Torrent{{DownloadUrl: "other", HasHnR: true}, {DownloadUrl: "target"}}, false},
		{"ordinary matched even when HR allowed", config.SiteConfigStruct{BrushAllowHr: true}, []*site.Torrent{{DownloadUrl: "target"}}, false},
		{"ordinary site", config.SiteConfigStruct{}, []*site.Torrent{{DownloadUrl: "target"}}, false},
		{"unknown source HR allowed", config.SiteConfigStruct{BrushAllowHr: true, AssessmentEnabled: true}, []*site.Torrent{nil, {DownloadUrl: "other"}}, true},
		{"unknown source HR disabled", config.SiteConfigStruct{}, nil, false},
		{"duplicate source HR first", config.SiteConfigStruct{BrushAllowHr: true, AssessmentEnabled: true}, []*site.Torrent{{DownloadUrl: "target", HasHnR: true}, {DownloadUrl: "target"}}, true},
		{"duplicate source HR last", config.SiteConfigStruct{BrushAllowHr: true, AssessmentEnabled: true}, []*site.Torrent{{DownloadUrl: "target"}, {DownloadUrl: "target", HasHnR: true}}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := brushAdditionNeedsHRProtection(&test.config, strategy.AlgorithmAddTorrent{DownloadUrl: "target"}, test.sources)
			if got != test.want {
				t.Fatalf("HR protection=%t; want %t", got, test.want)
			}
		})
	}
}
