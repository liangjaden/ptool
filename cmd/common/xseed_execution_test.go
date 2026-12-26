package common

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/util/torrentutil"
)

type xseedObservation struct {
	state, low string
	complete   int64
}
type xseedClient struct {
	client.Client
	torrents                        map[string]*client.Torrent
	files                           []*client.TorrentContentFile
	status                          client.Status
	newHash                         string
	option                          *client.TorrentOption
	adds, pauses, rechecks, resumes int
	steps                           []xseedObservation
	step                            int
	addErr, recheckErr              error
	invisible                       bool
	onRead                          func(string)
	onTag                           func()
	onOperation                     func()
	deletedFiles                    []bool
	removedTags                     []string
}

func (c *xseedClient) PurgeCache()                        {}
func (c *xseedClient) GetStatus() (*client.Status, error) { return &c.status, nil }
func (c *xseedClient) GetTorrent(hash string) (*client.Torrent, error) {
	return c.GetTorrentFresh(hash)
}
func (c *xseedClient) GetTorrentFresh(hash string) (*client.Torrent, error) {
	if c.onOperation != nil {
		c.onOperation()
	}
	if c.onRead != nil {
		c.onRead(hash)
	}
	torrent := c.torrents[hash]
	if hash == c.newHash && torrent != nil && c.rechecks > 0 && len(c.steps) > 0 {
		step := c.steps[min(c.step, len(c.steps)-1)]
		c.step++
		torrent.State = step.state
		torrent.LowLevelState = step.low
		torrent.SizeCompleted = step.complete
	}
	if torrent == nil {
		return nil, nil
	}
	copy := *torrent
	copy.Tags = append([]string(nil), torrent.Tags...)
	return &copy, nil
}
func (c *xseedClient) GetTorrentContents(string) ([]*client.TorrentContentFile, error) {
	if c.onOperation != nil {
		c.onOperation()
	}
	return c.files, nil
}
func (c *xseedClient) AddTagsToTorrents(hashes, tags []string) error {
	if c.onOperation != nil {
		c.onOperation()
	}
	for _, hash := range hashes {
		c.torrents[hash].Tags = append(c.torrents[hash].Tags, tags...)
	}
	if c.onTag != nil {
		c.onTag()
	}
	return nil
}
func (c *xseedClient) RemoveTagsFromTorrents(hashes, tags []string) error {
	if c.onOperation != nil {
		c.onOperation()
	}
	for _, hash := range hashes {
		for _, tag := range tags {
			c.removedTags = append(c.removedTags, tag)
			c.torrents[hash].Tags = slices.DeleteFunc(c.torrents[hash].Tags, func(s string) bool { return s == tag })
		}
	}
	return nil
}
func (c *xseedClient) AddTorrent(contents []byte, option *client.TorrentOption, _ map[string]int64) error {
	if c.onOperation != nil {
		c.onOperation()
	}
	c.adds++
	copy := *option
	copy.Tags = append([]string(nil), option.Tags...)
	c.option = &copy
	if c.addErr != nil {
		return c.addErr
	}
	metadata, err := torrentutil.ParseTorrent(contents)
	if err != nil {
		return err
	}
	if !c.invisible {
		c.torrents[metadata.InfoHash] = &client.Torrent{InfoHash: metadata.InfoHash, State: "paused", LowLevelState: "stoppedDL", Category: option.Category, Tags: option.Tags, SavePath: option.SavePath, ContentPath: "/data/payload", Size: metadata.Size, SizeTotal: metadata.Size}
	}
	return nil
}
func (c *xseedClient) PauseTorrents([]string) error {
	if c.onOperation != nil {
		c.onOperation()
	}
	c.pauses++
	return nil
}
func (c *xseedClient) RecheckTorrents([]string) error {
	if c.onOperation != nil {
		c.onOperation()
	}
	c.rechecks++
	return c.recheckErr
}
func (c *xseedClient) ResumeTorrents([]string) error {
	if c.onOperation != nil {
		c.onOperation()
	}
	c.resumes++
	return nil
}
func (c *xseedClient) GetTorrentsByContentPath(path string) ([]*client.Torrent, error) {
	var torrents []*client.Torrent
	for _, torrent := range c.torrents {
		if torrent.ContentPath == path {
			torrents = append(torrents, torrent)
		}
	}
	return torrents, nil
}
func (c *xseedClient) DeleteTorrents(hashes []string, deleteFiles bool) error {
	c.deletedFiles = append(c.deletedFiles, deleteFiles)
	for _, hash := range hashes {
		delete(c.torrents, hash)
	}
	return nil
}

func xseedFixture(t *testing.T) (*xseedClient, XseedRequest) {
	t.Helper()
	contents := []byte("d4:infod6:lengthi16e4:name7:payload12:piece lengthi16e6:pieces20:01234567890123456789ee")
	metadata, err := torrentutil.ParseTorrent(contents)
	if err != nil {
		t.Fatal(err)
	}
	c := &xseedClient{torrents: map[string]*client.Torrent{}, newHash: metadata.InfoHash,
		files: []*client.TorrentContentFile{{Path: "payload", Size: 16, Complete: true, Progress: 1}},
		steps: []xseedObservation{{"checking", "checkingUP", 16}, {"completed", "stoppedUP", 16}},
	}
	c.torrents["source"] = &client.Torrent{InfoHash: "source", State: "seeding", SavePath: "/data", ContentPath: "/data/payload", Size: 16, SizeTotal: 16, SizeCompleted: 16, Category: "original"}
	return c, XseedRequest{ClientName: "test", SourceHash: "source", ExpectedHash: metadata.InfoHash, Contents: contents,
		Option: &client.TorrentOption{Tags: []string{"xseed"}, SkipChecking: true}}
}

func executeXseedTest(c *xseedClient, request XseedRequest) (XseedResult, error) {
	return addXseedLocked(context.Background(), c, request, 3, 0)
}

func TestXseedPausedAddThenObservedFullCheckHonorsResumeIntent(t *testing.T) {
	for _, keepPaused := range []bool{false, true} {
		t.Run(fmt.Sprint(keepPaused), func(t *testing.T) {
			c, request := xseedFixture(t)
			request.KeepPaused = keepPaused
			result, err := executeXseedTest(c, request)
			if err != nil {
				t.Fatal(err)
			}
			if !c.option.Pause || c.option.SkipChecking || !slices.Contains(c.option.Tags, client.XseedPendingTag) {
				t.Fatalf("unsafe add options: %+v", c.option)
			}
			if !result.Verified || result.Pending || c.rechecks != 1 || c.resumes != map[bool]int{false: 1, true: 0}[keepPaused] {
				t.Fatalf("incorrect check/resume outcome: %+v", result)
			}
			if c.torrents["source"].IsBrushProtected() || c.torrents[c.newHash].HasTag(client.XseedPendingTag) {
				t.Fatal("temporary protection not released after proven check")
			}
		})
	}
}

func TestXseedOldCompletionBitAndResumeDataAreNotHashCheckProof(t *testing.T) {
	for _, observations := range [][]xseedObservation{
		{{"completed", "stoppedUP", 16}},
		{{"checking", "checkingResumeData", 16}, {"completed", "stoppedUP", 16}},
		{{"checking", "queuedForChecking", 16}, {"completed", "stoppedUP", 16}},
		{{"checking", "unknown", 16}, {"completed", "unknown", 16}},
		{{"completed", "checkingUP", 16}},
	} {
		t.Run(observations[0].low, func(t *testing.T) {
			c, request := xseedFixture(t)
			c.steps = observations
			result, err := executeXseedTest(c, request)
			if err != nil {
				t.Fatal(err)
			}
			if result.Verified || !result.Pending || c.resumes != 0 || c.pauses < 2 || !c.torrents[c.newHash].IsBrushProtected() {
				t.Fatalf("accepted stale completion: %+v", result)
			}
		})
	}
}

func TestXseedSameNameAndSizeWithDifferentPayloadCannotResume(t *testing.T) {
	c, request := xseedFixture(t)
	// Names and lengths match, but payload hashing finds missing/corrupt bytes.
	c.steps = []xseedObservation{{"checking", "checkingDL", 16}, {"paused", "stoppedDL", 0}}
	result, err := executeXseedTest(c, request)
	if err != nil {
		t.Fatal(err)
	}
	if !result.IncompleteStopped || result.Verified || !result.Pending || c.resumes != 0 || !c.torrents[c.newHash].IsBrushProtected() {
		t.Fatalf("resumed invalid payload: %+v", result)
	}
	if len(c.deletedFiles) > 0 {
		t.Fatal("hash failure deleted user data")
	}
}

func TestXseedSourceIsRevalidatedAfterProtection(t *testing.T) {
	for _, change := range []string{"missing", "files", "incomplete", "noxseed"} {
		t.Run(change, func(t *testing.T) {
			c, request := xseedFixture(t)
			c.onTag = func() {
				switch change {
				case "missing":
					delete(c.torrents, "source")
				case "files":
					c.files[0].Path = "changed"
				case "incomplete":
					c.torrents["source"].SizeCompleted = 0
				case "noxseed":
					c.torrents["source"].Tags = append(c.torrents["source"].Tags, config.NOXSEED_TAG)
				}
			}
			if _, err := executeXseedTest(c, request); err == nil {
				t.Fatal("expected source revalidation failure")
			}
			if c.adds != 0 || c.resumes != 0 {
				t.Fatal("used stale source")
			}
		})
	}
}

func TestXseedSourceDisappearsBeforeResume(t *testing.T) {
	for _, change := range []string{"missing", "moved"} {
		t.Run(change, func(t *testing.T) {
			c, request := xseedFixture(t)
			c.onRead = func(hash string) {
				if hash == "source" && c.rechecks > 0 {
					if change == "missing" {
						delete(c.torrents, "source")
					} else {
						c.torrents["source"].ContentPath = "/elsewhere/payload"
						c.torrents["source"].SavePath = "/elsewhere"
					}
				}
			}
			result, err := executeXseedTest(c, request)
			if err == nil || c.resumes != 0 || !result.Pending {
				t.Fatalf("resumed after source changed: %+v err=%v", result, err)
			}
		})
	}
}

func TestXseedUnknownWritesAndInvisibleReferenceKeepSourceProtected(t *testing.T) {
	for _, failure := range []string{"add", "invisible"} {
		t.Run(failure, func(t *testing.T) {
			c, request := xseedFixture(t)
			if failure == "add" {
				c.addErr = errors.New("response lost")
			} else {
				c.invisible = true
			}
			result, err := executeXseedTest(c, request)
			if err == nil || !result.Pending || c.resumes != 0 || c.rechecks != 0 || !c.torrents["source"].IsBrushProtected() {
				t.Fatalf("unknown write lost protection: %+v err=%v", result, err)
			}
		})
	}
}

func TestXseedUnexpectedReferencePathKeepsSourceProtected(t *testing.T) {
	c, request := xseedFixture(t)
	c.onRead = func(hash string) {
		if hash == c.newHash && c.torrents[hash] != nil {
			c.torrents[hash].ContentPath = "/other/payload"
		}
	}
	result, err := executeXseedTest(c, request)
	if err == nil || !result.Pending || c.rechecks != 0 || c.resumes != 0 || !c.torrents["source"].IsBrushProtected() {
		t.Fatalf("released source with unverified reference: %+v err=%v", result, err)
	}
}

func TestXseedRecheckFailureRemainsPausedAndProtected(t *testing.T) {
	c, request := xseedFixture(t)
	c.recheckErr = errors.New("recheck rejected")
	result, err := executeXseedTest(c, request)
	if err == nil || !result.Pending || c.resumes != 0 || c.pauses < 2 || !c.torrents[c.newHash].IsBrushProtected() {
		t.Fatalf("unsafe failed recheck: %+v err=%v", result, err)
	}
}

func TestXseedNoAddStopsBeforeSourceProtectionOrSubmission(t *testing.T) {
	c, request := xseedFixture(t)
	c.status.NoAdd = true
	if _, err := executeXseedTest(c, request); err == nil {
		t.Fatal("ignored NoAdd")
	}
	if c.adds != 0 || len(c.torrents["source"].Tags) != 0 {
		t.Fatal("mutated client with NoAdd")
	}
}

func TestXseedExistingSourceMarkerIsNeverRemoved(t *testing.T) {
	c, request := xseedFixture(t)
	marker := client.XseedSourcePendingPrefix + c.newHash
	c.torrents["source"].Tags = []string{marker}
	if _, err := executeXseedTest(c, request); err != nil {
		t.Fatal(err)
	}
	if !c.torrents["source"].HasTag(marker) || slices.Contains(c.removedTags, marker) {
		t.Fatal("cleared pre-existing source protection")
	}
}

func TestXseedPendingReferencePreservesFilesWhenSourceReclaimed(t *testing.T) {
	c, request := xseedFixture(t)
	c.steps = []xseedObservation{{"completed", "stoppedUP", 16}}
	result, err := executeXseedTest(c, request)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || c.torrents["source"].IsBrushProtected() || !c.torrents[c.newHash].IsBrushProtected() {
		t.Fatal("pending reference protection is incorrect")
	}
	if err := client.DeleteTorrentsAuto(c, []string{"source"}); err != nil {
		t.Fatal(err)
	}
	if len(c.deletedFiles) != 1 || c.deletedFiles[0] {
		t.Fatal("common reclaim deleted shared payload")
	}
}

func TestXseedWrongDownloadedHashRejectedWithoutWrites(t *testing.T) {
	c, request := xseedFixture(t)
	request.ExpectedHash = strings.Repeat("a", 40)
	if _, err := executeXseedTest(c, request); err == nil {
		t.Fatal("expected identity rejection")
	}
	if c.adds != 0 || len(c.torrents["source"].Tags) > 0 {
		t.Fatal("mutated before identity verification")
	}
}

func TestXseedExplicitCheckContinuesOnlyProtectedPendingReferences(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprint(pending), func(t *testing.T) {
			c, request := xseedFixture(t)
			request.RecheckPending = true
			tags := []string{}
			if pending {
				tags = append(tags, client.XseedPendingTag)
			}
			c.torrents[c.newHash] = &client.Torrent{InfoHash: c.newHash, State: "paused", SavePath: "/data", ContentPath: "/data/payload", Size: 16, SizeTotal: 16, Tags: tags}
			result, err := executeXseedTest(c, request)
			if err != nil {
				t.Fatal(err)
			}
			if c.adds != 0 || !result.Existing {
				t.Fatalf("re-added existing reference: %+v", result)
			}
			if pending && (!result.Verified || c.rechecks != 1 || c.resumes != 1) {
				t.Fatalf("pending reference did not finish verification: %+v", result)
			}
			if !pending && (c.rechecks != 0 || c.resumes != 0) {
				t.Fatal("changed an unrelated existing task")
			}
		})
	}
}

func TestXseedSharedClientLockCoversSourceRecheckAndSubmission(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	t.Cleanup(func() { config.ConfigDir = oldDir })
	c, request := xseedFixture(t)
	operations := 0
	c.onOperation = func() {
		operations++
		lock, err := config.LockConfigDirFile(fmt.Sprintf(config.CLIENT_LOCK_FILE, request.ClientName))
		if lock != nil {
			lock.Unlock()
		}
		if !errors.Is(err, config.ErrLockBusy) {
			t.Fatalf("operation ran outside shared client lock: %v", err)
		}
	}
	result, err := AddXseedSafely(context.Background(), c, request)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Verified || operations < 5 {
		t.Fatalf("missing locked execution: %+v", result)
	}
	lock, err := config.LockConfigDirFile(fmt.Sprintf(config.CLIENT_LOCK_FILE, request.ClientName))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Unlock()
	c.onOperation = nil
	if _, err := AddXseedSafely(context.Background(), c, request); !errors.Is(err, config.ErrLockBusy) {
		t.Fatalf("ignored busy shared lock: %v", err)
	}
}

func TestXseedUnlocksOnlyForObservation(t *testing.T) {
	for _, changed := range []bool{false, true} {
		c, r := xseedFixture(t)
		phase := &xseedPhaseLock{held: true}
		reads := 0
		phase.release = func() { phase.held = false }
		phase.acquire = func() error {
			phase.held = true
			if changed {
				c.torrents[c.newHash].ContentPath = "/other/payload"
			}
			return nil
		}
		c.onRead = func(hash string) {
			if !phase.held {
				if hash != c.newHash || c.rechecks != 1 {
					t.Fatal("unexpected unlocked read")
				}
				reads++
			}
		}
		r.phases = phase
		res, err := executeXseedTest(c, r)
		if reads != 2 || !phase.held || res.Resumed == changed || (err != nil) != changed {
			t.Fatalf("changed=%t reads=%d result=%+v err=%v", changed, reads, res, err)
		}
	}
}

type exportedXseedClient struct {
	*xseedClient
	payload []byte
}

func (c *exportedXseedClient) ExportTorrentFile(string) ([]byte, error) { return c.payload, nil }
func (c *exportedXseedClient) AddTorrent(b []byte, opt *client.TorrentOption, m map[string]int64) error {
	if err := c.xseedClient.AddTorrent(b, opt, m); err != nil {
		return err
	}
	if opt.SkipChecking {
		a := c.torrents[c.newHash]
		a.State = "completed"
		a.LowLevelState = "stoppedUP"
		a.SizeCompleted = a.Size
	}
	return nil
}
func TestXseedFastMode(t *testing.T) {
	for _, k := range []string{"match", "digest", "layout", "length", "disabled"} {
		t.Run(k, func(t *testing.T) {
			c, r := xseedFixture(t)
			raw := string(r.Contents)
			raw = raw[:len(raw)-2] + "7:privatei1eee"
			switch k {
			case "digest":
				raw = strings.Replace(raw, "01234", "51234", 1)
			case "layout":
				raw = strings.Replace(raw, "payload", "payloae", 1)
			case "length":
				raw = strings.Replace(raw, "lengthi16e6:pieces", "lengthi32e6:pieces", 1)
			}
			meta, err := torrentutil.ParseTorrent([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			src := c.torrents["source"]
			src.InfoHash = meta.InfoHash
			c.torrents[src.InfoHash] = src
			r.SourceHash = src.InfoHash
			r.TrustMatchingPieces = k != "disabled"
			res, err := addXseedLocked(context.Background(), &exportedXseedClient{c, []byte(raw)}, r, 3, 0)
			if err != nil || !res.Resumed || res.MatchedPieces != (k == "match") || c.option.SkipChecking != res.MatchedPieces || (c.rechecks == 0) != res.MatchedPieces {
				t.Fatalf("%+v error=%v", res, err)
			}
		})
	}
}

func TestFastQueueDefersWithoutMutation(t *testing.T) {
	c, r := xseedFixture(t)
	r.FastOnly = true
	r.TrustMatchingPieces = true
	adapter := &exportedXseedClient{c, []byte("unavailable")}
	res, err := addXseedLocked(context.Background(), adapter, r, 3, 0)
	if err != nil || !res.NeedsCheck || c.adds != 0 || c.rechecks != 0 || len(c.torrents["source"].Tags) != 0 {
		t.Fatalf("unsafe handoff: %+v %v", res, err)
	}
	r.FastOnly = false
	res, err = addXseedLocked(context.Background(), adapter, r, 3, 0)
	if err != nil || !res.Verified || res.MatchedPieces || c.rechecks != 1 {
		t.Fatalf("full check: %+v %v", res, err)
	}
}

func TestXseedRouteBeforeProtection(t *testing.T) {
	for _, kind := range []string{"digest-conflict", "piece-length", "layout", "invalid-export"} {
		t.Run(kind, func(t *testing.T) {
			c, r := xseedFixture(t)
			raw := string(r.Contents)
			raw = raw[:len(raw)-2] + "7:privatei1eee"
			switch kind {
			case "digest-conflict":
				raw = strings.Replace(raw, "01234", "91234", 1)
			case "piece-length":
				raw = strings.Replace(raw, "lengthi16e6:pieces", "lengthi32e6:pieces", 1)
			case "layout":
				raw = strings.Replace(raw, "payload", "payloae", 1)
			}
			meta, err := torrentutil.ParseTorrent([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			src := c.torrents["source"]
			src.InfoHash = meta.InfoHash
			c.torrents[src.InfoHash] = src
			r.SourceHash = src.InfoHash
			if kind == "invalid-export" {
				raw = "bad"
			}
			r.TrustMatchingPieces = true
			r.FastOnly = true
			r.SkipConflict = true
			res, err := addXseedLocked(context.Background(), &exportedXseedClient{c, []byte(raw)}, r, 3, 0)
			if err != nil || res.RouteReason != kind || res.Conflict != (kind == "digest-conflict") || res.NeedsCheck == res.Conflict || c.adds != 0 || c.rechecks != 0 || len(src.Tags) != 0 {
				t.Fatalf("%+v %v", res, err)
			}
		})
	}
}

type flakyObservation struct {
	client.Client
	reads int
}

func (c *flakyObservation) GetTorrentFresh(hash string) (*client.Torrent, error) {
	c.reads++
	if c.reads < 3 {
		return nil, context.DeadlineExceeded
	}
	return &client.Torrent{InfoHash: hash}, nil
}
func TestRetryObservation(t *testing.T) {
	c := &flakyObservation{}
	task, err := ObserveXseed(context.Background(), c, "test", 0)
	if err != nil || c.reads != 3 || task.InfoHash != "test" {
		t.Fatal(err, c.reads)
	}
}
func TestIsolateOnlyManagedStopped(t *testing.T) {
	for _, bad := range []bool{false, true} {
		c, r := xseedFixture(t)
		r.Option.Category = "_iyuu"
		r.Option.Tags = []string{config.XSEED_TAG, "iyuu-managed"}
		c.steps = []xseedObservation{{"completed", "stoppedUP", 16}}
		if bad {
			r.Option.Tags = nil
		}
		result, err := executeXseedTest(c, r)
		if err != nil || result.Isolated == bad || result.Resumed || c.resumes != 0 {
			t.Fatal(result, err)
		}
	}
}

type reviewClient struct {
	*xseedClient
	source, target []byte
}

func (c *reviewClient) ExportTorrentFile(h string) ([]byte, error) {
	if h == c.newHash {
		return c.target, nil
	}
	return c.source, nil
}
func TestPendingFastRequiresCompleteBothSides(t *testing.T) {
	c, r := xseedFixture(t)
	raw := string(r.Contents)
	raw = raw[:len(raw)-2] + "7:privatei1eee"
	meta, err := torrentutil.ParseTorrent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	src := c.torrents["source"]
	src.InfoHash = meta.InfoHash
	c.torrents[src.InfoHash] = src
	r.SourceHash = src.InfoHash
	r.TrustMatchingPieces = true
	r.PendingOnly = true
	r.RecheckPending = true
	r.SkipConflict = true
	target := *src
	target.InfoHash = c.newHash
	target.State = "completed"
	target.LowLevelState = "stoppedUP"
	target.Category = "_iyuu"
	target.Tags = []string{config.XSEED_TAG, "iyuu-managed", client.XseedPendingTag}
	c.torrents[c.newHash] = &target
	ci := &reviewClient{c, []byte(raw), r.Contents}
	target.Downloaded = 1
	if _, err := addXseedLocked(context.Background(), ci, r, 3, 0); err == nil {
		t.Fatal("downloaded pending target accepted")
	}
	target.Downloaded = 0
	res, err := addXseedLocked(context.Background(), ci, r, 3, 0)
	if err != nil || !res.MatchedPieces || !res.Resumed || c.rechecks != 0 || c.adds != 0 {
		t.Fatal(res, err)
	}
}
