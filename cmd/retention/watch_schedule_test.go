package retention

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type watchPageRead struct {
	pages int
	fast  bool
}

type scheduledWatchSite struct {
	*fakeSite
	reads  []watchPageRead
	onRead func(bool) ([]*site.Torrent, error)
}

func (p *scheduledWatchSite) GetIloliRetentionObservationRows(pages int, fast bool) ([]*site.Torrent, error) {
	p.reads = append(p.reads, watchPageRead{pages: pages, fast: fast})
	if p.onRead != nil {
		return p.onRead(fast)
	}
	return p.candidates, nil
}

func TestWatchReadsEachGroupWithinItsPageLimit(t *testing.T) {
	for _, pages := range []int{1, 3, 5} {
		t.Run(fmt.Sprint(pages), func(t *testing.T) {
			fc, p, s, _ := watchCompletedFixture("1", "2")
			s.Tasks["2"].Fast = false
			// Missing targets previously caused complete 1/3/5-page rereads.
			p.candidates = nil
			observer := &scheduledWatchSite{fakeSite: p}
			if err := observeWatch(context.Background(), fc, observer, observer, s, watchOptions{Pages: pages}, time.Now); err != nil {
				t.Fatal(err)
			}
			totals := map[bool]int{}
			for _, read := range observer.reads {
				totals[read.fast] += read.pages
			}
			if len(observer.reads) != 2 || totals[true] != pages || totals[false] != pages {
				t.Fatalf("page limit was exceeded or not fully used: limit=%d reads=%+v", pages, observer.reads)
			}
			for _, w := range s.Tasks {
				if w.CoverageGap != 1 || w.SiteSeeding {
					t.Fatal("missing bounded coverage became positive site evidence")
				}
			}
		})
	}
}

func TestWatchPrioritizesGroupsWithProtectedIncompleteTasks(t *testing.T) {
	for _, tc := range []struct {
		name          string
		incompleteIDs []string
		unprotectedID string
		want          []bool
	}{
		{"all complete", nil, "", []bool{true, false}},
		{"ordinary incomplete", []string{"2"}, "", []bool{false, true}},
		{"fast incomplete", []string{"1"}, "", []bool{true, false}},
		{"both incomplete", []string{"1", "2"}, "", []bool{true, false}},
		{"unprotected ordinary incomplete", []string{"3"}, "3", []bool{true, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc, p, s, _ := watchCompletedFixture("1", "2", "3")
			s.Tasks["2"].Fast, s.Tasks["3"].Fast = false, false
			for _, id := range tc.incompleteIDs {
				tor := fc.created[s.Tasks[id].Hash]
				tor.SizeCompleted, tor.State = 0, "downloading"
			}
			if tc.unprotectedID != "" {
				fc.created[s.Tasks[tc.unprotectedID].Hash].Category = "unmanaged"
			}
			observer := &scheduledWatchSite{fakeSite: p}
			err := observeWatch(context.Background(), fc, observer, observer, s, watchOptions{Pages: 3}, time.Now)
			if (err != nil) != (tc.unprotectedID != "") {
				t.Fatalf("unexpected observation error: %v", err)
			}
			var got []bool
			for _, read := range observer.reads {
				got = append(got, read.fast)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("group order=%v want=%v", got, tc.want)
			}
		})
	}
}

// Advance a shared request deadline deterministically during a listing read.
// All fake requests consult this same context, as the real site/client do.
type watchDeadlineContext struct {
	context.Context
	done chan struct{}
	err  error
}

func (c *watchDeadlineContext) Done() <-chan struct{} { return c.done }
func (c *watchDeadlineContext) Err() error            { return c.err }
func (c *watchDeadlineContext) expire() {
	c.err = context.DeadlineExceeded
	close(c.done)
}

type scheduledWatchClient struct {
	*watchFakeClient
	ctx        context.Context
	reads      int
	beforeRead func()
}

func (c *scheduledWatchClient) GetTorrentTrackers(hash string) (client.TorrentTrackers, error) {
	c.reads++
	if c.beforeRead != nil {
		c.beforeRead()
	}
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	return c.watchFakeClient.GetTorrentTrackers(hash)
}

func TestWatchListingDeadlinePreservesEarlierCurrentTrackerEvidence(t *testing.T) {
	for _, incomplete := range []bool{false, true} {
		t.Run(fmt.Sprintf("ordinary_incomplete_%v", incomplete), func(t *testing.T) {
			fc, p, s, now := watchCompletedFixture("1", "2", "3")
			s.Tasks["3"].Fast = false
			markChargedWatch(fc.created[s.Tasks["3"].Hash], s.Tasks["3"])
			p.account.Rank, p.account.UploadedBytes = "高级魔法少女", 40*1024*gib
			if incomplete {
				tor := fc.created[s.Tasks["3"].Hash]
				tor.SizeCompleted, tor.State = 0, "downloading"
				s.Tasks["3"].TrackerOKAt = 0
			}
			ctx := &watchDeadlineContext{Context: context.Background(), done: make(chan struct{})}
			cc := &scheduledWatchClient{watchFakeClient: fc, ctx: ctx}
			cc.beforeRead = func() {
				if p.accountCalls != 1 || s.ChargedPolicy == nil || s.ChargedPolicy.Hold != "" {
					t.Fatal("tracker read preceded account identity or charged budget validation")
				}
			}
			clockNow := now
			observer := &scheduledWatchSite{fakeSite: p}
			observer.onRead = func(fast bool) ([]*site.Torrent, error) {
				if cc.reads != len(s.Tasks) {
					t.Fatalf("listing preceded current tracker reads: %d", cc.reads)
				}
				if !fast {
					clockNow += 240
					ctx.expire()
					return nil, ctx.Err()
				}
				return p.candidates[:2], nil
			}
			err := observeWatch(ctx, cc, observer, observer, s, watchOptions{Pages: 3, Charged: chargedWatchPolicy()}, func() time.Time { return time.Unix(clockNow, 0) })
			if err != nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Fatalf("unexpected deadline observation: err=%v context=%v", err, ctx.Err())
			}
			if cc.reads != len(s.Tasks) || s.Failures["ordinary_observations"] != 1 {
				t.Fatalf("reads=%d failures=%v", cc.reads, s.Failures)
			}
			for id, w := range s.Tasks {
				if !w.TrackerOK || w.TrackerObservedAt != now || s.Failures["tracker:"+id] != 0 {
					t.Fatalf("listing timeout invalidated successful current tracker evidence for %s: %+v", id, w)
				}
				if w.Complete && w.TrackerOKAt != now || !w.Complete && w.TrackerOKAt != 0 {
					t.Fatalf("completed tracker evidence was recorded at the wrong phase for %s", id)
				}
			}
			if incomplete && len(s.Observations) != 0 || !incomplete && len(s.Observations) != 1 {
				t.Fatal("deadline handling lost valid fast evidence or invented missing site evidence")
			}
		})
	}
}

func TestWatchSameSecondTrackerFailureCannotReuseSuccessfulTimestamp(t *testing.T) {
	fc, p, s, now := watchCompletedFixture("1", "2")
	clock := func() time.Time { return time.Unix(now, 0) }
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, clock); err != nil {
		t.Fatal(err)
	}
	if len(s.Observations) != 1 {
		t.Fatal("missing first current observation")
	}
	fc.trackerErr = true
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, clock); err != nil {
		t.Fatal(err)
	}
	if len(s.Observations) != 1 {
		t.Fatal("same-second tracker failure reused a successful historical timestamp")
	}
	for _, w := range s.Tasks {
		if w.TrackerOK || w.TrackerOKAt != now {
			t.Fatal("current failure was not separated from historical tracker success")
		}
	}
}

func TestWatchAccountMismatchSkipsTrackersAndListings(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1")
	s.Tasks["1"].TrackerOK = true
	p.account.AccountFingerprint = strings.Repeat("b", 64)
	cc := &scheduledWatchClient{watchFakeClient: fc, ctx: context.Background()}
	observer := &scheduledWatchSite{fakeSite: p}
	if err := observeWatch(context.Background(), cc, observer, observer, s, watchOptions{Pages: 1}, time.Now); err == nil {
		t.Fatal("account mismatch was accepted")
	}
	if cc.reads != 0 || len(observer.reads) != 0 || s.Tasks["1"].TrackerOK {
		t.Fatal("mismatched account retained current evidence or triggered tracker/listing reads")
	}
}

func TestWatchCompletionDuringLaterGuardNeedsNewCompletedTrackerEvidence(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	fc, p, s, _ := watchCompletedFixture("1")
	tor := fc.torrents[0]
	tor.SizeCompleted, tor.State = 0, "downloading"
	s.Tasks["1"].CompletedAt, s.Tasks["1"].TrackerOKAt = 0, 0
	p.candidates[0].DownloadMultiplier = 1
	fc.onFresh = func(tor *client.Torrent) {
		tor.SizeCompleted, tor.State = tor.Size, "seeding"
	}
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Apply: true, Pages: 1}, time.Now); err != nil {
		t.Fatal(err)
	}
	w := s.Tasks["1"]
	if !w.Complete || !w.TrackerOK || w.TrackerOKAt != 0 || w.SiteSeeding || len(s.Observations) != 0 || fc.pauses != 0 {
		t.Fatalf("download-stage tracker evidence was promoted after later completion: %+v", w)
	}
}

func TestWatchCompletionDuringChargedGuardWaitsForNextAccountSnapshot(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	fc, p, s, now := watchCompletedFixture("1")
	tor, w := fc.torrents[0], s.Tasks["1"]
	markChargedWatch(tor, w)
	tor.SizeCompleted, tor.State = 0, "downloading"
	w.CompletedAt, w.TrackerOKAt = 0, 0
	p.account.Rank = "高级魔法少女"
	// The unsafe current budget triggers a guarded fresh client read, which
	// discovers completion after these account counters have been collected.
	p.account.UploadedBytes, p.account.DownloadedBytes = 40*1024*gib, 3*1024*gib
	fc.onFresh = func(tor *client.Torrent) {
		if p.accountCalls != 1 {
			t.Fatal("test completion did not follow the account snapshot")
		}
		tor.SizeCompleted, tor.State = tor.Size, "seeding"
	}
	cc := &scheduledWatchClient{watchFakeClient: fc, ctx: context.Background()}
	cc.beforeRead = func() {
		if !w.Complete || w.CompletedAt != 0 {
			t.Fatal("test completion was not discovered between account and tracker reads")
		}
	}
	clock := func() time.Time { return time.Unix(now, 0) }
	err := observeWatch(context.Background(), cc, p, p, s, watchOptions{Apply: true, Pages: 1, Charged: chargedWatchPolicy()}, clock)
	if err == nil || s.ChargedPolicy == nil || s.ChargedPolicy.Hold == "" {
		t.Fatal("unsafe account budget did not exercise the charged guard")
	}
	if !w.Complete || !w.TrackerOK || !w.SiteSeeding || w.TrackerOKAt != now || w.CompletedAt != 0 || len(s.Observations) != 0 || s.FullPassed || fc.pauses != 0 {
		t.Fatalf("account sampled before guarded completion qualified: task=%+v observations=%v", w, s.Observations)
	}
	// A later observation records completion before taking fresh account
	// counters, so the task becomes eligible without changing its protection.
	p.account.ObservedAt = now + 1
	p.account.DownloadedBytes = 1024 * gib
	cc.beforeRead = nil
	if err := observeWatch(context.Background(), cc, p, p, s, watchOptions{Pages: 1, Charged: chargedWatchPolicy()}, func() time.Time { return time.Unix(now+1, 0) }); err != nil {
		t.Fatal(err)
	}
	if w.CompletedAt != now+1 || len(s.Observations) != 1 {
		t.Fatal("next fresh account snapshot did not qualify recorded completion")
	}
}

func TestWatchAccountSnapshotMustFollowKnownCompletion(t *testing.T) {
	for _, tc := range []struct {
		name         string
		accountDelta int64
		want         bool
	}{
		{"before completion", -2, false},
		{"same second as completion", -1, true},
		{"after completion", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc, p, s, now := watchCompletedFixture("1", "2")
			for _, w := range s.Tasks {
				w.CompletedAt = now - 1
			}
			p.account.ObservedAt = now + tc.accountDelta
			if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1}, func() time.Time { return time.Unix(now, 0) }); err != nil {
				t.Fatal(err)
			}
			if got := len(s.Observations) == 1; got != tc.want {
				t.Fatalf("account/completion ordering accepted=%v want=%v", got, tc.want)
			}
		})
	}
}
