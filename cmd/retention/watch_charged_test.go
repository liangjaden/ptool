package retention

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
)

func chargedWatchPolicy() options {
	o := defaultOptions()
	o.AllowCharged, o.ChargedBudget, o.UnpostedDownload = true, 32*gib, 100*gib
	return o
}

func markChargedWatch(t *client.Torrent, w *watchTask) {
	w.Charged = true
	t.Tags = append(t.Tags, chargedRetentionTag)
	t.Meta[chargedRetentionMeta] = 1
	t.Meta[chargedRetentionSizeMeta] = t.SizeTotal
}

func TestChargedWatchUsesBudgetInsteadOfFreeDeadline(t *testing.T) {
	tor, w := watchFixture("1")
	markChargedWatch(tor, w)
	w.Deadline = 1
	row := candidate(1, gib)
	row.DownloadMultiplier = 1
	if reason := watchPauseReason(w, tor, row, 100); reason != "" {
		t.Fatalf("explicit charged task incorrectly uses free deadline: %s", reason)
	}
}

func TestChargedWatchGuardPausesOnlyManagedIncomplete(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	for _, missingPolicy := range []bool{false, true} {
		fc, p, s, _ := watchCompletedFixture("1", "2", "3")
		live := map[string]*client.Torrent{}
		for i, tor := range fc.torrents {
			id := s.Tasks[[]string{"1", "2", "3"}[i]].ID
			live[id] = tor
			if id != "3" {
				markChargedWatch(tor, s.Tasks[id])
			}
		}
		pending := live["1"]
		pending.SizeCompleted, pending.State = 0, "downloading"
		s.Tasks["1"].Complete, s.Tasks["1"].ProtectionOK = false, true
		o := watchOptions{Apply: true, Charged: chargedWatchPolicy()}
		if missingPolicy {
			o.Charged.AllowCharged = false
		} else {
			p.account.UploadedBytes = p.account.DownloadedBytes * 10
		}
		guardChargedWatch(context.Background(), fc, p.account, fc.torrents, live, s, o)
		if fc.pauses != 1 || pending.State != "paused" || live["2"].State != "seeding" || live["3"].State != "seeding" {
			t.Fatalf("guard changed completed or free tasks: pauses=%d states=%s,%s,%s", fc.pauses, pending.State, live["2"].State, live["3"].State)
		}
	}
}

func TestChargedWatchCapExhaustionDoesNotPauseSafeCommitments(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1", "2")
	p.account.UploadedBytes = 40 * 1024 * gib
	p.account.Rank = "高级魔法少女"
	live := map[string]*client.Torrent{}
	for i, tor := range fc.torrents {
		id := []string{"1", "2"}[i]
		w := s.Tasks[id]
		tor.Size, tor.SizeTotal, w.Size = 16*gib, 16*gib, 16*gib
		tor.SizeCompleted, tor.State = 0, "downloading"
		w.Complete, w.ProtectionOK = false, true
		markChargedWatch(tor, w)
		live[id] = tor
	}
	guardChargedWatch(context.Background(), fc, p.account, fc.torrents, live, s, watchOptions{Apply: true, Charged: chargedWatchPolicy()})
	if fc.pauses != 0 || s.ChargedPolicy.Hold != "" || s.ChargedPolicy.Available != 0 {
		t.Fatalf("safe allocated commitments were paused: pauses=%d policy=%+v", fc.pauses, s.ChargedPolicy)
	}
}

func TestWatchAccountFailurePausesChargedTaskWithoutReusingOldPolicy(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	fc, p, s, _ := watchCompletedFixture("1")
	tor, w := fc.torrents[0], s.Tasks["1"]
	markChargedWatch(tor, w)
	tor.SizeCompleted, tor.State = 0, "downloading"
	w.Complete = false
	s.ChargedPolicy = &chargedBudgetReport{AllowCharged: true, Available: 32 * gib}
	p.accountErr = errors.New("temporary evidence unavailable")
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Apply: true, Pages: 1, Charged: chargedWatchPolicy()}, time.Now); err == nil {
		t.Fatal("account failure unexpectedly succeeded")
	}
	if fc.pauses != 1 || s.ChargedPolicy.Hold != "charged_account_unavailable" || s.ChargedPolicy.Available != 0 {
		t.Fatalf("missing account evidence reused old budget: pauses=%d policy=%+v", fc.pauses, s.ChargedPolicy)
	}
}

func TestWatchExpiredObservationBudgetStillHasBoundedChargedProtection(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	fc, p, s, _ := watchCompletedFixture("1")
	tor, w := fc.torrents[0], s.Tasks["1"]
	markChargedWatch(tor, w)
	tor.SizeCompleted, tor.State = 0, "downloading"
	w.Complete = false
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := observeWatch(ctx, fc, p, p, s, watchOptions{Apply: true, Pages: 1, Charged: chargedWatchPolicy()}, time.Now)
	if !errors.Is(err, context.Canceled) || fc.pauses != 1 || tor.State != "paused" {
		t.Fatalf("expired observation skipped charged protection: err=%v pauses=%d state=%s", err, fc.pauses, tor.State)
	}
}

type chargedContextWatchClient struct {
	*watchFakeClient
	ctx         context.Context
	bindings    []context.Context
	beforeFresh func()
	pauseErr    error
}

func (f *chargedContextWatchClient) SetContext(ctx context.Context) {
	f.ctx = ctx
	f.bindings = append(f.bindings, ctx)
}

func (f *chargedContextWatchClient) GetTorrentFresh(hash string) (*client.Torrent, error) {
	if f.beforeFresh != nil {
		before := f.beforeFresh
		f.beforeFresh = nil
		before()
	}
	if err := f.ctx.Err(); err != nil {
		return nil, err
	}
	return f.watchFakeClient.GetTorrentFresh(hash)
}

func (f *chargedContextWatchClient) PauseTorrents(hashes []string) error {
	if err := f.ctx.Err(); err != nil {
		return err
	}
	if f.pauseErr != nil {
		return f.pauseErr
	}
	return f.watchFakeClient.PauseTorrents(hashes)
}

func TestChargedWatchProtectionSurvivesCancellationDuringPauseAndRestoresClientContext(t *testing.T) {
	oldDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	defer func() { config.ConfigDir = oldDir }()
	for _, pauseFails := range []bool{false, true} {
		fc, _, s, _ := watchCompletedFixture("1")
		tor, w := fc.torrents[0], s.Tasks["1"]
		markChargedWatch(tor, w)
		tor.SizeCompleted, tor.State = 0, "downloading"
		w.Complete, w.ProtectionOK = false, true
		ctx, cancel := context.WithCancel(context.Background())
		cc := &chargedContextWatchClient{watchFakeClient: fc, ctx: ctx, beforeFresh: cancel}
		if pauseFails {
			cc.pauseErr = errors.New("client pause unavailable")
		}
		started := time.Now()
		guardChargedWatch(ctx, cc, nil, fc.torrents, map[string]*client.Torrent{"1": tor}, s, watchOptions{Apply: true, Charged: chargedWatchPolicy()})
		finished := time.Now()
		cancel()
		if len(cc.bindings) != 2 || cc.bindings[0] == ctx || cc.bindings[1] != ctx || cc.ctx != ctx {
			t.Fatalf("client context was not independently bound and restored: %v", cc.bindings)
		}
		deadline, ok := cc.bindings[0].Deadline()
		if !ok || deadline.Before(started.Add(20*time.Second)) || deadline.After(finished.Add(20*time.Second)) || !errors.Is(cc.bindings[0].Err(), context.Canceled) {
			t.Fatal("protection context was not bounded to 20 seconds and released")
		}
		if pauseFails {
			if fc.pauses != 0 || tor.State != "downloading" {
				t.Fatal("failed client pause was treated as successful")
			}
		} else if fc.pauses != 1 || tor.State != "paused" {
			t.Fatalf("observation cancellation interrupted protection: pauses=%d state=%s", fc.pauses, tor.State)
		}
	}
}

func TestChargedWatchRebindsContextOnlyForUnsafeAppliedIncompleteTasks(t *testing.T) {
	for _, mode := range []string{"observe", "safe", "complete"} {
		fc, p, s, _ := watchCompletedFixture("1")
		tor, w := fc.torrents[0], s.Tasks["1"]
		markChargedWatch(tor, w)
		w.ProtectionOK = true
		if mode != "complete" {
			tor.SizeCompleted, tor.State = 0, "downloading"
			w.Complete = false
		}
		p.account.Rank = "高级魔法少女"
		p.account.UploadedBytes = 0
		if mode == "safe" {
			p.account.UploadedBytes = 40 * 1024 * gib
		}
		ctx := context.Background()
		cc := &chargedContextWatchClient{watchFakeClient: fc, ctx: ctx}
		guardChargedWatch(ctx, cc, p.account, fc.torrents, map[string]*client.Torrent{"1": tor}, s, watchOptions{Apply: mode != "observe", Charged: chargedWatchPolicy()})
		if len(cc.bindings) != 0 || cc.ctx != ctx || fc.pauses != 0 {
			t.Fatalf("%s unnecessarily rebound client context or paused: bindings=%d pauses=%d", mode, len(cc.bindings), fc.pauses)
		}
	}
}

func TestWatchRestoresChargedClassificationFromBoundLiveTask(t *testing.T) {
	fc, p, s, _ := watchCompletedFixture("1")
	tor, w := fc.torrents[0], s.Tasks["1"]
	markChargedWatch(tor, w)
	w.Charged = false // Simulate an older/imported observation state.
	w.Fast = false
	tor.Tags = append(tor.Tags, chargedRetentionTag)
	p.account.Rank, p.account.UploadedBytes = "高级魔法少女", 40*1024*gib
	p.candidates[0].DownloadMultiplier = 1
	if err := observeWatch(context.Background(), fc, p, p, s, watchOptions{Pages: 1, Charged: chargedWatchPolicy()}, time.Now); err != nil {
		t.Fatal(err)
	}
	if !w.Charged || s.ChargedPolicy == nil || s.ChargedPolicy.Committed != tor.SizeTotal || !w.SiteSeeding {
		t.Fatalf("bound live charged task was treated as free: %+v policy=%+v", w, s.ChargedPolicy)
	}
}

func TestChargedWatchProtectionRequiresPersistedCommitment(t *testing.T) {
	tor, w := watchFixture("1")
	markChargedWatch(tor, w)
	if !protectedWatchTask(tor, w) {
		t.Fatal("valid charged task not recognized")
	}
	delete(tor.Meta, chargedRetentionSizeMeta)
	if protectedWatchTask(tor, w) {
		t.Fatal("charged task without full commitment treated as protected")
	}
}
