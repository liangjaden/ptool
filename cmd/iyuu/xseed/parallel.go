package xseed

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util/torrentutil"
)

var missingStatus = regexp.MustCompile(`(?i)\bstatus[= ]404\b`)

func failureKind(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, site.ErrTorrentGone) {
		return "gone"
	}
	if errors.Is(err, site.ErrTorrentPermission) {
		return "permission"
	}
	if hold, ok := err.(*site.AudiencesCooldown); ok && hold.Reason == "authorization" {
		return "auth"
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"status=403", "status 403", "status=401", "status 401", "unauthorized", "not logged in", "cookie expired", "login required", "invalid api key", "invalid apikey", "token expired", "未登录", "登录已过期"} {
		if strings.Contains(msg, marker) {
			return "auth"
		}
	}
	if missingStatus.MatchString(msg) {
		return "missing"
	}
	return "retry"
}
func missingKey(t *iyuu.Torrent) string {
	return fmt.Sprintf("missing404:%d:%d:%s", t.Sid, t.Tid, t.InfoHash)
}

type fetched struct {
	name    string
	row     *iyuu.Torrent
	data    []byte
	failure string
	meta    *torrentutil.TorrentMeta
	reason  string
	until   int64
	stop    bool
}

func fetchQueue(ctx context.Context, name string, rows []*iyuu.Torrent, fetch func(string) ([]byte, error), slots chan struct{}, out chan<- fetched) {
	var fails int64
	for _, r := range rows {
		if ctx.Err() != nil || (maxConsecutiveFail >= 0 && fails >= maxConsecutiveFail) {
			return
		}
		if slowMode {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
		select {
		case <-ctx.Done():
			return
		case slots <- struct{}{}:
		}
		data, err := fetch(fmt.Sprint(r.Tid))
		<-slots
		kind := failureKind(err)
		var meta *torrentutil.TorrentMeta
		if err == nil {
			meta, err = torrentutil.ParseTorrent(data)
			if err != nil || !meta.IsPrivate() || meta.InfoHash != r.InfoHash {
				kind = "invalid"
				meta = nil
				data = nil
			}
		}
		f := fetched{name: name, row: r, data: data, failure: kind, meta: meta}
		if kind == "retry" || kind == "invalid" {
			fails++
			if kind == "invalid" {
				f.reason = "invalid-metadata"
			} else {
				f.reason, f.until, f.stop = retryDetail(err)
			}
			f.stop = f.stop || (maxConsecutiveFail >= 0 && fails >= maxConsecutiveFail)
		} else {
			fails = 0
		}
		select {
		case <-ctx.Done():
			return
		case out <- f:
		}
		if kind == "auth" || f.stop {
			return
		}
	}
}

func applyQueues(parent context.Context, name string, ci client.Client, queues map[string][]*iyuu.Torrent, fixed []string) error {
	if maxXseedTorrents == 0 {
		return nil
	}
	db := iyuu.Db()
	// Both lanes may persist a confirmed mismatch while the dispatcher writes 404s.
	var writes sync.Mutex
	now := strconv.FormatInt(time.Now().Unix(), 10)
	if err := db.Where("key LIKE ? AND value <= ?", "missing404:%", now).Delete(&iyuu.Meta{}).Error; err != nil {
		return err
	}
	var keys []string
	if err := db.Model(&iyuu.Meta{}).Where("key LIKE ?", "missing404:%").Pluck("key", &keys).Error; err != nil {
		return err
	}
	missing := map[string]bool{}
	for _, k := range keys {
		missing[k] = true
	}
	held, err := loadMismatches(db, name)
	if err != nil {
		return err
	}
	states := map[string]*checkpoint{}
	remaining := map[string]int{}
	instances := map[string]site.Site{}
	for dest, rows := range queues {
		keep := rows[:0]
		skipped := 0
		for _, r := range rows {
			suppressed, suppressErr := iyuu.BindingSuppressed(name, dest, r.InfoHash, time.Now().Unix())
			if suppressErr != nil {
				return suppressErr
			}
			if suppressed {
				skipped++
				continue
			}
			if _, ok := held[mismatchKey(name, r.TargetInfoHash, r.InfoHash)]; ok {
				skipped++
				continue
			}
			if !missing[missingKey(r)] {
				keep = append(keep, r)
			}
		}
		state, e := loadCheckpoint(db, checkpointKey(name, dest))
		if e != nil {
			return e
		}
		states[dest] = state
		queues[dest] = state.ready(keep, time.Now().Unix())
		remaining[dest] = len(queues[dest])
		if state.Until > time.Now().Unix() {
			remaining[dest] = len(keep) - len(state.Later)
		}
		if siteBatch > 0 && len(queues[dest]) > siteBatch {
			queues[dest] = queues[dest][:siteBatch]
		}
		fmt.Printf("Queue %s candidates=%d cached404=%d held=%d\n", dest, len(keep), len(rows)-len(keep)-skipped, skipped)
		fmt.Printf("Ready %s count=%d deferred=%d\n", dest, len(queues[dest]), len(state.Later))
		if len(queues[dest]) == 0 {
			continue
		}
		inst, err := site.CreateSite(dest)
		if err != nil {
			return fmt.Errorf("cannot initialize site %s", dest)
		}
		instances[dest] = inst
	}
	fetchCtx, cancel := context.WithCancel(parent)
	defer cancel()
	slots := make(chan struct{}, 4)
	out := make(chan fetched)
	var wg sync.WaitGroup
	for dest, inst := range instances {
		wg.Add(1)
		go func(dest string, inst site.Site) {
			defer wg.Done()
			fetchQueue(fetchCtx, dest, queues[dest], func(id string) ([]byte, error) { b, _, err := inst.DownloadTorrentById(id); return b, err }, slots, out)
		}(dest, inst)
	}
	go func() { wg.Wait(); close(out) }()
	var verified, failures atomic.Int64
	ctx, stop := context.WithCancelCause(fetchCtx)
	defer stop(nil)
	split := checkWait > 0 && trustMatchingPieces && maxXseedTorrents < 0 && ci.GetClientConfig().Type == "qbittorrent"
	type work struct {
		dest string
		req  common.XseedRequest
	}
	apply := func(c client.Client, w work) (bool, error) {
		start := time.Now()
		lane := "full"
		if w.req.FastOnly {
			lane = "fast"
		} else if !split {
			lane = "serial"
		}
		ex, err := routeWithRetry(ctx, w.dest, func() (common.XseedResult, error) { return common.AddXseedSafely(ctx, c, w.req) })
		if err == nil && (ex.Conflict || ex.IncompleteStopped) {
			writes.Lock()
			e := saveMismatch(db, name, w.req.SourceHash, w.req.ExpectedHash, ex)
			writes.Unlock()
			if e != nil {
				return false, e
			}
			if ex.Conflict {
				fmt.Printf("DigestConflict %s held\n", w.dest)
				return false, nil
			}
		}
		if err != nil {
			stage := ex.Stage
			if stage == "" {
				stage = "lock"
			}
			if ex.Pending || strings.Contains(err.Error(), "client does not permit") {
				fmt.Printf("BatchHold %s stage=%s lane=%s\n", w.dest, stage, lane)
				return false, err
			}
			failures.Add(1)
			fmt.Printf("ApplyFailed %s stage=%s lane=%s wait=%s\n", w.dest, stage, lane, ex.LockWait.Round(time.Millisecond))
			return false, nil
		}
		if ex.NeedsCheck {
			fmt.Printf("FullReason %s reason=%s\n", w.dest, ex.RouteReason)
			return true, nil
		}
		if ex.Isolated {
			fmt.Printf("Isolated %s lane=%s\n", w.dest, lane)
			return false, nil
		}
		if ex.Pending {
			if !ex.IncompleteStopped {
				fmt.Printf("BatchHold %s stage=observe lane=%s\n", w.dest, lane)
				return false, fmt.Errorf("pending verification at %s", w.dest)
			}
			fmt.Printf("Incomplete %s held paused\n", w.dest)
		}
		if !ex.Verified {
			return false, nil
		}
		source, sourceErr := client.ReadTorrentFresh(c, w.req.SourceHash)
		if sourceErr != nil || source == nil {
			if sourceErr == nil {
				sourceErr = fmt.Errorf("source task disappeared")
			}
			return false, fmt.Errorf("record verified IYUU binding source: %w", sourceErr)
		}
		if bindingErr := recordVerifiedBinding(ctx, name, w.dest, ex, source); bindingErr != nil {
			return false, bindingErr
		}
		if ex.Resumed {
			fresh, e := common.ObserveXseed(ctx, c, ex.Hash, 200*time.Millisecond)
			if e != nil || fresh == nil || fresh.Downloaded > 0 || !fresh.IsFullComplete() || fresh.State == "downloading" {
				return false, fmt.Errorf("unexpected resumed xseed state for %s", w.dest)
			}
		}
		fmt.Printf("Verified %s count=%d resumed=%t matchedPieces=%t elapsed=%s wait=%s\n", w.dest, verified.Add(1), ex.Resumed, ex.MatchedPieces, time.Since(start).Round(time.Millisecond), ex.LockWait.Round(time.Millisecond))
		return false, nil
	}
	// The second adapter owns its HTTP session and caches. Both adapters
	// acquire the same client flock for each mutation and final revalidation.
	var full chan work
	var worker sync.WaitGroup
	if split {
		cfg := ci.GetClientConfig()
		reg, err := client.Find(cfg.Type)
		if err != nil {
			return err
		}
		second, err := reg.Creator(name, cfg, config.Get())
		if err != nil {
			return err
		}
		if contextual, ok := second.(interface{ SetContext(context.Context) }); ok {
			contextual.SetContext(ctx)
		}
		defer second.Close()
		full = make(chan work, 32)
		worker.Add(1)
		go func(jobs <-chan work) {
			defer worker.Done()
			for w := range jobs {
				if ctx.Err() != nil {
					return
				}
				guard, e := config.LockConfigDirFile("iyuu-check-" + name + ".lock")
				if errors.Is(e, config.ErrLockBusy) {
					fmt.Printf("FullDeferred %s\n", w.dest)
					continue
				}
				if e == nil {
					_, e = apply(second, w)
					guard.Unlock()
				}
				if e != nil {
					stop(e)
					return
				}
			}
		}(full)
		defer func() {
			if full != nil {
				stop(nil)
				close(full)
				worker.Wait()
			}
		}()
	}

	for f := range out {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		r := f.row
		state := states[f.name]
		remaining[f.name]--
		if state.record(f, time.Now().Unix()) {
			writes.Lock()
			e := state.save(db, checkpointKey(name, f.name))
			writes.Unlock()
			if e != nil {
				return e
			}
		}
		if f.stop {
			fmt.Printf("Cooldown %s reason=%s until=%d level=%d\n", f.name, f.reason, state.Until, state.Level)
		}
		switch f.failure {
		case "gone", "permission":
			fmt.Printf("TargetSkip %s reason=%s\n", f.name, f.failure)
			continue
		case "invalid":
			fmt.Printf("Rejected %s\n", f.name)
			continue
		case "auth":
			delete(states, f.name)
			fmt.Printf("AuthHold %s\n", f.name)
			continue
		case "missing":
			writes.Lock()
			e := db.Save(&iyuu.Meta{Key: missingKey(r), Value: strconv.FormatInt(time.Now().Add(14*24*time.Hour).Unix(), 10)}).Error
			writes.Unlock()
			if err := e; err != nil {
				return err
			}
			fmt.Printf("Missing404 %s\n", f.name)
			continue
		case "retry":
			fmt.Printf("FetchFailed %s reason=%s\n", f.name, f.reason)
			continue
		}

		meta := f.meta
		files, err := ci.GetTorrentContents(r.TargetInfoHash)
		if err != nil {
			fmt.Printf("ApplyFailed %s stage=files-read\n", f.name)
			failures.Add(1)
			continue
		}
		if meta.XseedCheckWithClientTorrent(files) < 0 {
			state.Later[targetID(r)] = time.Now().Unix() + 86400
			writes.Lock()
			e := state.save(db, checkpointKey(name, f.name))
			writes.Unlock()
			if e != nil {
				return e
			}
			fmt.Printf("Mismatch %s\n", f.name)
			continue
		}
		tags := append([]string{config.XSEED_TAG, client.SafeCrossSeedTag, client.GenerateTorrentTagFromSite(f.name), config.PRIVATE_TAG}, fixed...)
		w := work{f.name, common.XseedRequest{FastOnly: split, SkipConflict: split, ClientName: name, SourceHash: r.TargetInfoHash, ExpectedHash: r.InfoHash, Purpose: "safe-cross-seed", TargetSite: f.name, NoDownloadExpected: true, NoHRExpected: true, Contents: f.data, KeepPaused: addPaused, CheckWait: checkWait, TrustMatchingPieces: trustMatchingPieces, Option: &client.TorrentOption{Category: addCategory, Tags: tags}}}
		needs, err := apply(ci, w)
		if err != nil {
			return err
		}
		if needs {
			w.req.FastOnly = false
			select {
			case full <- w:
				fmt.Printf("QueuedFull %s depth=%d\n", f.name, len(full))
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		if maxXseedTorrents >= 0 && verified.Load() >= maxXseedTorrents {
			break
		}
	}
	if full != nil {
		close(full)
		worker.Wait()
		full = nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	for dest, state := range states {
		state.report(dest, remaining[dest])
	}
	if failures.Load() > 0 {
		fmt.Printf("PrewriteDeferred count=%d\n", failures.Load())
	}
	return parent.Err()
}
