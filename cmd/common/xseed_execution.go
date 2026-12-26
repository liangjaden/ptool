package common

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/util/torrentutil"
)

type xseedPhaseLock struct {
	acquire func() error
	release func()
	held    bool
}

type XseedRequest struct {
	SkipConflict                         bool
	FastOnly                             bool
	PendingOnly                          bool
	TrustMatchingPieces                  bool
	Purpose, TargetSite                  string
	NoDownloadExpected, NoHRExpected     bool
	phases                               *xseedPhaseLock
	ClientName, SourceHash, ExpectedHash string
	Contents                             []byte
	Option                               *client.TorrentOption
	KeepPaused                           bool
	RecheckPending                       bool
	CheckWait                            time.Duration
}

type XseedResult struct {
	Isolated                                    bool
	RouteReason                                 string
	Conflict                                    bool
	NeedsCheck                                  bool
	LockWait                                    time.Duration
	Stage                                       string
	IncompleteStopped                           bool
	MatchedPieces                               bool
	Hash                                        string
	Existing, Added, Verified, Resumed, Pending bool
	Message                                     string
}

// WithXseedClientLock uses the same lock as brush and the seeding commands.
// Candidate discovery can happen outside it; content revalidation and all
// writes based on that revalidation must happen inside it.
func WithXseedClientLock(ctx context.Context, name string, action func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	lock, err := config.LockConfigDirFile(fmt.Sprintf(config.CLIENT_LOCK_FILE, name))
	if err != nil {
		return err
	}
	defer lock.Unlock()
	return action()
}

func AddXseedSafely(ctx context.Context, instance client.Client, request XseedRequest) (result XseedResult, err error) {
	if request.CheckWait > 0 {
		var waited time.Duration
		defer func() { result.LockWait = waited }()
		phase := &xseedPhaseLock{}
		phase.acquire = func() error {
			began := time.Now()
			defer func() { waited += time.Since(began) }()
			wait, cancel := context.WithTimeout(ctx, 30*time.Minute)
			defer cancel()
			lock, err := config.LockConfigDirFileContext(wait, fmt.Sprintf(config.CLIENT_LOCK_FILE, request.ClientName), 100*time.Millisecond)
			if err != nil {
				return err
			}
			phase.held = true
			phase.release = func() {
				if phase.held {
					lock.Unlock()
					phase.held = false
				}
			}
			return nil
		}
		if err := phase.acquire(); err != nil {
			return result, err
		}
		defer func() { phase.release() }()
		request.phases = phase
		return addXseedLocked(ctx, instance, request, 10, 200*time.Millisecond)
	}
	err = WithXseedClientLock(ctx, request.ClientName, func() error {
		var executionErr error
		result, executionErr = addXseedLocked(ctx, instance, request, 10, 200*time.Millisecond)
		return executionErr
	})
	return
}

func addXseedLocked(ctx context.Context, instance client.Client, request XseedRequest, attempts int, interval time.Duration) (result XseedResult, err error) {
	result.Stage = "metadata"
	metadata, err := torrentutil.ParseTorrent(request.Contents)
	if err != nil {
		return result, fmt.Errorf("parse xseed metadata: %w", err)
	}
	result.Hash = metadata.InfoHash
	if request.ExpectedHash != "" && request.ExpectedHash != metadata.InfoHash {
		return result, fmt.Errorf("downloaded xseed hash does not match the requested torrent")
	}
	if request.SourceHash == "" || request.SourceHash == metadata.InfoHash || metadata.Size <= 0 {
		return result, fmt.Errorf("invalid xseed source or metadata size")
	}
	result.Stage = "admission"
	if err := checkXseedAdmission(instance); err != nil {
		return result, err
	}
	result.Stage = "target-read"
	existing, err := client.ReadTorrentFresh(instance, metadata.InfoHash)
	if err != nil {
		return result, fmt.Errorf("check existing xseed: %w", err)
	}
	if request.PendingOnly && (existing == nil || existing.Category != "_iyuu" || !existing.HasTag(config.XSEED_TAG) || !existing.HasAnyTag("iyuu-managed,iyuu-20261223-200,iyuu-full-20261223") || !existing.HasTag(client.XseedPendingTag) || existing.Downloaded != 0 || (existing.LowLevelState != "stoppedUP" && existing.LowLevelState != "stoppedDL")) {
		return result, fmt.Errorf("pending reference changed; skipping")
	}
	if existing != nil {
		result.Existing = true
		if !request.RecheckPending || !existing.HasTag(client.XseedPendingTag) {
			result.Message = "already exists; its state was not changed"
			return result, nil
		}
	}
	result.Stage = "source-read"
	source, err := verifyXseedSource(instance, request.SourceHash, metadata)
	if err != nil {
		return result, err
	}
	if request.FastOnly || request.SkipConflict {
		result.RouteReason = "disabled"
		if request.TrustMatchingPieces {
			result.RouteReason = xseedPieceReason(instance, source, metadata)
			if request.SkipConflict && result.RouteReason == "digest-conflict" {
				result.Conflict = true
				return result, nil
			}
		}
	}
	if request.FastOnly && (existing != nil || result.RouteReason != "match") {
		result.NeedsCheck = true
		return result, nil
	}
	// A stopped, fully managed reference can use the same fast path only
	// after checking its own ordered files as well as the trusted source.
	pendingMatch := request.PendingOnly && request.TrustMatchingPieces && existing != nil &&
		managedStopped(existing, metadata.InfoHash, source.ContentPath) && existing.LowLevelState == "stoppedUP" &&
		existing.SavePath == source.SavePath && result.RouteReason == "match" && xseedPieceReason(instance, existing, metadata) == "match"
	result.Stage = "protect"
	// Only this source/reference pair is protected. On an ambiguous add, retain
	// this marker so brush cannot delete data before the new reference appears.
	sourceTag := client.XseedSourcePendingPrefix + metadata.InfoHash
	ownedSourceTag := !source.HasTag(sourceTag)
	if ownedSourceTag {
		if err := instance.AddTagsToTorrents([]string{source.InfoHash}, []string{sourceTag}); err != nil {
			return result, fmt.Errorf("protect xseed source: %w", err)
		}
	}
	result.Stage = "source-recheck"
	source, err = verifyXseedSource(instance, request.SourceHash, metadata)
	if err != nil {
		return result, err
	}
	// qB may acknowledge addTags before its next info snapshot includes the tag.
	for i := 0; ownedSourceTag && !source.HasTag(sourceTag) && i < 4 && interval > 0; i++ {
		if err := waitXseedPoll(ctx, interval); err != nil {
			return result, err
		}
		source, err = verifyXseedSource(instance, request.SourceHash, metadata)
		if err != nil {
			return result, err
		}
	}
	result.Stage = "tag-visibility"
	if !source.HasTag(sourceTag) {
		return result, fmt.Errorf("source protection was not confirmed; xseed was not submitted")
	}
	option := client.TorrentOption{}
	if request.Option != nil {
		option = *request.Option
		option.Tags = append([]string(nil), option.Tags...)
	}
	option.SavePath = source.SavePath
	if option.Category == "" {
		option.Category = source.Category
	}
	if !slices.Contains(option.Tags, client.XseedPendingTag) {
		option.Tags = append(option.Tags, client.XseedPendingTag)
	}
	if request.Purpose == "safe-cross-seed" {
		if request.TargetSite == "" || !slices.Contains(option.Tags, client.SafeCrossSeedTag) {
			return result, fmt.Errorf("safe cross-seed requires a target site and explicit purpose tag")
		}
	}
	option.Pause = true
	if existing == nil && request.TrustMatchingPieces {
		result.RouteReason = xseedPieceReason(instance, source, metadata)
		option.SkipChecking = result.RouteReason == "match"
	} else {
		option.SkipChecking = false
	}
	if request.FastOnly && !option.SkipChecking {
		if ownedSourceTag {
			if err := instance.RemoveTagsFromTorrents([]string{source.InfoHash}, []string{sourceTag}); err != nil {
				return result, err
			}
		}
		result.NeedsCheck = true
		return result, nil
	}
	result.MatchedPieces = option.SkipChecking || pendingMatch
	option.Resume = false
	if err := ctx.Err(); err != nil {
		return result, err
	}
	result.Stage = "submit"
	result.Pending = true
	// On every unresolved outcome, ask the client to stop the new hash. This
	// also covers a lost add response or an adapter that starts after recheck.
	defer func() {
		if result.Pending && !result.Isolated && !result.Resumed && (request.phases == nil || request.phases.held) {
			if pauseErr := instance.PauseTorrents([]string{metadata.InfoHash}); pauseErr != nil {
				err = errors.Join(err, fmt.Errorf("final xseed pause is unconfirmed; inspect the client: %w", pauseErr))
			}
		}
	}()
	if existing == nil {
		if err := instance.AddTorrent(request.Contents, &option, nil); err != nil {
			return result, fmt.Errorf("xseed add outcome may be unknown; source remains protected: %w", err)
		}
	}
	// Even adapters which do not honour paused-on-add must be stopped before
	// rechecking. Never resume on an ambiguous pause or recheck response.
	if err := instance.PauseTorrents([]string{metadata.InfoHash}); err != nil {
		return result, fmt.Errorf("xseed submitted, but pause is unconfirmed; inspect it and retain source protection: %w", err)
	}
	added, err := waitXseedVisible(ctx, instance, metadata.InfoHash, attempts, interval)
	if err != nil {
		return result, err
	}
	result.Added = true
	if !added.HasTag(client.XseedPendingTag) || added.ContentPath == "" || added.ContentPath != source.ContentPath ||
		request.NoDownloadExpected && added.Downloaded != 0 {
		return result, fmt.Errorf("xseed reference protection or shared path is unconfirmed; keep it paused and inspect source marker %s", sourceTag)
	}
	// A protected, visible reference now keeps shared files alive through the
	// public cross-seed-aware deletion helper, even if the original is reclaimed.
	if ownedSourceTag {
		if err := instance.RemoveTagsFromTorrents([]string{source.InfoHash}, []string{sourceTag}); err != nil {
			return result, fmt.Errorf("xseed is paused; could not release temporary source protection: %w", err)
		}
	}
	if !result.MatchedPieces {
		if err := instance.RecheckTorrents([]string{metadata.InfoHash}); err != nil {
			return result, fmt.Errorf("xseed remains paused and protected; hash recheck failed: %w", err)
		}
	}
	// The paused task and its pending tag are visible. Only read while unlocked.
	phases := request.phases
	if phases != nil && !result.MatchedPieces {
		phases.release()
	}
	if result.MatchedPieces && interval > 0 {
		attempts = max(attempts, 50)
	}
	if !result.MatchedPieces && request.CheckWait > 0 && interval > 0 {
		attempts = max(attempts, int(request.CheckWait/interval)+1)
	}
	result.Stage = "observe"
	deadline := time.Now().Add(request.CheckWait)
	seenHashCheck := false
	var last *client.Torrent
	for attempt := 0; attempt < attempts; attempt++ {
		current, err := ObserveXseed(ctx, instance, metadata.InfoHash, interval)
		last = current
		if err != nil {
			if observationTimeout(err) && ctx.Err() == nil && (request.PendingOnly || request.Option != nil && request.Option.Category == "_iyuu") {
				fresh, e := client.ReadTorrentFresh(instance, metadata.InfoHash)
				if e == nil && managedStopped(fresh, metadata.InfoHash, source.ContentPath) && fresh.SavePath == source.SavePath {
					result.Isolated = true
					result.Message = "paused target isolated after read timeout"
					return result, nil
				}
			}
			return result, fmt.Errorf("xseed verification is unknown; keep it paused: %w", err)
		}
		if current == nil {
			return result, fmt.Errorf("new xseed disappeared during verification; do not resume")
		}
		if (request.PendingOnly || request.Option != nil && request.Option.Category == "_iyuu") && current.Downloaded != 0 || current.InfoHash != metadata.InfoHash || current.ContentPath != source.ContentPath || !current.HasTag(client.XseedPendingTag) {
			return result, fmt.Errorf("xseed identity, path, or protection changed during verification; do not resume")
		}
		// checkingResumeData and generic/queued checking are not proof that a
		// payload hash pass ran. Currently only qB's explicit active hash-check
		// states provide that evidence through the shared Client interface.
		if current.State == "checking" && (current.LowLevelState == "checkingUP" || current.LowLevelState == "checkingDL") {
			seenHashCheck = true
		}
		stopped := current.State == "paused" || current.State == "completed"
		if !result.MatchedPieces && !seenHashCheck && stopped && attempt >= 9 {
			break
		}
		if (seenHashCheck && stopped) || (result.MatchedPieces && current.State == "completed" && current.IsFullComplete()) {
			if phases != nil && !phases.held {
				if err := phases.acquire(); err != nil {
					return result, err
				}
				// Discard the unlocked observation and re-read both identities under the lock.
				if err := checkXseedAdmission(instance); err != nil {
					return result, err
				}
				attempts++
				continue
			}
			if request.PendingOnly && (!managedStopped(current, metadata.InfoHash, source.ContentPath) || current.SavePath != source.SavePath) {
				return result, fmt.Errorf("managed pending state changed")
			}
			if !current.IsFullComplete() || current.SizeTotal != metadata.Size || current.Size != metadata.Size {
				result.IncompleteStopped = seenHashCheck && current.State == "paused" && current.Downloaded == 0 && (current.LowLevelState == "stoppedDL" || current.LowLevelState == "pausedDL")
				result.Message = "hash check did not verify all payload bytes; kept paused with " + client.XseedPendingTag
				return result, nil
			}
			// Reconfirm that the source still exists and represents the same fully
			// downloaded files before honouring the user's request to start.
			verifiedSource, err := verifyXseedSource(instance, request.SourceHash, metadata)
			if err != nil {
				return result, fmt.Errorf("xseed verified but source changed; kept paused: %w", err)
			}
			if verifiedSource.ContentPath != source.ContentPath || verifiedSource.SavePath != source.SavePath {
				return result, fmt.Errorf("xseed verified but source path changed; kept paused")
			}
			if result.MatchedPieces && (current.SavePath != source.SavePath || xseedPieceReason(instance, verifiedSource, metadata) != "match") {
				return result, fmt.Errorf("source pieces or destination path changed")
			}
			if pendingMatch && xseedPieceReason(instance, current, metadata) != "match" {
				return result, fmt.Errorf("pending target layout changed")
			}
			result.Stage = "resume"
			result.Verified = true
			if !request.KeepPaused {
				if err := instance.ResumeTorrents([]string{metadata.InfoHash}); err != nil {
					return result, fmt.Errorf("xseed verified but resume outcome is unknown: %w", err)
				}
				result.Resumed = true
			}
			if err := instance.RemoveTagsFromTorrents([]string{metadata.InfoHash}, []string{client.XseedPendingTag}); err != nil {
				return result, fmt.Errorf("xseed verified; pending protection could not be cleared: %w", err)
			}
			result.Pending = false
			result.Message = "payload hash check completed and all files are complete"
			if result.MatchedPieces {
				result.Message = "matched source piece hashes and file layout; no payload recheck"
			}
			return result, nil
		}
		if !result.MatchedPieces && request.CheckWait > 0 && time.Now().After(deadline) && !(seenHashCheck && current.State == "checking" && time.Since(deadline) < time.Hour) {
			break
		}
		if attempt+1 < attempts {
			if err := waitXseedPoll(ctx, observationInterval(interval, attempt, seenHashCheck && !stopped)); err != nil {
				return result, err
			}
		}
	}
	if managedStopped(last, metadata.InfoHash, source.ContentPath) && last.SavePath == source.SavePath && (request.PendingOnly || request.Option != nil && request.Option.Category == "_iyuu") {
		result.Isolated = true
	}
	// A fast check can finish between observations. A completed bit alone is
	// insufficient evidence, so retain the paused reference for manual review.
	result.Message = "hash-check completion was not proven; kept paused with " + client.XseedPendingTag + "; repeat with --check to retry verification, or inspect the client's completed hash check before manually resuming"
	return result, nil
}

func verifyXseedSource(instance client.Client, hash string, metadata *torrentutil.TorrentMeta) (*client.Torrent, error) {
	source, err := client.ReadTorrentFresh(instance, hash)
	if err != nil {
		return nil, fmt.Errorf("refresh xseed source: %w", err)
	}
	if source == nil || source.InfoHash != hash || source.State != "seeding" || !source.IsFullComplete() || source.HasTag(config.NOXSEED_TAG) || source.SavePath == "" || source.ContentPath == "" {
		return nil, fmt.Errorf("xseed source is missing, incomplete, stopped, excluded, or has an unknown path")
	}
	files, err := xseedContents(instance, hash)
	if err != nil {
		return nil, fmt.Errorf("refresh source contents: %w", err)
	}
	for _, file := range files {
		if file == nil || file.Ignored || !file.Complete {
			return nil, fmt.Errorf("source files are not fully downloaded")
		}
	}
	if metadata.XseedCheckWithClientTorrent(files) < 0 {
		return nil, fmt.Errorf("xseed source file names or sizes changed")
	}
	return source, nil
}

func waitXseedVisible(ctx context.Context, instance client.Client, hash string, attempts int, interval time.Duration) (*client.Torrent, error) {
	for attempt := 0; attempt < attempts; attempt++ {
		current, err := client.ReadTorrentFresh(instance, hash)
		if err != nil {
			return nil, fmt.Errorf("xseed visibility is unknown; source remains protected: %w", err)
		}
		if current != nil {
			if current.InfoHash != hash {
				return nil, fmt.Errorf("xseed visibility returned wrong identity")
			}
			return current, nil
		}
		if attempt+1 < attempts {
			if err := waitXseedPoll(ctx, interval); err != nil {
				return nil, err
			}
		}
	}
	return nil, fmt.Errorf("xseed did not become visible; keep source protection and inspect client before retrying")
}

func waitXseedPoll(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Trust only a complete v1 source with the same ordered files and every piece digest.
// This does not detect local changes since the source was last verified.
func xseedPieceReason(instance client.Client, src *client.Torrent, dst *torrentutil.TorrentMeta) string {
	if src.Size != dst.Size || src.SizeTotal != dst.Size || !src.IsFullComplete() || dst.Size <= 0 {
		return "size"
	}
	data, err := instance.ExportTorrentFile(src.InfoHash)
	if err != nil {
		return "export-unavailable"
	}
	original, err := torrentutil.ParseTorrent(data)
	if err != nil || original.InfoHash != src.InfoHash || original.Size != dst.Size {
		return "invalid-export"
	}
	a, b := original.Info, dst.Info
	if a.PieceLength <= 0 || b.PieceLength <= 0 {
		return "invalid-pieces"
	}
	if a.PieceLength != b.PieceLength {
		return "piece-length"
	}
	if len(a.Pieces)%20 != 0 || int64(len(a.Pieces)/20) != 1+(dst.Size-1)/a.PieceLength || len(a.Pieces) != len(b.Pieces) {
		return "invalid-pieces"
	}
	if a.Name != b.Name || a.Length != b.Length || !reflect.DeepEqual(a.Files, b.Files) || original.ContentPath != dst.ContentPath {
		return "layout"
	}
	files, err := xseedContents(instance, src.InfoHash)
	if err != nil {
		return "files-unavailable"
	}
	if len(files) != len(dst.Files) {
		return "file-count"
	}
	for i, f := range files {
		path := dst.Files[i].Path
		if dst.RootDir != "" {
			path = dst.RootDir + "/" + path
		}
		if f == nil || f.Path != path || f.Size != dst.Files[i].Size || !f.Complete || f.Ignored {
			return "client-layout"
		}
	}
	if !bytes.Equal(a.Pieces, b.Pieces) {
		return "digest-conflict"
	}
	return "match"
}

func checkXseedAdmission(instance client.Client) error {
	if lightweight, ok := instance.(interface{ XseedNoAdd() (bool, error) }); ok {
		blocked, err := lightweight.XseedNoAdd()
		if err != nil {
			return fmt.Errorf("check xseed admission: %w", err)
		}
		if blocked {
			return fmt.Errorf("client does not permit adding xseed torrents")
		}
		return nil
	}
	instance.PurgeCache()
	status, err := instance.GetStatus()
	if err != nil {
		return fmt.Errorf("read xseed client status: %w", err)
	}
	if status == nil || status.NoAdd {
		return fmt.Errorf("client does not permit adding xseed torrents")
	}
	return nil
}

func xseedContents(instance client.Client, hash string) ([]*client.TorrentContentFile, error) {
	if c, ok := instance.(interface {
		XseedContents(string) ([]*client.TorrentContentFile, error)
	}); ok {
		return c.XseedContents(hash)
	}
	return instance.GetTorrentContents(hash)
}
