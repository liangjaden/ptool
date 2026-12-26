package brush

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	log "github.com/sirupsen/logrus"
)

type qingwaBrushController struct {
	ctx      context.Context
	ci       client.Client
	si       site.Site
	source   site.QingwaRetentionSource
	preview  bool
	account  string
	decision *site.QingwaRetentionDecision
	snapshot *site.QingwaRetentionSnapshot
	pending  int64
}

func prepareQingwaBrush(ctx context.Context, ci client.Client, si site.Site, preview bool) (*qingwaBrushController, error) {
	if !site.QingwaRetentionEnabled(si.GetSiteConfig()) {
		return nil, nil
	}
	source, ok := si.(site.QingwaRetentionSource)
	if !ok {
		return nil, fmt.Errorf("Qingwa retention account evidence is unsupported")
	}
	c := &qingwaBrushController{ctx: ctx, ci: ci, si: si, source: source, preview: preview}
	if contextual, ok := si.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(ctx)
	}
	if err := c.refresh(); err != nil {
		return nil, err
	}
	log.Printf("Qingwa 传火蛙: ratio=[%.3f,%.3f], projected=%.3f, stop=%.2f, restart=%.2f; 妙蛙花 gaps: days=%d, counted-download=%s, seeding-points=%.1f (must exceed 640000); %s",
		c.decision.RatioLower, c.decision.RatioUpper, c.decision.ProjectedRatio, c.decision.StopRatio, site.QingwaRetentionRestartRatio,
		c.decision.DaysRemaining, util.BytesSize(float64(c.decision.DownloadRemaining)), c.decision.PointsRemaining, c.decision.Reason)
	if !c.decision.AllowBrush {
		return c, c.hold()
	}
	if err := c.resumeHeld(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *qingwaBrushController) refresh() error {
	if err := c.ctx.Err(); err != nil {
		return err
	}
	s, err := c.source.GetQingwaRetentionSnapshot()
	if err != nil || s == nil {
		return fmt.Errorf("Qingwa retention account evidence unavailable; ordinary brushing stays on hold")
	}
	if c.account != "" && s.AccountFingerprint != c.account {
		return fmt.Errorf("Qingwa account changed; stop this brush cycle")
	}
	c.ci.PurgeCache()
	torrents, err := c.ci.GetTorrents("", "", true)
	if err != nil {
		return fmt.Errorf("cannot read all client tasks for Qingwa download commitments")
	}
	pending, err := qingwaPendingDownloads(torrents, c.si.GetName(), c.si.GetSiteConfig())
	if err != nil {
		return err
	}
	if config.ConfigDir == "" {
		return fmt.Errorf("Qingwa retention requires a persistent config directory")
	}
	// Validate before deriving any filesystem path from provider data.
	if _, err = site.EvaluateQingwaRetention(s, site.QingwaRetentionState{}, pending, util.Now()); err != nil {
		return err
	}
	dir := filepath.Join(config.ConfigDir, "qingwa-retention")
	path := filepath.Join(dir, s.AccountFingerprint+".json")
	if !c.preview {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return fmt.Errorf("cannot create Qingwa retention state directory")
		}
		lock := flock.New(path + ".lock")
		ok, err := lock.TryLock()
		if err != nil || !ok {
			return fmt.Errorf("Qingwa account retention state is busy")
		}
		defer lock.Unlock()
	}
	state, err := readQingwaRetentionState(path)
	if err != nil {
		return err
	}
	d, err := site.EvaluateQingwaRetention(s, state, pending, util.Now())
	if err != nil {
		return err
	}
	if !c.preview {
		if err := writeQingwaRetentionState(path, d.State); err != nil {
			return err
		}
	}
	c.account, c.decision, c.snapshot, c.pending = s.AccountFingerprint, d, s, pending
	return c.ctx.Err()
}

func qingwaPendingDownloads(torrents []*client.Torrent, name string, cfg *config.SiteConfigStruct) (int64, error) {
	var pending int64
	for _, t := range torrents {
		if t == nil {
			continue
		}
		// Count every category, including untagged user jobs on this tracker.
		if t.GetSiteFromTag() != name && !qingwaTrackerMatches(t, cfg) {
			continue
		}
		if t.Size <= 0 || t.SizeTotal < t.Size || t.SizeCompleted < 0 || t.SizeCompleted > t.Size {
			return 0, fmt.Errorf("Qingwa task download commitment is unavailable")
		}
		if !addBrushSize(&pending, t.Size-t.SizeCompleted) {
			return 0, fmt.Errorf("Qingwa pending download size exceeds supported limits")
		}
	}
	return pending, nil
}

func qingwaTrackerMatches(t *client.Torrent, cfg *config.SiteConfigStruct) bool {
	u, err := url.Parse(cfg.Url)
	if err != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	host = strings.TrimPrefix(host, "www.")
	for _, domain := range []string{t.TrackerDomain, t.TrackerBaseDomain, util.GetUrlDomain(t.Tracker)} {
		domain = strings.ToLower(strings.TrimSuffix(domain, "."))
		if host != "" && (domain == host || strings.HasSuffix(domain, "."+host)) {
			return true
		}
	}
	return false
}

func readQingwaRetentionState(path string) (site.QingwaRetentionState, error) {
	var s site.QingwaRetentionState
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return s, fmt.Errorf("invalid Qingwa retention state file")
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &s) != nil || s.Version != 1 || s.Account == "" || s.Holding && !s.Retained {
		return s, fmt.Errorf("cannot read valid Qingwa retention state")
	}
	return s, nil
}

func writeQingwaRetentionState(path string, s site.QingwaRetentionState) error {
	return writeQingwaJSON(path, s)
}

func writeQingwaJSON(path string, s any) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".qingwa-*")
	if err != nil {
		return fmt.Errorf("cannot stage Qingwa retention state")
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = f.Chmod(0600); err == nil {
		err = json.NewEncoder(f).Encode(s)
	}
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = f.Close()
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		return fmt.Errorf("cannot persist Qingwa retention state")
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("cannot sync Qingwa retention state directory")
	}
	defer dir.Close()
	return dir.Sync()
}

// Ignore only our own hold marker when checking eligibility. Every other
// protection and every manual category/site change remains authoritative.
func (c *qingwaBrushController) managed(t *client.Torrent) bool {
	if t == nil || (t.Category != config.BRUSH_CAT && (t.Category != client.QingwaProgressCategory || !t.HasTag(client.QingwaProgressTag))) || t.GetSiteFromTag() != c.si.GetName() {
		return false
	}
	if len(util.Filter(t.Tags, func(tag string) bool { return strings.HasPrefix(tag, "site:") })) != 1 {
		return false
	}
	copy := *t
	copy.Tags = util.Filter(t.Tags, func(tag string) bool {
		return tag != client.QingwaRatioHoldTag && tag != client.QingwaProgressTag && tag != client.QingwaDeferredTag
	})
	return !strategy.IsBrushProtected(&copy)
}

// qBittorrent maps stopped uploads to completed and stopped downloads to paused.
func qingwaTaskStopped(t *client.Torrent) bool {
	return t != nil && (t.State == "paused" || t.State == "completed")
}

func (c *qingwaBrushController) hold() error {
	return c.holdMatching(nil)
}

func (c *qingwaBrushController) holdMatching(matches func(*client.Torrent) bool) error {
	if c.preview {
		return nil
	}
	c.ci.PurgeCache()
	torrents, err := c.ci.GetTorrents("", "", true)
	if err != nil {
		return fmt.Errorf("cannot read Qingwa stop targets")
	}
	for _, planned := range torrents {
		if !c.managed(planned) || qingwaTaskStopped(planned) || matches != nil && !matches(planned) {
			continue
		}
		if err := c.ctx.Err(); err != nil {
			return err
		}
		fresh, err := client.ReadTorrentFresh(c.ci, planned.InfoHash)
		if err != nil {
			return fmt.Errorf("cannot recheck Qingwa stop target")
		}
		if !c.managed(fresh) || qingwaTaskStopped(fresh) || matches != nil && !matches(fresh) {
			continue
		}
		if err = c.ci.AddTagsToTorrents([]string{fresh.InfoHash}, []string{client.QingwaRatioHoldTag}); err != nil {
			return err
		}
		// Recheck late category/protection changes after tagging, before pausing.
		fresh, err = client.ReadTorrentFresh(c.ci, planned.InfoHash)
		if err != nil {
			return fmt.Errorf("cannot verify Qingwa stop provenance")
		}
		if !c.managed(fresh) || matches != nil && !matches(fresh) {
			continue
		}
		if err = c.ci.PauseTorrents([]string{fresh.InfoHash}); err != nil {
			return err
		}
		if err = c.confirmState(fresh.InfoHash, true); err != nil {
			return err
		}
	}
	return nil
}

func (c *qingwaBrushController) confirmState(hash string, paused bool) error {
	for attempt := 0; attempt < 3; attempt++ {
		t, err := client.ReadTorrentFresh(c.ci, hash)
		if err == nil && t != nil && t.InfoHash == hash && (paused && qingwaTaskStopped(t) || !paused && (t.State == "seeding" || t.State == "downloading")) {
			return nil
		}
		if attempt < 2 {
			select {
			case <-c.ctx.Done():
				return c.ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return fmt.Errorf("Qingwa pause/resume remains unconfirmed; stop this cycle")
}

func (c *qingwaBrushController) resumeHeld() error {
	if c.preview {
		return nil
	}
	c.ci.PurgeCache()
	torrents, err := c.ci.GetTorrents("", "", true)
	if err != nil {
		return fmt.Errorf("cannot read Qingwa held tasks")
	}
	for _, planned := range torrents {
		if !c.managed(planned) || !planned.HasTag(client.QingwaRatioHoldTag) {
			continue
		}
		// Incomplete holds require promotion review; a zero/old deadline is
		// not proof that a formerly free download can safely resume.
		if !planned.IsComplete() {
			continue
		}
		if err := c.refresh(); err != nil {
			return err
		}
		if !c.decision.AllowBrush {
			return c.hold()
		}
		fresh, err := client.ReadTorrentFresh(c.ci, planned.InfoHash)
		if err != nil {
			return fmt.Errorf("cannot recheck Qingwa resume target")
		}
		if !c.managed(fresh) || !fresh.HasTag(client.QingwaRatioHoldTag) || !fresh.IsComplete() {
			continue
		}
		if qingwaTaskStopped(fresh) {
			if err = c.ci.ResumeTorrents([]string{fresh.InfoHash}); err != nil {
				return err
			}
			if err = c.confirmState(fresh.InfoHash, false); err != nil {
				return err
			}
		} else if fresh.State != "seeding" {
			continue
		}
		if err = c.ci.RemoveTagsFromTorrents([]string{fresh.InfoHash}, []string{client.QingwaRatioHoldTag}); err != nil {
			return err
		}
	}
	return nil
}

// Re-evaluate at the actual mutation boundary; a long candidate scan must not
// bypass a newly reached stop threshold. --force never bypasses this policy.
func (c *qingwaBrushController) beforeMutation() error {
	if c == nil {
		return nil
	}
	if err := c.refresh(); err != nil {
		return err
	}
	if c.decision.AllowBrush {
		return nil
	}
	if err := c.hold(); err != nil {
		return err
	}
	return fmt.Errorf("Qingwa retention stopped this brush cycle: %s", c.decision.Reason)
}

func (c *qingwaBrushController) verifyAddition(size int64, pending map[string]int64) error {
	if c == nil {
		return nil
	}
	if size <= 0 {
		return fmt.Errorf("invalid Qingwa download exposure")
	}
	// Reserve the complete candidate even if currently free. Promotions and
	// future upload must not fund the account's minimum retention ratio.
	exposure := c.pending
	for _, n := range pending {
		if !addBrushSize(&exposure, n) {
			return fmt.Errorf("Qingwa pending addition overflow")
		}
	}
	if !addBrushSize(&exposure, size) || exposure > math.MaxInt64-c.snapshot.DownloadedUpper {
		return fmt.Errorf("Qingwa download exposure overflow")
	}
	if float64(c.snapshot.UploadedLower) < site.QingwaRetentionRestartRatio*float64(c.snapshot.DownloadedUpper+exposure) {
		return fmt.Errorf("Qingwa candidate would consume the reserved downgrade buffer")
	}
	return nil
}
