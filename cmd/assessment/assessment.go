// Package assessment manages site-defined newcomer requirements without retiring their
// torrents. Site accounting and H&R counters are authoritative for admission.
package assessment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/spf13/cobra"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/cmd/brush"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

var command = &cobra.Command{
	Use:   "assessment {client} {site}",
	Short: "Maintain a protected newcomer assessment pool.",
	Long: `Maintain a site's newcomer assessment using its adapter and reported progress.
Torrents are retained in assessment-<site>, protected from automatic brushing.
This command never removes or pauses assessment torrents, spends bonus, or
automatically releases protection after the assessment or H&R targets are met.
After the recorded deadline plus 24h, recheck banner removal or a pass notice;
the same scheduled command then runs one ordinary brush upgrade cycle. Use --after-assessment hold to opt out.
Run periodically, e.g. every 30 minutes. Use --dry-run to preview admission, or
--status-only to read progress without fetching candidate torrents.`,
	Args: cobra.ExactArgs(2),
	RunE: run,
}

var (
	dryRun, statusOnly                        bool
	freePoolSize, maxDiskSize, torrentMaxSize string
	options                                   = Options{}
	maxPages                                  int
	lockWait                                  time.Duration
	metadataTimeout                           time.Duration
	personalGoal, personalUntil               int64
	afterAssessment                           = "brush"
)

func init() {
	command.Flags().Int64Var(&personalGoal, "personal-points", 0, "Optional UBits seeding points goal")
	command.Flags().Int64Var(&personalUntil, "personal-until", 0, "Personal goal deadline (Unix seconds)")
	command.Flags().StringVar(&afterAssessment, "after-assessment", "brush", "After the delayed completion recheck: brush for automatic upgrade, or hold to retain the pool only")
	command.Flags().BoolVar(&dryRun, "dry-run", false, "Preview only; no torrent downloads or client changes")
	command.Flags().BoolVar(&statusOnly, "status-only", false, "Only report site progress and existing pool")
	command.Flags().StringVar(&freePoolSize, "free-pool-size", "", "Maximum retained free-torrent pool size (default: site policy)")
	command.Flags().StringVar(&maxDiskSize, "max-disk-size", "", "Maximum retained total size; 0 uses physical-space guards without a retained quota (default: site policy)")
	command.Flags().StringVar(&torrentMaxSize, "torrent-max-size", "", "Maximum individual torrent size (default: site policy)")
	command.Flags().IntVar(&options.MaxTorrents, "max-torrents", 0, "Maximum retained torrent count (default: site policy)")
	command.Flags().IntVar(&options.MaxDownloading, "max-downloading", 0, "Maximum incomplete downloads (bounded by site policy)")
	command.Flags().IntVar(&options.MaxOpenHR, "max-open-hr", 0, "Conservative outstanding H&R limit (bounded by site policy)")
	command.Flags().Float64Var(&options.MinRatio, "min-ratio", 0, "Minimum projected ratio (bounded by site policy)")
	command.Flags().StringVar(&options.Priority, "priority", PriorityCounted, "Admission priority: counted, or NicePT bonus-bootstrap")
	command.Flags().IntVar(&maxPages, "max-pages", 3, "Maximum pages of free candidates to inspect per cycle")
	command.Flags().DurationVar(&lockWait, "lock-wait", 0, "Maximum time to wait for a busy client lock (e.g. 5m; 0 fails immediately)")
	command.Flags().DurationVar(&metadataTimeout, "metadata-timeout", 0, "Assessment metadata GET timeout (0 uses the normal request timeout)")
	cmd.RootCmd.AddCommand(command)
}

func run(command *cobra.Command, args []string) error {
	if err := validateAfterAssessment(afterAssessment); err != nil {
		return err
	}
	if maxPages < 1 || maxPages > 10 {
		return fmt.Errorf("max-pages must be between 1 and 10")
	}
	if lockWait < 0 {
		return fmt.Errorf("lock-wait must not be negative")
	}
	if metadataTimeout < 0 {
		return fmt.Errorf("metadata-timeout must not be negative")
	}
	ci, err := client.CreateClient(args[0])
	if err != nil {
		return err
	}
	if ci.GetClientConfig().Type != "qbittorrent" {
		return fmt.Errorf("assessment currently requires qBittorrent")
	}
	si, err := site.CreateSite(args[1])
	if err != nil {
		return err
	}
	if cfg := si.GetSiteConfig(); cfg == nil || !cfg.UsesAssessment() {
		return fmt.Errorf("enable assessmentEnabled for this account before running assessment")
	}
	policy, err := assessmentPolicy(si)
	if err != nil {
		return err
	}
	// Refresh normalized site rules once per assessment cycle. Rule discovery
	// is deliberately kept outside readSnapshot so existing status requests
	// retain their one-page request contract. A transient FAQ failure must not
	// block assessment execution because the last known policy remains usable.
	if provider, ok := si.(site.RuleSnapshotProvider); ok && si.GetName() != "audiences" {
		if snapshot, ruleErr := provider.GetRuleSnapshot(); ruleErr == nil {
			if saveErr := site.SaveRuleSnapshot("/var/lib/ptool/rules", snapshot); saveErr != nil {
				fmt.Fprintf(command.ErrOrStderr(), "rule snapshot save failed: %v\n", saveErr)
			}
		} else {
			fmt.Fprintf(command.ErrOrStderr(), "rule refresh skipped: %v\n", ruleErr)
		}
	}
	o := optionsFromPolicy(policy)
	o.Priority = options.Priority
	for _, field := range []struct {
		text string
		dest *int64
	}{
		{freePoolSize, &o.FreePoolSize}, {maxDiskSize, &o.MaxDiskSize}, {torrentMaxSize, &o.TorrentMaxSize},
	} {
		if field.text == "" {
			continue
		}
		value, err := util.RAMInBytes(field.text)
		if err != nil || value < 0 {
			return fmt.Errorf("invalid assessment size limit")
		}
		*field.dest = value
	}
	if command.Flags().Changed("max-torrents") {
		o.MaxTorrents = options.MaxTorrents
	}
	if command.Flags().Changed("max-downloading") {
		o.MaxDownloading = options.MaxDownloading
	}
	if command.Flags().Changed("max-open-hr") {
		o.MaxOpenHR = options.MaxOpenHR
	}
	if command.Flags().Changed("min-ratio") {
		o.MinRatio = options.MinRatio
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if err := configureMetadataTimeout(si, metadataTimeout); err != nil {
		return err
	}
	if !statusOnly {
		lockName := fmt.Sprintf(config.CLIENT_LOCK_FILE, ci.GetName())
		lock, err := config.LockConfigDirFile(lockName)
		if errors.Is(err, config.ErrLockBusy) && lockWait > 0 {
			fmt.Fprintf(command.OutOrStdout(), "Waiting for client %s lock (up to %s)\n", ci.GetName(), lockWait)
			ctx, cancel := context.WithTimeout(command.Context(), lockWait)
			defer cancel()
			lock, err = config.LockConfigDirFileContext(ctx, lockName, 50*time.Millisecond)
		}
		if err != nil {
			return err
		}
		defer lock.Unlock()
		guard, err := config.LockConfigDirFile("assessment-cycle-" + si.GetName() + ".lock")
		if err != nil {
			return err
		}
		defer guard.Unlock()
		command.SetContext(common.ClientPhases(command.Context(), lock, ci))
		if si.GetName() == "audiences" {
			// The client may have changed during the wait. Recheck before site I/O.
			snap := Snapshot{SiteName: si.GetName()}
			if matcher, ok := si.(site.AssessmentTrackerMatcher); ok {
				snap.MatchesTracker = matcher.MatchesAssessmentTracker
			}
			if err := refreshClientSnapshot(ci, &snap); err != nil {
				return err
			}
			pool := InspectPool(snap.Torrents, snap.SiteName, 0, o.Policy, snap.MatchesTracker)
			if snap.Client.NoAdd || pool.Downloading >= assessmentDownloadLimit(snap, o) || pool.Count >= o.MaxTorrents ||
				(o.MaxDiskSize > 0 && pool.Size+o.Policy.MinTorrentSize > o.MaxDiskSize) ||
				client.DownloadSpaceAvailable(snap.Client, ci.GetClientConfig().BrushMinDiskSpaceValue) < o.Policy.MinTorrentSize {
				fmt.Fprintln(command.OutOrStdout(), "Hold: local capacity unavailable after locking; skipping site")
				return nil
			}
		}
	}
	return executeAssessmentCycle(command.Context(), command.OutOrStdout(), ci, si, o)
}

func configureMetadataTimeout(si site.Site, timeout time.Duration) error {
	if timeout < 0 {
		return fmt.Errorf("metadata-timeout must not be negative")
	}
	if timeout == 0 {
		return nil
	}
	if cfg := si.GetSiteConfig(); cfg == nil || !cfg.UsesAssessment() {
		return fmt.Errorf("metadata-timeout requires an assessment-only site")
	}
	setter, ok := si.(site.AssessmentMetadataTimeoutSetter)
	if !ok {
		return fmt.Errorf("site does not support assessment metadata timeout")
	}
	return setter.SetAssessmentMetadataTimeout(timeout)
}

func executeAssessmentCycle(ctx context.Context, w io.Writer, ci client.Client, si site.Site, o Options) error {
	return executeAssessmentCycleWithUpgrade(ctx, w, ci, si, o, brush.RunAssessmentUpgrade)
}

func executeAssessmentCycleWithUpgrade(ctx context.Context, w io.Writer, ci client.Client, si site.Site, o Options, upgrade upgradeCycle) error {
	if err := validateAfterAssessment(afterAssessment); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	readGoals := func() (Snapshot, error) {
		var snap Snapshot
		var e error
		if lockErr := common.SiteRead(ctx, func() { snap, e = readSnapshot(ci, si, o.Policy) }); lockErr != nil {
			return snap, lockErr
		}
		if e == nil && common.HasClientPhases(ctx) {
			e = refreshClientSnapshot(ci, &snap)
		}
		if e != nil || personalGoal == 0 || snap.Now >= personalUntil {
			return snap, e
		}
		if snap.SiteName != "ubits" || personalGoal < 0 {
			return snap, fmt.Errorf("invalid personal points policy")
		}
		if !snap.Assessment.Complete() && snap.Now < snap.Assessment.EndsAt {
			return snap, nil
		}
		_, points, ok := snap.Assessment.Requirement(site.AssessmentRequirementBonus)
		if statusOnly || !ok || snap.Assessment.HistoricalSnapshot || snap.Now >= snap.Assessment.EndsAt {
			provider, supported := si.(interface{ PersonalSeedingPoints() (float64, error) })
			if !supported {
				return snap, fmt.Errorf("missing personal points provider")
			}
			if lockErr := common.SiteRead(ctx, func() { points, e = provider.PersonalSeedingPoints() }); lockErr != nil {
				return snap, lockErr
			}
			if e == nil && common.HasClientPhases(ctx) {
				e = refreshClientSnapshot(ci, &snap)
			}
			if e != nil {
				return snap, e
			}
		}
		fmt.Fprintf(w, "Personal commitment: %.1f/%d, required %.2f/h; official assessment complete=%t\n", points, personalGoal, max(0, float64(personalGoal)-points)*3600/float64(personalUntil-snap.Now), snap.Assessment.Complete())
		return commitmentSnapshot(snap, points, personalGoal, personalUntil), nil
	}
	readCycle := func() (Snapshot, error) {
		snap, e := readGoals()
		if e != nil {
			return snap, e
		}
		e = recordSafety(&snap, w, !dryRun && !statusOnly)
		return snap, e
	}
	s, err := readCycle()
	if err != nil {
		return err
	}
	minDisk := ci.GetClientConfig().BrushMinDiskSpaceValue
	p, err := BuildPlan(s, nil, o, minDisk)
	if err != nil {
		return err
	}
	printSnapshot(w, s, o)
	if bonus, ok := si.(site.AssessmentBonusProvider); ok && hasBonusTarget(s.Assessment) {
		var perHour float64
		var bonusErr error
		if lockErr := common.SiteRead(ctx, func() { perHour, bonusErr = bonus.GetBonusPerHour() }); lockErr != nil {
			return lockErr
		}
		if common.HasClientPhases(ctx) {
			if e := refreshClientSnapshot(ci, &s); e != nil {
				return e
			}
		}
		if bonusErr == nil {
			hoursLeft := float64(s.Assessment.EndsAt-s.Now) / 3600
			required := float64(0)
			if hoursLeft > 0 {
				target, current, _ := s.Assessment.Requirement(site.AssessmentRequirementBonus)
				required = max(float64(0), target-current) / hoursLeft
			}
			fmt.Fprintf(w, "Seeding bonus: %.2f/hour; remaining-goal average needed: %.2f/hour (no bonus spending)\n", perHour, required)
		} else {
			fmt.Fprintln(w, "Seeding bonus rate unavailable; assessment progress remains authoritative")
		}
	}
	stage := assessmentStage(s)
	if s.Assessment.Name == "UBits personal commitment" {
		stage = "personal-commitment"
	}
	fmt.Fprintf(w, "Lifecycle stage: %s\n", stage)
	if statusOnly {
		return nil
	}
	if !dryRun {
		if err := protectExisting(ci, si, s.Torrents); err != nil {
			return err
		}
		// Bonus reads and protection maintenance can outlive the disk snapshot.
		if err := refreshClientSnapshot(ci, &s); err != nil {
			return err
		}
		p, err = BuildPlan(s, nil, o, minDisk)
		if err != nil {
			return err
		}
		// Existing downloads still need their committed space when admission is
		// on hold (for example, both slots are occupied). Maintain their reserve
		// before deciding whether another assessment task may be admitted.
		if s.SiteName != "audiences" && p.Pool.Downloading > 0 && needsBrushSpace(s.Client, minDisk, 0) {
			fmt.Fprintln(w, "Existing assessment downloads need disk reserve; checking ordinary brush reclamation")
			if err := reclaimBrushSpace(ctx, ci, si, s, 0, w); err != nil {
				return err
			}
			if err := refreshClientSnapshot(ci, &s); err != nil {
				return err
			}
			if needsBrushSpace(s.Client, minDisk, 0) {
				fmt.Fprintln(w, "Hold: existing download commitments still lack disk reserve after safe reclamation")
				return nil
			}
			p, err = BuildPlan(s, nil, o, minDisk)
			if err != nil {
				return err
			}
		}
	}
	if handled, err := continueAfterAssessmentWithPolicy(ctx, w, ci, si, s, o, afterAssessment, dryRun, upgrade); handled || err != nil {
		return err
	}
	if p.Reason != "no eligible candidates within free-pool, ratio, H&R and retained-space limits" {
		fmt.Fprintf(w, "Hold: %s\n", p.Reason)
		return nil
	}
	scan := func() ([]*site.Torrent, error) {
		var rows []*site.Torrent
		var scanErr error
		if lockErr := common.SiteRead(ctx, func() { rows, scanErr = fetchCandidates(si, maxPages) }); lockErr != nil {
			return nil, lockErr
		}
		if scanErr == nil && common.HasClientPhases(ctx) {
			scanErr = refreshClientSnapshot(ci, &s)
		}
		return rows, scanErr
	}
	candidates, err := scan()
	if err != nil {
		return err
	}
	p, err = BuildPlan(s, candidates, o, minDisk)
	if err != nil {
		return err
	}
	if len(p.Candidates) == 0 {
		fmt.Fprintf(w, "Hold: %s\n", p.Reason)
		return nil
	}
	if dryRun {
		for _, t := range p.Candidates {
			fmt.Fprintf(w, "Would add %s.%s: %s, counted=%t, retained protection\n",
				si.GetName(), t.ID(), util.BytesSize(float64(t.Size)), t.DownloadMultiplier == 1)
		}
		fmt.Fprintf(w, "Available after existing unfinished downloads and disk reserve: %s\n", util.BytesSize(float64(p.AvailableSpace)))
		return nil
	}
	category := client.AssessmentCategoryPrefix + si.GetName()
	if err := ci.MakeCategory(category, constants.NONE); err != nil {
		return fmt.Errorf("failed to create protected assessment category")
	}
	added := 0
	unavailableMetadata := 0
	skipped := map[string]bool{}
	// Rebuild the plan from fresh snapshots after each add. Stop if visibility is
	// delayed, rather than spending a reservation the client has not reflected.
	refresh := false
	batch := o.MaxDownloading
	if s.SiteName == "audiences" {
		batch = min(batch, 3)
	}
	if s.SiteName == "ubits" || s.SiteName == "hdhome" {
		batch = min(batch, 3)
	}
	for added < batch {
		// The first plan was just fetched above. Every candidate still gets a
		// complete fresh snapshot and promotion check after its metadata download.
		if refresh {
			s, err = readCycle()
			if err != nil {
				return err
			}
			candidates, err = scan()
			if err != nil {
				return err
			}
		}
		refresh = true
		candidates = slices.DeleteFunc(candidates, func(c *site.Torrent) bool { return c == nil || skipped[c.ID()] })
		p, err = BuildPlan(s, candidates, o, minDisk)
		if err != nil {
			return err
		}
		if len(p.Candidates) == 0 {
			fmt.Fprintf(w, "Hold: %s\n", p.Reason)
			break
		}
		t := p.Candidates[0]
		listed := currentCandidate(candidates, t.ID())
		if listed == nil || listed.Paid || listed.DownloadMultiplier != t.DownloadMultiplier {
			fmt.Fprintf(w, "Hold: candidate %s has conflicting price or promotion records\n", t.ID())
			break
		}
		var contents []byte
		if lockErr := common.SiteRead(ctx, func() { contents, _, _, err = si.DownloadTorrent(t.Id) }); lockErr != nil {
			return lockErr
		}
		if err != nil {
			if hold, ok := err.(*site.AudiencesCooldown); ok && s.SiteName == "audiences" {
				fmt.Fprintf(w, "Hold: %s\n", hold.Error())
				break
			}
			// A stale listed torrent must not monopolize every bonus-bootstrap
			// cycle. Only a direct, sanitized 404 may move to another candidate;
			// authentication, rate limits, gateway and transport errors still stop.
			if o.Priority == PriorityBonusBootstrap && si.GetName() == "nicept" && metadataNotFound(err) {
				unavailableMetadata++
				if unavailableMetadata >= 12 {
					return assessmentTorrentFetchError(si, t.ID(), err)
				}
				fmt.Fprintf(w, "Skip unavailable metadata: %s.%s; HTTP status 404\n", si.GetName(), t.ID())
				skipped[t.ID()] = true
				// No task was submitted. Reuse the bounded candidate snapshot;
				// a successful fetch still receives all fresh admission checks below.
				refresh = false
				continue
			}
			return assessmentTorrentFetchError(si, t.ID(), err)
		}
		info, err := torrentutil.ParseTorrent(contents)
		if err != nil || !info.IsPrivate() {
			return fmt.Errorf("assessment torrent %s is not a valid private torrent", t.ID())
		}
		s, err = readCycle()
		if err != nil {
			return err
		}
		// Refresh price and promotion after downloading metadata, rather than
		// merely correcting the size of an old listing. Conflicting page records
		// are not a safe source for automatic admission.
		freshCandidates, err := scan()
		if err != nil {
			return err
		}
		if err := refreshClientSnapshot(ci, &s); err != nil {
			return err
		}
		current := currentCandidate(freshCandidates, t.ID())
		if current == nil || current.Paid || current.DownloadMultiplier != t.DownloadMultiplier {
			fmt.Fprintf(w, "Hold: candidate %s price or promotion changed\n", t.ID())
			break
		}
		exact := *current
		exact.Size = info.Size
		p, err = BuildPlan(s, []*site.Torrent{&exact}, o, minDisk)
		if err != nil {
			return err
		}
		if len(p.Candidates) == 0 {
			fmt.Fprintf(w, "Hold after exact-size check: %s\n", p.Reason)
			break
		}
		if slices.ContainsFunc(s.Torrents, func(t *client.Torrent) bool { return t.InfoHash == info.InfoHash }) ||
			ci.TorrentRootPathExists(info.RootDir) {
			// Do not silently adopt unrelated existing contents or redownload the
			// same ID after a missing metadata tag.
			fmt.Fprintf(w, "Skip existing contents: %s.%s\n", si.GetName(), t.ID())
			skipped[t.ID()] = true
			candidates = slices.DeleteFunc(candidates, func(c *site.Torrent) bool { return c.Id == t.Id })
			continue
		}
		if p.AvailableSpace < exact.Size {
			if s.SiteName == "audiences" {
				break
			}
			if err := reclaimBrushSpace(ctx, ci, si, s, exact.Size, w); err != nil {
				return err
			}
			s, err = readCycle()
			if err != nil {
				return err
			}
			p, err = BuildPlan(s, []*site.Torrent{&exact}, o, minDisk)
			if err != nil {
				return err
			}
			freshCandidates, err = scan()
			if err != nil {
				return err
			}
			if err := refreshClientSnapshot(ci, &s); err != nil {
				return err
			}
			current = currentCandidate(freshCandidates, t.ID())
			if current == nil || current.Paid || current.DownloadMultiplier != exact.DownloadMultiplier {
				fmt.Fprintln(w, "Hold: price or promotion changed during space reclamation")
				break
			}
			exact = *current
			exact.Size = info.Size
			p, err = BuildPlan(s, []*site.Torrent{&exact}, o, minDisk)
			if err != nil {
				return err
			}
		}
		if len(p.Candidates) == 0 || p.AvailableSpace < exact.Size {
			fmt.Fprintln(w, "Hold: actual free space after safe reclamation is insufficient")
			break
		}
		if slices.ContainsFunc(s.Torrents, func(t *client.Torrent) bool { return t != nil && t.InfoHash == info.InfoHash }) ||
			ci.TorrentRootPathExists(info.RootDir) {
			fmt.Fprintln(w, "Hold: torrent contents appeared during final admission checks")
			break
		}
		charged := int64(0)
		if exact.DownloadMultiplier == 1 {
			charged = 1
		}
		meta := map[string]int64{"id": util.ParseInt(exact.ID()), "astart": s.Assessment.StartsAt, "acharged": charged}
		if charged == 1 {
			_, downloaded, _, _ := downloadRequirement(s.Assessment)
			meta["aend"] = max(downloaded+p.Pool.UnanchoredCharged, p.Pool.AssessmentEnd) + exact.Size
			// Free exposure remains a separate reservation; adding it to this
			// charged high-water mark would reserve those same bytes twice.
			meta["dend"] = max(s.Account.UserDownloaded+p.PendingCharged-p.Pool.FreeRemaining, p.Pool.AccountEnd) + exact.Size
		}
		addOption := &client.TorrentOption{
			Name:     exact.Name,
			Category: category, Tags: []string{client.GenerateTorrentTagFromSite(si.GetName()),
				config.PRIVATE_TAG, client.AssessmentTag, "nodel"},
			UploadSpeedLimit: uploadLimit(si), DisableSeedingLimits: true,
		}
		if s.SiteName == "audiences" {
			addOption.Tags = append(addOption.Tags, client.RetentionTag, "audiences-official", fmt.Sprintf("audiences-free-until-%d", exact.DiscountEndTime))
		}
		if exact.HasHnR || (o.Policy.RequiresHnR && s.SiteName != "audiences") {
			addOption.Tags = append(addOption.Tags, "_hr")
		}
		err = ci.AddTorrent(contents, addOption, meta)
		if err != nil {
			return fmt.Errorf("failed to add protected assessment torrent %s", exact.ID())
		}
		visibilityContext, cancelVisibility := context.WithTimeout(ctx, 5*time.Second)
		err = waitForAddedTorrent(visibilityContext, ci, info.InfoHash, info.Size, addOption, meta, 500*time.Millisecond)
		cancelVisibility()
		if err != nil {
			return fmt.Errorf("torrent addition not yet verified; stop this cycle to preserve reservations")
		}
		added++
		skipped[t.ID()] = true
		fmt.Fprintf(w, "Added %s.%s: %s, counted=%t, retained protection\n",
			si.GetName(), exact.ID(), util.BytesSize(float64(exact.Size)), charged == 1)
		candidates = slices.DeleteFunc(candidates, func(c *site.Torrent) bool { return c.Id == t.Id })
	}
	fmt.Fprintf(w, "Assessment cycle finished: added=%d; no assessment torrents removed\n", added)
	return nil
}

func metadataNotFound(err error) bool {
	safe, ok := err.(*site.AssessmentFetchError)
	return ok && safe != nil && safe.Kind == site.AssessmentFetchHTTP && safe.HTTPStatus == 404
}

func assessmentTorrentFetchError(si site.Site, id string, err error) error {
	message := fmt.Sprintf("failed to fetch assessment torrent %s", id)
	if cfg := si.GetSiteConfig(); cfg != nil && cfg.UsesAssessment() {
		if safe, ok := err.(*site.AssessmentFetchError); ok && safe != nil {
			// Preserve only the safe value's static classification, never its chain.
			return fmt.Errorf("%s: %v", message, safe)
		}
	}
	return errors.New(message)
}

// waitForAddedTorrent only refreshes the accepted task. qBittorrent may expose
// it before all sizes, tags and limits are populated, so allow a bounded period
// for those fields to become visible without submitting another add request.
func waitForAddedTorrent(ctx context.Context, ci client.Client, infoHash string, expectedSize int64,
	option *client.TorrentOption, meta map[string]int64, retryInterval time.Duration) error {
	if retryInterval <= 0 {
		return fmt.Errorf("invalid added-torrent verification interval")
	}
	for attempt := 0; attempt < 10; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var created *client.Torrent
		var err error
		if _, narrow := ci.(interface {
			GetTorrentFresh(string) (*client.Torrent, error)
		}); narrow {
			created, err = client.ReadTorrentFresh(ci, infoHash)
		} else {
			ci.PurgeCache()
			if err := ctx.Err(); err != nil {
				return err
			}
			created, err = ci.GetTorrent(infoHash)
		}
		if contextErr := ctx.Err(); contextErr != nil {
			return contextErr
		}
		if err == nil && verifyAddedTorrent(created, expectedSize, option, meta) == nil {
			return nil
		}
		if attempt == 9 {
			break
		}
		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("added torrent fields remain unverified")
}

// verifyAddedTorrent requires the new task and its full accounting reservation
// to be visible before another addition may use a refreshed client snapshot.
// A failed verification only stops this cycle; it never pauses or removes it.
func verifyAddedTorrent(created *client.Torrent, expectedSize int64, option *client.TorrentOption, meta map[string]int64) error {
	if created == nil || option == nil || expectedSize <= 0 ||
		created.Size != expectedSize || created.SizeTotal != expectedSize ||
		created.SizeCompleted < 0 || created.SizeCompleted > expectedSize {
		return fmt.Errorf("added torrent sizes are not yet verified")
	}
	if created.Category != option.Category {
		return fmt.Errorf("added torrent category is not yet verified")
	}
	for _, tag := range option.Tags {
		if !slices.Contains(created.Tags, tag) {
			return fmt.Errorf("added torrent protection tags are not yet verified")
		}
	}
	for key, value := range meta {
		// GenerateNameWithMeta intentionally omits zero values, including free
		// torrents' acharged=0 marker.
		if value != 0 && created.Meta[key] != value {
			return fmt.Errorf("added torrent accounting reservation is not yet verified")
		}
	}
	if option.UploadSpeedLimit <= 0 || created.UploadedSpeedLimit <= 0 ||
		created.UploadedSpeedLimit > option.UploadSpeedLimit {
		return fmt.Errorf("added torrent upload limit is not yet verified")
	}
	if option.DisableSeedingLimits && !created.SeedingLimits.Disabled() {
		return fmt.Errorf("added torrent seeding limits are not yet verified disabled")
	}
	return nil
}

func assessmentPolicy(si site.Site) (site.AssessmentPolicy, error) {
	provider, ok := si.(site.AssessmentPolicyProvider)
	if !ok {
		return site.AssessmentPolicy{}, site.ErrAssessmentUnsupported
	}
	policy, err := provider.GetAssessmentPolicy()
	if err != nil {
		return policy, fmt.Errorf("site assessment policy unavailable")
	}
	return policy, policy.Validate()
}

func uploadLimit(si site.Site) int64 {
	policy, err := assessmentPolicy(si)
	if err != nil {
		return 0
	}
	limit := si.GetSiteConfig().TorrentUploadSpeedLimitValue
	if limit <= 0 || limit > policy.UploadLimit {
		return policy.UploadLimit
	}
	return limit
}

func hasBonusTarget(a *site.Assessment) bool {
	_, _, present := a.Requirement(site.AssessmentRequirementBonus)
	return present
}

func readSnapshot(ci client.Client, si site.Site, policies ...site.AssessmentPolicy) (Snapshot, error) {
	var s Snapshot
	var err error
	requiresHnR := len(policies) == 0 || policies[0].RequiresHnR
	if ad, ok := si.(interface {
		AudiencesSnapshot() (*site.Assessment, *site.AssessmentHnR, *site.Status, error)
	}); ok && si.GetName() == "audiences" {
		s.Assessment, s.HnR, s.Account, err = ad.AudiencesSnapshot()
		if err != nil {
			return s, err
		}
	} else if provider, ok := si.(site.AssessmentStateProvider); ok && requiresHnR {
		assessment, hnr, stateErr := provider.GetAssessmentState()
		if stateErr != nil {
			return s, fmt.Errorf("assessment state unavailable; no additions allowed: %w", stateErr)
		}
		if assessment == nil || hnr == nil {
			return s, fmt.Errorf("assessment state incomplete; no additions allowed")
		}
		s.Assessment, s.HnR = assessment, hnr
	} else {
		assessmentProvider, ok := si.(site.AssessmentProvider)
		if !ok {
			return s, fmt.Errorf("site has no assessment progress provider")
		}

		s.Assessment, err = assessmentProvider.GetAssessment()
		if err != nil {
			return s, fmt.Errorf("assessment progress unavailable; no additions allowed: %w", err)
		}
		if s.Assessment == nil {
			return s, fmt.Errorf("assessment progress unavailable; no additions allowed")
		}
		if requiresHnR {
			hrProvider, ok := si.(site.AssessmentHnRProvider)
			if !ok {
				return s, fmt.Errorf("site has no assessment H&R provider")
			}
			s.HnR, err = hrProvider.GetAssessmentHnR()
			if err != nil {
				return s, fmt.Errorf("site H&R status unavailable; no additions allowed: %w", err)
			}
			if s.HnR == nil {
				return s, fmt.Errorf("site H&R status unavailable; no additions allowed")
			}
		}
	}
	if s.Account == nil {
		si.PurgeCache()
		s.Account, err = si.GetStatus()
	}
	if err != nil {
		if cfg := si.GetSiteConfig(); cfg != nil && cfg.UsesAssessment() {
			return s, fmt.Errorf("site account traffic unavailable; no additions allowed: %w", err)
		}
		return s, fmt.Errorf("site account traffic unavailable; no additions allowed")
	}
	if err := refreshClientSnapshot(ci, &s); err != nil {
		return s, err
	}
	if matcher, ok := si.(site.AssessmentTrackerMatcher); ok {
		s.MatchesTracker = matcher.MatchesAssessmentTracker
	}
	if len(policies) > 0 {
		if cfg := si.GetSiteConfig(); cfg != nil {
			s.Timezone = cfg.GetTimezone()
		}
	}
	s.Now, s.SiteName = util.Now(), si.GetName()
	return s, nil
}

// Site requests can take long enough to invalidate disk, concurrency, NoAdd
// and deadline decisions. Refresh only the client and clock after the final
// candidate request, without starting another slow site request afterward.
func refreshClientSnapshot(ci client.Client, s *Snapshot) error {
	ci.PurgeCache()
	status, err := ci.GetStatus()
	if err != nil || status == nil {
		return fmt.Errorf("client status unavailable")
	}
	torrents, err := ci.GetTorrents("", "", true)
	if err != nil {
		return fmt.Errorf("client torrent snapshot unavailable")
	}
	s.Client, s.Torrents, s.Now = status, torrents, util.Now()
	return nil
}

func fetchCandidates(si site.Site, pages int) ([]*site.Torrent, error) {
	provider, ok := si.(site.AssessmentCandidateProvider)
	if !ok {
		return nil, site.ErrAssessmentUnsupported
	}
	candidates, err := provider.GetAssessmentCandidates(pages)
	if err != nil {
		// Adapter errors may contain request credentials. Only expose static
		// command context; adapters can supply safe diagnostics independently.
		return nil, fmt.Errorf("assessment candidate scan failed; no additions allowed")
	}
	return candidates, nil
}

func protectExisting(ci client.Client, si site.Site, torrents []*client.Torrent) error {
	policy, err := assessmentPolicy(si)
	if err != nil {
		return err
	}
	var matcher func(string, string) bool
	if provider, ok := si.(site.AssessmentTrackerMatcher); ok {
		matcher = provider.MatchesAssessmentTracker
	}
	for _, t := range torrents {
		if !poolOwnsTorrent(t, si.GetName(), matcher) {
			continue
		}
		tags := []string{client.AssessmentTag, "nodel"}
		if (policy.RequiresHnR && si.GetName() != "audiences") || slices.Contains(t.Tags, "_hr") {
			tags = []string{client.AssessmentTag, "_hr", "nodel"}
		}
		if err := ci.ModifyTorrent(t.InfoHash, &client.TorrentOption{
			Tags:                 tags,
			DisableSeedingLimits: true,
			UploadSpeedLimit:     uploadLimit(si),
		}, nil); err != nil {
			return fmt.Errorf("failed to maintain assessment protection; no additions allowed")
		}
	}
	return nil
}

func currentCandidate(candidates []*site.Torrent, id string) *site.Torrent {
	var current *site.Torrent
	var latestExpiry int64
	for _, t := range candidates {
		if t == nil || t.ID() != id {
			continue
		}
		if current != nil && (current.Paid != t.Paid || current.DownloadMultiplier != t.DownloadMultiplier ||
			current.Neutral != t.Neutral || current.UploadMultiplier != t.UploadMultiplier || current.HasHnR != t.HasHnR ||
			current.IsActive != t.IsActive || current.IsCurrentActive != t.IsCurrentActive) {
			return nil
		}
		expiry := t.DiscountEndTime
		if current != nil {
			if (current.DiscountEndTime > 0) != (expiry > 0) {
				return nil
			}
			if expiry > 0 {
				// Relative countdowns are parsed against each page's request time.
				// Preserve the earliest expiry while bounding the full observed span.
				latestExpiry = max(latestExpiry, expiry)
				expiry = min(current.DiscountEndTime, expiry)
				if latestExpiry-expiry > 120 {
					return nil
				}
			}
		} else {
			latestExpiry = expiry
		}
		record := *t
		record.DiscountEndTime = expiry
		current = &record
	}
	return current
}

func printSnapshot(w io.Writer, s Snapshot, o Options) {
	a := s.Assessment
	p := InspectPool(s.Torrents, s.SiteName, a.StartsAt, o.Policy, s.MatchesTracker)
	location := time.UTC
	if s.Timezone != "" {
		if parsed, err := time.LoadLocation(s.Timezone); err == nil {
			location = parsed
		}
	}
	if a.FinalizedAt > 0 && !a.ReadyForBrush(s.Now) {
		fmt.Fprintf(w, "Site assessment: pass notification recorded at %s; completion recheck pending; historical counters unavailable\n",
			time.Unix(a.FinalizedAt, 0).In(location).Format("2006-01-02 15:04:05 MST"))
	} else if a.FinalizedAt > 0 {
		fmt.Fprintf(w, "Site assessment: completion recheck confirmed at %s; source=%s; historical counters unavailable\n",
			time.Unix(a.FinalizedAt, 0).In(location).Format("2006-01-02 15:04:05 MST"), a.CompletionSource)
	} else {
		fmt.Fprintf(w, "%s: %s; deadline %s\n", s.SiteName, a.Name,
			time.Unix(a.EndsAt, 0).In(location).Format("2006-01-02 15:04:05 MST"))
	}
	if a.ReviewAfter > s.Now {
		fmt.Fprintf(w, "Assessment completion recheck not before %s\n", time.Unix(a.ReviewAfter, 0).In(location).Format("2006-01-02 15:04:05 MST"))
	}
	progressPrefix := "Site assessment"
	if a.Name == "UBits personal commitment" {
		progressPrefix = "Personal commitment"
	}
	if a.HistoricalSnapshot {
		progressPrefix = "Saved assessment snapshot"
	}
	// Retain the established four-counter line for fresh monitoring samples.
	uploadRequired, uploaded, up := a.Requirement(site.AssessmentRequirementUpload)
	downloadRequired, downloaded, down := a.Requirement(site.AssessmentRequirementDownload)
	seedRequired, seed, seeds := a.Requirement(site.AssessmentRequirementSeedHours)
	bonusRequired, bonus, bonuses := a.Requirement(site.AssessmentRequirementBonus)
	if up && down && seeds && bonuses {
		fmt.Fprintf(w, "%s: upload %s/%s; counted download %s/%s; average seeding %.2f/%.2f hours; bonus %.2f/%.2f\n",
			progressPrefix, util.BytesSize(uploaded), util.BytesSize(uploadRequired), util.BytesSize(downloaded), util.BytesSize(downloadRequired), seed, seedRequired, bonus, bonusRequired)
	}
	for _, requirement := range a.Requirements {
		if up && down && seeds && bonuses {
			switch requirement.Key {
			case site.AssessmentRequirementUpload, site.AssessmentRequirementDownload, site.AssessmentRequirementSeedHours, site.AssessmentRequirementBonus:
				continue
			}
		}
		fmt.Fprintf(w, "%s %s: %.2f/%.2f\n", progressPrefix, requirement.Key, requirement.Current, requirement.Required)
	}
	if s.HnR != nil {
		fmt.Fprintf(w, "Site H&R: inspecting=%d, unmet=%d, ban threshold=%d; ", s.HnR.Inspecting, s.HnR.Unreached, s.HnR.Limit)
	} else {
		fmt.Fprint(w, "Site H&R: not required by adapter; ")
	}
	retainedLimit := util.BytesSize(float64(o.MaxDiskSize))
	if o.MaxDiskSize == 0 {
		retainedLimit = "physical-space"
	}
	if a.FinalizedAt > 0 {
		fmt.Fprintf(w, "retained pool %s/%s; historical free/counted classification unknown; incomplete=%d/%d\n",
			util.BytesSize(float64(p.Size)), retainedLimit, p.Downloading, o.MaxDownloading)
	} else {
		fmt.Fprintf(w, "retained pool %s/%s, free pool %s/%s; incomplete=%d/%d\n",
			util.BytesSize(float64(p.Size)), retainedLimit, util.BytesSize(float64(p.FreeSize)), util.BytesSize(float64(o.FreePoolSize)), p.Downloading, o.MaxDownloading)
	}
	if o.Policy.OfficialPoolTarget > 0 {
		complete := officialPoolSize(s)
		reserved := officialPoolReservedSize(s)
		fmt.Fprintf(w, "Audiences official pool complete %s/%s; reserved %s; remaining floor %s\n",
			util.BytesSize(float64(complete)), util.BytesSize(float64(o.Policy.OfficialPoolTarget)),
			util.BytesSize(float64(reserved)),
			util.BytesSize(float64(max(int64(0), o.Policy.OfficialPoolTarget-complete))))
	}
	if a.ReadyForBrush(s.Now) {
		fmt.Fprintln(w, "Assessment delayed recheck passed; ordinary brush may handle new tasks; retained protection remains")
	}
}

// Keep the personal planning view out of the persisted official assessment.
func commitmentSnapshot(s Snapshot, points float64, goal, until int64) Snapshot {
	if points >= float64(goal) || s.Now >= until {
		return s
	}
	s.Assessment = &site.Assessment{Name: "UBits personal commitment", StartsAt: until - 45*86400, EndsAt: until, UpdatedAt: s.Now, Requirements: []site.AssessmentRequirement{{Key: site.AssessmentRequirementBonus, Required: float64(goal), Current: points}}}
	return s
}
