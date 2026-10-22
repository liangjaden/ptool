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
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/stats"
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
)

func init() {
	command.Flags().BoolVar(&dryRun, "dry-run", false, "Preview only; no torrent downloads or client changes")
	command.Flags().BoolVar(&statusOnly, "status-only", false, "Only report site progress and existing pool")
	command.Flags().StringVar(&freePoolSize, "free-pool-size", "", "Maximum retained free-torrent pool size (default: site policy)")
	command.Flags().StringVar(&maxDiskSize, "max-disk-size", "", "Maximum retained total size (default: site policy)")
	command.Flags().StringVar(&torrentMaxSize, "torrent-max-size", "", "Maximum individual torrent size (default: site policy)")
	command.Flags().IntVar(&options.MaxTorrents, "max-torrents", 0, "Maximum retained torrent count (default: site policy)")
	command.Flags().IntVar(&options.MaxDownloading, "max-downloading", 0, "Maximum incomplete downloads (bounded by site policy)")
	command.Flags().IntVar(&options.MaxOpenHR, "max-open-hr", 0, "Conservative outstanding H&R limit (bounded by site policy)")
	command.Flags().Float64Var(&options.MinRatio, "min-ratio", 0, "Minimum projected ratio (bounded by site policy)")
	command.Flags().IntVar(&maxPages, "max-pages", 3, "Maximum pages of free candidates to inspect per cycle")
	command.Flags().DurationVar(&lockWait, "lock-wait", 0, "Maximum time to wait for a busy client lock (e.g. 5m; 0 fails immediately)")
	command.Flags().DurationVar(&metadataTimeout, "metadata-timeout", 0, "Assessment metadata GET timeout (0 uses the normal request timeout)")
	cmd.RootCmd.AddCommand(command)
}

func run(command *cobra.Command, args []string) error {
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
	o := optionsFromPolicy(policy)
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
			lock, err = config.LockConfigDirFileContext(ctx, lockName, time.Second)
		}
		if err != nil {
			return err
		}
		defer lock.Unlock()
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
	if err := o.Validate(); err != nil {
		return err
	}
	s, err := readSnapshot(ci, si, o.Policy)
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
		if perHour, err := bonus.GetBonusPerHour(); err == nil {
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
	if statusOnly {
		return nil
	}
	if !dryRun {
		if err := protectExisting(ci, si, s.Torrents); err != nil {
			return err
		}
	}
	if p.Reason != "no eligible candidates within free-pool, ratio, H&R and retained-space limits" {
		fmt.Fprintf(w, "Hold: %s\n", p.Reason)
		return nil
	}
	candidates, err := fetchCandidates(si, maxPages)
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
	skipped := map[string]bool{}
	// Rebuild the plan from fresh snapshots after each add. Stop if visibility is
	// delayed, rather than spending a reservation the client has not reflected.
	refresh := false
	for added < o.MaxDownloading {
		// The first plan was just fetched above. Every candidate still gets a
		// complete fresh snapshot and promotion check after its metadata download.
		if refresh {
			s, err = readSnapshot(ci, si, o.Policy)
			if err != nil {
				return err
			}
			candidates, err = fetchCandidates(si, maxPages)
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
		contents, _, _, err := si.DownloadTorrent(t.Id)
		if err != nil {
			return assessmentTorrentFetchError(si, t.ID(), err)
		}
		info, err := torrentutil.ParseTorrent(contents)
		if err != nil || !info.IsPrivate() {
			return fmt.Errorf("assessment torrent %s is not a valid private torrent", t.ID())
		}
		s, err = readSnapshot(ci, si, o.Policy)
		if err != nil {
			return err
		}
		// Refresh price and promotion after downloading metadata, rather than
		// merely correcting the size of an old listing. Conflicting page records
		// are not a safe source for automatic admission.
		freshCandidates, err := fetchCandidates(si, maxPages)
		if err != nil {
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
			if err := reclaimBrushSpace(ci, si, s, exact.Size, w); err != nil {
				return err
			}
			s, err = readSnapshot(ci, si, o.Policy)
			if err != nil {
				return err
			}
			p, err = BuildPlan(s, []*site.Torrent{&exact}, o, minDisk)
			if err != nil {
				return err
			}
			freshCandidates, err = fetchCandidates(si, maxPages)
			if err != nil {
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
		charged := int64(0)
		if exact.DownloadMultiplier == 1 {
			charged = 1
		}
		meta := map[string]int64{"id": util.ParseInt(exact.ID()), "astart": s.Assessment.StartsAt, "acharged": charged}
		if charged == 1 {
			_, downloaded, _, _ := downloadRequirement(s.Assessment)
			meta["aend"] = max(downloaded+p.Pool.UnanchoredCharged, p.Pool.AssessmentEnd) + exact.Size
			meta["dend"] = max(s.Account.UserDownloaded+p.PendingCharged, p.Pool.AccountEnd) + exact.Size
		}
		addOption := &client.TorrentOption{
			Name:     exact.Name,
			Category: category, Tags: []string{client.GenerateTorrentTagFromSite(si.GetName()),
				config.PRIVATE_TAG, client.AssessmentTag, "nodel"},
			UploadSpeedLimit: uploadLimit(si), DisableSeedingLimits: true,
		}
		if o.Policy.RequiresHnR || exact.HasHnR {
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
		ci.PurgeCache()
		if err := ctx.Err(); err != nil {
			return err
		}
		created, err := ci.GetTorrent(infoHash)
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
	if provider, ok := si.(site.AssessmentStateProvider); ok && requiresHnR {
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
	si.PurgeCache()
	s.Account, err = si.GetStatus()
	if err != nil {
		if cfg := si.GetSiteConfig(); cfg != nil && cfg.UsesAssessment() {
			return s, fmt.Errorf("site account traffic unavailable; no additions allowed: %w", err)
		}
		return s, fmt.Errorf("site account traffic unavailable; no additions allowed")
	}
	ci.PurgeCache()
	s.Client, err = ci.GetStatus()
	if err != nil {
		return s, fmt.Errorf("client status unavailable")
	}
	s.Torrents, err = ci.GetTorrents("", "", true)
	if err != nil {
		return s, fmt.Errorf("client torrent snapshot unavailable")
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
		if policy.RequiresHnR || slices.Contains(t.Tags, "_hr") {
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
	fmt.Fprintf(w, "%s: %s; deadline %s\n", s.SiteName, a.Name,
		time.Unix(a.EndsAt, 0).In(location).Format("2006-01-02 15:04:05 MST"))
	// Retain the established four-counter line for existing monitoring clients.
	uploadRequired, uploaded, up := a.Requirement(site.AssessmentRequirementUpload)
	downloadRequired, downloaded, down := a.Requirement(site.AssessmentRequirementDownload)
	seedRequired, seed, seeds := a.Requirement(site.AssessmentRequirementSeedHours)
	bonusRequired, bonus, bonuses := a.Requirement(site.AssessmentRequirementBonus)
	if up && down && seeds && bonuses {
		fmt.Fprintf(w, "Site assessment: upload %s/%s; counted download %s/%s; average seeding %.2f/%.2f hours; bonus %.2f/%.2f\n",
			util.BytesSize(uploaded), util.BytesSize(uploadRequired), util.BytesSize(downloaded), util.BytesSize(downloadRequired), seed, seedRequired, bonus, bonusRequired)
	}
	for _, requirement := range a.Requirements {
		if up && down && seeds && bonuses {
			switch requirement.Key {
			case site.AssessmentRequirementUpload, site.AssessmentRequirementDownload, site.AssessmentRequirementSeedHours, site.AssessmentRequirementBonus:
				continue
			}
		}
		fmt.Fprintf(w, "Site assessment %s: %.2f/%.2f\n", requirement.Key, requirement.Current, requirement.Required)
	}
	if s.HnR != nil {
		fmt.Fprintf(w, "Site H&R: inspecting=%d, unmet=%d, ban threshold=%d; ", s.HnR.Inspecting, s.HnR.Unreached, s.HnR.Limit)
	} else {
		fmt.Fprint(w, "Site H&R: not required by adapter; ")
	}
	fmt.Fprintf(w, "retained pool %s/%s, free pool %s/%s; incomplete=%d/%d\n",
		util.BytesSize(float64(p.Size)), util.BytesSize(float64(o.MaxDiskSize)), util.BytesSize(float64(p.FreeSize)), util.BytesSize(float64(o.FreePoolSize)), p.Downloading, o.MaxDownloading)
	if a.ReadyForBrush(s.Now) {
		fmt.Fprintln(w, "Assessment passed and deadline elapsed; ordinary brush may handle new tasks; retained protection remains")
	}
}

func reclaimBrushSpace(ci client.Client, si site.Site, s Snapshot, required int64, w io.Writer) error {
	result := strategy.PlanSpaceReclaim(s.Client, s.Torrents,
		strategy.GetBrushSiteOptions(si, s.Now), strategy.GetBrushClientOptions(ci), required)
	if len(result.DeleteTorrents) == 0 {
		return nil
	}
	// Recheck live protection and NoDel at the execution boundary, even though
	// the planner only accepts ordinary _brush tasks.
	ci.PurgeCache()
	status, err := ci.GetStatus()
	if err != nil {
		return fmt.Errorf("failed to refresh disk status before space reclamation")
	}
	if status.NoDel {
		return nil
	}
	current, err := ci.GetTorrents("", config.BRUSH_CAT, true)
	if err != nil {
		return fmt.Errorf("failed to verify ordinary brush reclamation targets")
	}
	var hashes []string
	var records []*stats.TorrentStat
	for _, op := range result.DeleteTorrents {
		index := slices.IndexFunc(current, func(t *client.Torrent) bool { return t.InfoHash == op.InfoHash })
		if index < 0 || current[index].Category != config.BRUSH_CAT || strategy.IsBrushProtected(current[index]) ||
			poolOwnsTorrent(current[index], si.GetName(), s.MatchesTracker) {
			continue
		}
		t := current[index]
		hashes = append(hashes, t.InfoHash)
		records = append(records, &stats.TorrentStat{
			Client: ci.GetName(), Site: t.GetSiteFromTag(), InfoHash: t.InfoHash,
			Category: t.Category, Name: t.Name, Atime: t.Atime, Size: t.Size,
			Uploaded: t.Uploaded, Downloaded: t.Downloaded, Msg: "assessment space reclamation: " + op.Msg,
		})
	}
	if len(hashes) == 0 {
		return nil
	}
	if err := client.DeleteTorrentsAuto(ci, hashes); err != nil {
		return fmt.Errorf("ordinary brush space reclamation failed; no new assessment torrent added")
	}
	if config.Get().BrushEnableStats {
		if db, err := stats.NewDb(config.ConfigDir + "/" + config.STATS_FILENAME); err == nil {
			db.AddTorrentStats(s.Now, 1, records)
		}
	}
	fmt.Fprintf(w, "Reclaimed %d eligible ordinary brush tasks; actual free space will be checked before adding\n", len(hashes))
	return nil
}
