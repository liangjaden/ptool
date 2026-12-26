package brush

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/stats"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

var command = &cobra.Command{
	Use:         "brush {client} {site | group}...",
	Annotations: map[string]string{"cobra-prompt-dynamic-suggestions": "brush"},
	Short:       "Brush sites using client.",
	Long:        `Brush sites using client.`,
	Args:        cobra.MatchAll(cobra.MinimumNArgs(2), cobra.OnlyValidArgs),
	RunE:        brush,
}

var (
	dryRun        = false
	addPaused     = false
	ordered       = false
	force         = false
	maxSites      = int64(0)
	reconcileOnly = false
)

func init() {
	command.Flags().BoolVarP(&dryRun, "dry-run", "d", false, "Dry run. Do not actually controlling client")
	command.Flags().BoolVarP(&addPaused, "add-paused", "", false, "Add torrents to client in paused state")
	command.Flags().BoolVar(&reconcileOnly, "reconcile-only", false, "Reconcile existing account-ratio tasks without discovering or adding torrents")
	command.Flags().BoolVarP(&ordered, "ordered", "", false, "Brush sites provided in order")
	command.Flags().BoolVarP(&force, "force", "", false, `Force mode. Ignore "`+config.NOADD_TAG+`" flag tag in client`)
	command.Flags().Int64VarP(&maxSites, "max-sites", "", -1, "Allowed max succcess sites number, -1 == no limit")
	cmd.RootCmd.AddCommand(command)
}

func brush(cmd *cobra.Command, args []string) (err error) {
	clientName := args[0]
	sitenames := config.ParseGroupAndOtherNamesWithoutDeduplicate(args[1:]...)
	clientInstance, err := client.CreateClient(clientName)
	if err != nil {
		return err
	}
	lock, err := acquireBrushClientLock(cmd.Context(), clientName, brushClientLockWait)
	if err != nil {
		return err
	}
	defer lock.Unlock()
	if clientInstance.GetClientConfig().Type == "transmission" {
		log.Warnf("Warning: brush function of transmission client has NOT been tested")
	}
	if !ordered {
		rand.Shuffle(len(sitenames), func(i, j int) { sitenames[i], sitenames[j] = sitenames[j], sitenames[i] })
	}
	return runBrushCycle(common.ClientPhases(cmd.Context(), lock, clientInstance), clientInstance, sitenames, site.CreateSite, cycleOptions{
		DryRun: dryRun, AddPaused: addPaused, Force: force, MaxSites: maxSites, ReconcileOnly: reconcileOnly,
	})
}

// cycleOptions belongs to one invocation. A lifecycle handoff must never inherit
// --force or --add-paused from another command in the same process.
type cycleOptions struct {
	DryRun, AddPaused, Force bool
	AllowIdle                bool
	ReconcileOnly            bool
	MaxSites                 int64
}

// RunAssessmentUpgrade executes one ordinary brushing cycle for this account.
// The caller holds the shared client lock for the entire assessment/handoff;
// reacquiring it here would deadlock. The ordinary planning and mutation gates
// still fetch fresh assessment/H&R proof and retain all protected torrents.
func RunAssessmentUpgrade(ctx context.Context, ci client.Client, si site.Site, preview bool) error {
	if ci == nil || si == nil || si.GetSiteConfig() == nil || !si.GetSiteConfig().UsesAssessment() {
		return fmt.Errorf("assessment upgrade requires an opted-in account and client")
	}
	ci.PurgeCache()
	return runBrushCycle(ctx, ci, []string{si.GetName()}, func(string) (site.Site, error) {
		return si, nil
	}, cycleOptions{DryRun: preview, MaxSites: 1, AllowIdle: true})
}

func runBrushCycle(ctx context.Context, clientInstance client.Client, sitenames []string,
	loadSite func(string) (site.Site, error), options cycleOptions) (err error) {
	dryRun, addPaused, force, maxSites := options.DryRun, options.AddPaused, options.Force, options.MaxSites
	sitenames = util.UniqueSlice(sitenames)
	completedCycles := 0
	var qingwaController *qingwaBrushController
	executeMutation := func(si site.Site, mutate func() error) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return executeBrushMutation(si, func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := qingwaController.beforeMutation(); err != nil {
				return err
			}
			return mutate()
		})
	}
	cntSuccessSite := int64(0)
	cntSkipSite := int64(0)
	cntAddTorrents := int64(0)
	cntDeleteTorrents := int64(0)
	// Successful adds can precede their appearance in the client's snapshot.
	pendingAdditions := map[string]int64{}
	pendingSites := map[string]string{}
	addedRootDirs := map[string]bool{}
siteLoop:
	for i, sitename := range sitenames {
		qingwaController = nil
		if err := ctx.Err(); err != nil {
			return err
		}
		siteInstance, err := loadSite(sitename)
		if err != nil {
			log.Errorf("Failed to get instance of site %s: %v", sitename, err)
			continue
		}
		if source, ok := siteInstance.(site.RatioBrushSource); ok {
			added, ratioErr := runRatioBrush(ctx, clientInstance, source, options)
			if ratioErr != nil {
				return fmt.Errorf("account-ratio brush %s: %w", sitename, ratioErr)
			}
			cntAddTorrents += int64(added)
			cntSuccessSite++ // A valid idle budget/scan is a successful no-op.
			completedCycles++
			if maxSites >= 0 && cntSuccessSite >= maxSites {
				break
			}
			continue
		}
		if options.ReconcileOnly {
			return fmt.Errorf("reconcile-only requires an account-ratio API site")
		}
		if site.QingwaRetentionEnabled(siteInstance.GetSiteConfig()) && siteInstance.GetSiteConfig().BrushQingwaProgress {
			report, progressErr := RunQingwaProgress(ctx, clientInstance, siteInstance, QingwaProgressOptions{DryRun: dryRun, AddPaused: addPaused, Pages: 2}, os.Stderr)
			if progressErr != nil {
				return progressErr
			}
			log.Printf("Qingwa combined progression: mode=%s, points/hour=%.3f, counted-gap=%s, budget=%s", report.Plan.Mode, report.Plan.PointsPerHour, util.BytesSize(float64(report.Plan.CountedDownloadRemaining)), util.BytesSize(float64(report.Plan.DownloadBudget)))
			cntSuccessSite++
			completedCycles++
			if maxSites >= 0 && cntSuccessSite >= maxSites {
				break
			}
			continue
		}
		if ready, reason := brushAssessmentReady(siteInstance); !ready {
			log.Warnf("Skip site %s: %s", sitename, reason)
			cntSkipSite++
			continue
		}
		qingwaController, err = prepareQingwaBrush(ctx, clientInstance, siteInstance, dryRun)
		if err != nil {
			log.Warnf("Skip site %s: %v", sitename, err)
			cntSkipSite++
			continue
		}
		if qingwaController != nil && !qingwaController.decision.AllowBrush {
			// A verified retention hold is a successful scheduled maintenance run.
			cntSuccessSite++
			completedCycles++
			if maxSites >= 0 && cntSuccessSite >= maxSites {
				break
			}
			continue
		}
		log.Printf("Brush client %s site %s", clientInstance.GetName(), sitename)
		status, err := clientInstance.GetStatus()
		if err != nil || status == nil {
			log.Printf("Failed to get client %s status: %v", clientInstance.GetName(), err)
			continue
		}
		noadd := !force && status.NoAdd
		var siteTorrents []*site.Torrent
		if status.UploadSpeedLimit > 0 && (status.UploadSpeedLimit < strategy.SLOW_UPLOAD_SPEED ||
			(float64(status.UploadSpeed)/float64(status.UploadSpeedLimit)) >= strategy.BANDWIDTH_FULL_PERCENT) {
			log.Printf(
				"Client %s upload bandwidth is already full (Up speed/limit: %s/s/%s/s). Do not fetch site new torrents\n",
				clientInstance.GetName(),
				util.BytesSize(float64(status.UploadSpeed)),
				util.BytesSize(float64(status.UploadSpeedLimit)),
			)
		} else if !siteInstance.GetSiteConfig().BrushAllowHr && siteInstance.GetSiteConfig().GlobalHnR {
			log.Printf("Site %s enforces global HnR. Do not fetch site new torrents", sitename)
		} else if noadd {
			log.Printf("Client %s in NoAdd status. Do not fetch site new torrents", clientInstance.GetName())
		} else {
			if lockErr := common.SiteRead(ctx, func() { siteTorrents, err = siteInstance.GetLatestTorrents(true) }); lockErr != nil {
				return lockErr
			}
			var statusErr error
			status, statusErr = clientInstance.GetStatus()
			if statusErr != nil || status == nil {
				return fmt.Errorf("client status unavailable after site scan")
			}
			noadd = !force && status.NoAdd
			if noadd || status.UploadSpeedLimit > 0 && (status.UploadSpeedLimit < strategy.SLOW_UPLOAD_SPEED || float64(status.UploadSpeed)/float64(status.UploadSpeedLimit) >= strategy.BANDWIDTH_FULL_PERCENT) {
				siteTorrents = nil
			}
			if err != nil {
				log.Printf("failed to fetch site %s torrents: %v", sitename, err)
				if options.AllowIdle {
					return fmt.Errorf("upgrade candidate scan failed; retry on the next scheduled cycle")
				}
			}
		}

		clientTorrents, err := clientInstance.GetTorrents("", config.BRUSH_CAT, true)
		if err != nil {
			log.Printf("Failed to get client %s torrents: %v ", clientInstance.GetName(), err)
			continue
		}
		brushSiteOption := strategy.GetBrushSiteOptions(siteInstance, util.Now())
		brushMaxTorrents := clientInstance.GetClientConfig().BrushMaxTorrents
		if siteInstance.GetSiteConfig().BrushAllowAddTorrentsPercent != 0 {
			p := float64(siteInstance.GetSiteConfig().BrushAllowAddTorrentsPercent) / 100.0
			brushMaxTorrents = int64(p * float64(clientInstance.GetClientConfig().BrushMaxTorrents))
		}

		currentSiteTorrents := getTorrentsOfSite(clientTorrents, sitename)
		currentTorrents := len(currentSiteTorrents)
		brushSiteOption.AllowAddTorrents = brushMaxTorrents - int64(currentTorrents)
		// Enforce per-site disk quota if configured
		if siteInstance.GetSiteConfig().BrushMaxDiskSizeValue > 0 {
			var siteTotalSize int64
			for _, t := range currentSiteTorrents {
				// Use total selected size to reflect disk occupancy/reservation
				siteTotalSize += t.Size
			}
			if siteTotalSize >= siteInstance.GetSiteConfig().BrushMaxDiskSizeValue {
				log.Printf("Site %s brush size %s reached limit %s; will remove slow torrents to add better ones",
					sitename,
					util.BytesSize(float64(siteTotalSize)),
					util.BytesSize(float64(siteInstance.GetSiteConfig().BrushMaxDiskSizeValue)))
			}
			log.Printf("Site %s brush size %s / %s (%.0f%%). Torrents: %d / %d, allow %d",
				sitename,
				util.BytesSize(float64(siteTotalSize)),
				util.BytesSize(float64(siteInstance.GetSiteConfig().BrushMaxDiskSizeValue)),
				float64(siteTotalSize)*100/float64(siteInstance.GetSiteConfig().BrushMaxDiskSizeValue),
				currentTorrents, brushMaxTorrents, brushSiteOption.AllowAddTorrents)
		} else {
			log.Printf("Site %s already have %d torrents, max %d, allow %d", sitename,
				currentTorrents, brushMaxTorrents, brushSiteOption.AllowAddTorrents)
		}
		brushClientOption := strategy.GetBrushClientOptions(clientInstance)
		log.Printf(
			"Brush Options: minDiskSpace=%v, slowUploadSpeedTier=%v, torrentUploadSpeedLimit=%v/s,"+
				" maxDownloadingTorrents=%d, maxTorrents=%d, minRatio=%f",
			util.BytesSize(float64(brushClientOption.MinDiskSpace)),
			util.BytesSize(float64(brushClientOption.SlowUploadSpeedTier)),
			util.BytesSize(float64(brushSiteOption.TorrentUploadSpeedLimit)),
			brushClientOption.MaxDownloadingTorrents,
			brushClientOption.MaxTorrents,
			brushClientOption.MinRatio,
		)
		result := strategy.Decide(status, clientTorrents, siteTorrents, brushSiteOption, brushClientOption)
		log.Printf(
			"Current client %s torrents: %d; Download speed / limit: %s/s / %s/s; "+
				"Upload speed / limit: %s/s / %s/s;Free disk space: %s;",
			clientInstance.GetName(),
			len(clientTorrents),
			util.BytesSize(float64(status.DownloadSpeed)),
			util.BytesSize(float64(status.DownloadSpeedLimit)),
			util.BytesSize(float64(status.UploadSpeed)),
			util.BytesSize(float64(status.UploadSpeedLimit)),
			util.BytesSize(float64(status.FreeSpaceOnDisk)),
		)
		log.Printf(
			"Fetched site %s torrents: %d; Client add / modify / pause / stall / delete torrents: %d / %d / %d / %d / %d. Msg: %s",
			siteInstance.GetName(),
			len(siteTorrents),
			len(result.AddTorrents),
			len(result.ModifyTorrents),
			len(result.PauseTorrents),
			len(result.StallTorrents),
			len(result.DeleteTorrents),
			result.Msg,
		)

		// Recheck the current category, protection tags and NoDel immediately
		// before executing a plan that may mutate existing torrents.
		if !dryRun && len(result.DeleteTorrents)+len(result.PauseTorrents)+len(result.StallTorrents)+len(result.ResumeTorrents)+len(result.ModifyTorrents) > 0 {
			clientInstance.PurgeCache()
			status, err = clientInstance.GetStatus()
			if err != nil || status == nil {
				log.Warnf("Skip site %s: cannot refresh client status before applying brush plan: %v", sitename, err)
				continue
			}
			clientTorrents, err = clientInstance.GetTorrents("", config.BRUSH_CAT, true)
			if err != nil {
				log.Warnf("Skip site %s: cannot refresh brush torrents before applying plan: %v", sitename, err)
				continue
			}
		}

		// Promotion stops retain all contents and use a real pause. Recheck
		// completion and user/protection state after any assessment request.
		if !dryRun && len(result.PauseTorrents) > 0 {
			allowed, err := executeMutation(siteInstance, func() error {
				return pauseBrushPromotions(clientInstance, result.PauseTorrents)
			})
			if !allowed || err != nil {
				log.Warnf("Skip site %s after promotion pause failure: %v", sitename, err)
				cntSkipSite++
				continue siteLoop
			}
		}

		// delete
		var deleteTorrentStats []*stats.TorrentStat
		var deleteTorrentInfoHashes []string
		log.Printf("Delete torrents:")
		for _, torrent := range result.DeleteTorrents {
			if status.NoDel {
				log.Warnf("Client %s is in NoDel status; skip planned deletions", clientInstance.GetName())
				break
			}
			clientTorrent := findManagedBrushTorrent(clientTorrents, torrent.InfoHash)
			// double check
			if clientTorrent == nil {
				log.Warnf("Invalid torrent deletion target: %s", torrent.InfoHash)
				continue
			}
			duration := brushSiteOption.Now - clientTorrent.Atime
			log.Printf("Torrent %s (%v): %v", torrent.Name, torrent.InfoHash, torrent.Msg)
			log.Printf("Total Dl / Up: %s / %s; Lifespan: %s; Average lifespan Dl / Up speed: %s/s / %s/s",
				util.BytesSize(float64(clientTorrent.Downloaded)),
				util.BytesSize(float64(clientTorrent.Uploaded)),
				util.GetDurationString(duration),
				util.BytesSize(float64(clientTorrent.Downloaded)/float64(duration)),
				util.BytesSize(float64(clientTorrent.Uploaded)/float64(duration)),
			)
			deleteTorrentStats = append(deleteTorrentStats, &stats.TorrentStat{
				Client:     clientInstance.GetName(),
				Site:       clientTorrent.GetSiteFromTag(),
				InfoHash:   clientTorrent.InfoHash,
				Category:   clientTorrent.Category,
				Name:       clientTorrent.Name,
				Atime:      clientTorrent.Atime,
				Size:       clientTorrent.Size,
				Uploaded:   clientTorrent.Uploaded,
				Downloaded: clientTorrent.Downloaded,
				Msg:        torrent.Msg,
			})
			deleteTorrentInfoHashes = append(deleteTorrentInfoHashes, clientTorrent.InfoHash)
		}
		if !dryRun && !status.NoDel && len(deleteTorrentInfoHashes) > 0 {
			allowed, err := executeMutation(siteInstance, func() error {
				var refreshErr error
				deleteTorrentInfoHashes, refreshErr = refreshBrushMutationTargets(clientInstance, siteInstance, deleteTorrentInfoHashes, true)
				if refreshErr != nil {
					return refreshErr
				}
				deleteTorrentStats = slices.DeleteFunc(deleteTorrentStats, func(st *stats.TorrentStat) bool {
					return !slices.Contains(deleteTorrentInfoHashes, st.InfoHash)
				})
				if len(deleteTorrentInfoHashes) == 0 {
					return nil
				}
				return client.DeleteTorrentsAuto(clientInstance, deleteTorrentInfoHashes)
			})
			if !allowed {
				log.Warnf("Skip site %s: %v", sitename, err)
				cntSkipSite++
				continue siteLoop
			}
			log.Printf("Delete torrents result: error=%v", err)
			if err != nil {
				// A rejected/partial deletion cannot fund any part of this plan.
				cntSkipSite++
				continue siteLoop
			}
			if err == nil {
				cntDeleteTorrents += int64(len(deleteTorrentInfoHashes))
				if config.Get().BrushEnableStats {
					if writeErr := stats.AppendTorrentStats(filepath.Join(config.ConfigDir, config.STATS_FILENAME), brushSiteOption.Now, 1, deleteTorrentStats); writeErr != nil {
						log.Warnf("Cannot append brush statistics: %v", writeErr)
					}
				}
				// Learn k_site from deleted torrents using lifetime avg upload speed and recorded demand at add time
				for _, st := range deleteTorrentStats {
					if st.Site == "" || st.Atime <= 0 {
						continue
					}
					dur := brushSiteOption.Now - st.Atime
					if dur <= 0 || st.Uploaded <= 0 {
						continue
					}
					avgUp := st.Uploaded / dur
					ct := findManagedBrushTorrent(clientTorrents, st.InfoHash)
					if ct == nil || ct.Meta == nil {
						continue
					}
					dm := ct.Meta["bdm"]
					if dm <= 0 {
						continue
					}
					stats.LearnKSite(st.Site, st.Atime, dm, avgUp)
				}
			}
		}

		// stall
		for _, torrent := range result.StallTorrents {
			if findManagedBrushTorrent(clientTorrents, torrent.InfoHash) == nil {
				continue
			}
			log.Printf("Stall client %s torrent: %v / %v / %v",
				clientInstance.GetName(), torrent.Name, torrent.InfoHash, torrent.Msg)
			if dryRun {
				continue
			}
			allowed, err := executeMutation(siteInstance, func() error {
				targets, err := refreshBrushMutationTargets(clientInstance, siteInstance, []string{torrent.InfoHash}, false)
				if err != nil || len(targets) == 0 {
					return err
				}
				return clientInstance.ModifyTorrent(torrent.InfoHash, &client.TorrentOption{
					DownloadSpeedLimit: strategy.STALL_DOWNLOAD_SPEED,
				}, torrent.Meta)
			})
			if !allowed {
				log.Warnf("Skip site %s: %v", sitename, err)
				cntSkipSite++
				continue siteLoop
			}
			log.Printf("Stall torrent result: error=%v", err)
		}

		// resume
		if len(result.ResumeTorrents) > 0 {
			var resumeInfoHashes []string
			for _, torrent := range result.ResumeTorrents {
				if findManagedBrushTorrent(clientTorrents, torrent.InfoHash) == nil {
					continue
				}
				resumeInfoHashes = append(resumeInfoHashes, torrent.InfoHash)
				log.Printf("Resume client %s torrent: %v / %v / %v",
					clientInstance.GetName(), torrent.Name, torrent.InfoHash, torrent.Msg)
			}
			if !dryRun && len(resumeInfoHashes) > 0 {
				allowed, err := executeMutation(siteInstance, func() error {
					var refreshErr error
					resumeInfoHashes, refreshErr = refreshBrushMutationTargets(clientInstance, siteInstance, resumeInfoHashes, false)
					if refreshErr != nil || len(resumeInfoHashes) == 0 {
						return refreshErr
					}
					return clientInstance.ResumeTorrents(resumeInfoHashes)
				})
				if !allowed {
					log.Warnf("Skip site %s: %v", sitename, err)
					cntSkipSite++
					continue siteLoop
				}
				log.Printf("Resume torrents result: error=%v", err)
			}
		}

		// modify
		for _, torrent := range result.ModifyTorrents {
			if findManagedBrushTorrent(clientTorrents, torrent.InfoHash) == nil {
				continue
			}
			log.Printf("Modify client %s torrent: %v / %v / %v / %v ",
				clientInstance.GetName(), torrent.Name, torrent.InfoHash, torrent.Msg, torrent.Meta)
			if dryRun {
				continue
			}
			allowed, err := executeMutation(siteInstance, func() error {
				targets, err := refreshBrushMutationTargets(clientInstance, siteInstance, []string{torrent.InfoHash}, false)
				if err != nil || len(targets) == 0 {
					return err
				}
				return clientInstance.ModifyTorrent(torrent.InfoHash, nil, torrent.Meta)
			})
			if !allowed {
				log.Warnf("Skip site %s: %v", sitename, err)
				cntSkipSite++
				continue siteLoop
			}
			log.Printf("Modify torrent result: error=%v", err)
		}

		// add
		cndAddTorrents := 0
		for _, torrent := range result.AddTorrents {
			log.Printf("Add site %s torrent to client %s: %s / %s / %v",
				siteInstance.GetName(), clientInstance.GetName(), torrent.Name, torrent.Msg, torrent.Meta)
			if dryRun {
				continue
			}
			var torrentdata []byte
			if lockErr := common.SiteRead(ctx, func() { torrentdata, _, _, err = siteInstance.DownloadTorrent(torrent.DownloadUrl) }); lockErr != nil {
				return lockErr
			}
			if err != nil {
				log.Printf("Failed to download: %s. Skip \n", err)
				continue
			}
			tinfo, err := torrentutil.ParseTorrent(torrentdata)
			if err != nil {
				continue
			}
			if pendingAdditions[tinfo.InfoHash] > 0 {
				log.Printf("Already added in this brush batch. skip\n")
				continue
			}
			currentStatus, snapshot, available, err := refreshBrushAdditionSpace(clientInstance, pendingAdditions, brushClientOption.MinDiskSpace)
			if err != nil {
				log.Warnf("Cannot refresh actual space before adding %s: %v", torrent.Name, err)
				continue
			}
			if !force && currentStatus.NoAdd {
				noadd = true
				log.Warnf("Client %s is in NoAdd status; stop adding", clientInstance.GetName())
				break
			}
			if slices.ContainsFunc(snapshot, func(t *client.Torrent) bool { return t != nil && t.InfoHash == tinfo.InfoHash }) {
				log.Printf("Already existing in client. skip\n")
				continue
			}
			if tinfo.Size <= 0 || tinfo.Size > available {
				log.Warnf("Skip %s: actual torrent size %s exceeds confirmed available space %s after unfinished downloads and reserve", torrent.Name,
					util.BytesSize(float64(tinfo.Size)), util.BytesSize(float64(available)))
				continue
			}
			if brushContentRootExists(clientInstance, addedRootDirs, tinfo) {
				log.Printf("torrent rootpath %s existing in client. skip\n", tinfo.RootDir)
				continue
			}
			log.Printf("torrent info: %s\n", tinfo.InfoHash)
			cndAddTorrents++
			tags := []string{client.GenerateTorrentTagFromSite(siteInstance.GetName())}
			if tinfo.IsPrivate() {
				tags = append(tags, config.PRIVATE_TAG)
			} else {
				tags = append(tags, config.PUBLIC_TAG)
			}
			protectHR := brushAdditionNeedsHRProtection(siteInstance.GetSiteConfig(), torrent, siteTorrents)
			if protectHR {
				tags = append(tags, config.HR_TAG, config.TORRENT_NODEL_TAG)
			}
			if siteInstance.GetSiteConfig().UsesAssessment() {
				// Only this newly admitted task receives handoff provenance. The
				// execution gate below must still approve the latest site state.
				tags = append(tags, client.AssessmentGraduatedBrushTag)
			}
			torrentOption := &client.TorrentOption{
				Name:                 torrent.Name,
				Pause:                addPaused,
				Category:             config.BRUSH_CAT,
				Tags:                 tags,
				UploadSpeedLimit:     siteInstance.GetSiteConfig().TorrentUploadSpeedLimitValue,
				DisableSeedingLimits: protectHR,
			}
			if !dryRun {
				submitted := false
				allowed, addErr := executeMutation(siteInstance, func() error {
					// Preserve unseen account reservations before the space refresh
					// reconciles pending hashes against a newer client snapshot.
					if err := qingwaController.verifyAddition(tinfo.Size, pendingAdditions); err != nil {
						return err
					}
					latest, freshErr := verifyBrushAddition(clientInstance, pendingAdditions, pendingSites, addedRootDirs,
						tinfo, torrent.Meta, brushSiteOption, brushClientOption, brushMaxTorrents, force)
					if latest != nil && !force && latest.NoAdd {
						noadd = true
					}
					if freshErr != nil {
						return freshErr
					}
					submitted = true
					return clientInstance.AddTorrent(torrentdata, torrentOption, torrent.Meta)
				})
				if !allowed {
					log.Warnf("Skip site %s: %v", sitename, addErr)
					cntSkipSite++
					continue siteLoop
				}
				err = addErr
				log.Printf("Add torrent result: error=%v", err)
				if submitted && err != nil {
					// A timeout/rejection may follow partial acceptance. Do not
					// submit anything else until a later fresh cycle reconciles it.
					return fmt.Errorf("brush submission failed; stop to preserve uncertain client reservations: %w", err)
				}
				if err == nil {
					pendingAdditions[tinfo.InfoHash] = tinfo.Size
					pendingSites[tinfo.InfoHash] = sitename
					for _, root := range tinfo.RootFiles() {
						addedRootDirs[root] = true
					}
					cntAddTorrents++
				}
				if noadd {
					break
				}
			}
		}

		completedCycles++
		if len(result.AddTorrents) > 0 {
			cntSuccessSite++
		} else {
			cntSkipSite++
		}
		if noadd {
			log.Printf("Client in NoAdd status. Skip follow sites.")
			cntSkipSite += int64(len(sitenames) - 1 - i)
			break
		}
		if maxSites >= 0 && cntSuccessSite >= maxSites {
			log.Printf("MaxSites reached. Stop brushing.")
			cntSkipSite += int64(len(sitenames) - 1 - i)
			break
		}
		if !result.CanAddMore {
			log.Printf("Client capacity is full. Stop brushing.")
			cntSkipSite += int64(len(sitenames) - 1 - i)
			break
		}
		if i < len(sitenames)-1 && (len(result.AddTorrents) > 0 || len(result.ModifyTorrents) > 0 ||
			len(result.DeleteTorrents) > 0 || len(result.PauseTorrents) > 0 || len(result.StallTorrents) > 0) {
			clientInstance.PurgeCache()
			util.Sleep(3)
		}
	}

	fmt.Printf("Finish brushing %d sites: successSites=%d, skipSites=%d; Added / Deleted torrents: %d / %d\n",
		len(sitenames), cntSuccessSite, cntSkipSite, cntAddTorrents, cntDeleteTorrents)
	if cntSuccessSite == 0 && !(options.AllowIdle && completedCycles > 0) {
		return fmt.Errorf("no sites successed")
	}
	return nil
}

func getTorrentsOfSite(torrents []*client.Torrent, siteName string) []*client.Torrent {
	var ret []*client.Torrent
	for _, torrent := range torrents {
		if torrent.GetSiteFromTag() == siteName {
			ret = append(ret, torrent)
		}
	}
	return ret
}

func findManagedBrushTorrent(torrents []*client.Torrent, infoHash string) *client.Torrent {
	for _, torrent := range torrents {
		if torrent != nil && torrent.InfoHash == infoHash && torrent.Category == config.BRUSH_CAT && !strategy.IsBrushProtected(torrent) {
			return torrent
		}
	}
	return nil
}

// A newly accepted torrent remains locally reserved until a fresh complete
// snapshot includes it. At that point UnfinishedSize accounts for its remainder
// and actual free space already reflects the bytes written to disk.
func refreshBrushAdditionSpace(clientInstance client.Client, pending map[string]int64, reserve int64) (*client.Status, []*client.Torrent, int64, error) {
	clientInstance.PurgeCache()
	status, err := clientInstance.GetStatus()
	if err != nil {
		return nil, nil, 0, err
	}
	if status == nil {
		return nil, nil, 0, fmt.Errorf("client returned no status")
	}
	torrents, err := clientInstance.GetTorrents("", "", true)
	if err != nil {
		return nil, nil, 0, err
	}
	for _, torrent := range torrents {
		if torrent != nil && pending[torrent.InfoHash] > 0 &&
			torrent.Size == pending[torrent.InfoHash] && torrent.SizeTotal == torrent.Size &&
			torrent.SizeCompleted >= 0 && torrent.SizeCompleted <= torrent.Size {
			delete(pending, torrent.InfoHash)
		}
	}
	available := client.DownloadSpaceAvailable(status, reserve)
	for _, size := range pending {
		available = max(int64(0), available-max(int64(0), size))
	}
	return status, torrents, available, nil
}

func brushAdditionNeedsHRProtection(siteConfig *config.SiteConfigStruct, candidate strategy.AlgorithmAddTorrent, sourceTorrents []*site.Torrent) bool {
	if siteConfig == nil {
		return true
	}
	if !siteConfig.UsesAssessment() {
		return false
	}
	if siteConfig.GlobalHnR {
		return true
	}
	found := false
	for _, torrent := range sourceTorrents {
		if torrent != nil && torrent.DownloadUrl == candidate.DownloadUrl {
			found = true
			if torrent.HasHnR {
				return true
			}
		}
	}
	return !found && siteConfig.BrushAllowHr
}

// verifyBrushAdditionSpace follows the final site proof with a fresh complete
// client snapshot. Neither completed checks nor planned deletion proceeds are
// reused as spendable space after the site request.
func verifyBrushAdditionSpace(ci client.Client, pending map[string]int64, reserve int64, info *torrentutil.TorrentMeta, forceNoAdd bool) (*client.Status, error) {
	status, torrents, available, err := refreshBrushAdditionSpace(ci, pending, reserve)
	if err != nil {
		return nil, fmt.Errorf("cannot refresh client space after assessment verification")
	}
	if !forceNoAdd && status.NoAdd {
		return status, fmt.Errorf("client entered NoAdd after assessment verification")
	}
	if slices.ContainsFunc(torrents, func(t *client.Torrent) bool { return t != nil && t.InfoHash == info.InfoHash }) {
		return status, fmt.Errorf("torrent already exists after assessment verification")
	}
	if info.Size <= 0 || info.Size > available {
		return status, fmt.Errorf("insufficient confirmed client space after assessment verification")
	}
	if ci.TorrentRootPathExists(info.RootDir) {
		return status, fmt.Errorf("torrent root path already exists after assessment verification")
	}
	return status, nil
}
