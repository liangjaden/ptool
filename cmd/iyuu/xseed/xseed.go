package xseed

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"github.com/sagan/ptool/util/torrentutil"
)

var siteBatch int
var parallelSites bool
var skipTargets string
var smallestFirst, trustMatchingPieces, includeBrush bool

var command = &cobra.Command{
	Use:         "xseed {client}...",
	Annotations: map[string]string{"cobra-prompt-dynamic-suggestions": "iyuu.xseed"},
	Short:       "Cross seed using iyuu API.",
	Long: `Cross seed using iyuu API.
By default it will add xseed torrents from All sites unless --include-sites or --exclude-sites flag is set.
New tasks are paused and hash checked by default. They start only after this run observes
a full payload check completing; otherwise _xseed_pending tasks remain paused
for inspection in the client.`,
	Args: cobra.MatchAll(cobra.MinimumNArgs(1), cobra.OnlyValidArgs),
	RunE: xseed,
}

var (
	dryRun             = false
	addPaused          = false
	check              = false
	slowMode           = false
	newOnly            bool
	checkWait          time.Duration
	maxXseedTorrents   = int64(0)
	maxConsecutiveFail = int64(0)
	includeSites       = ""
	excludeSites       = ""
	category           = ""
	addCategory        = ""
	addTags            = ""
	tag                = ""
	filter             = ""
	minTorrentSizeStr  = ""
	maxTorrentSizeStr  = ""
	iyuuRequestServer  = ""
)

func init() {
	command.Flags().IntVar(&siteBatch, "site-batch", 0, "Limit each site to this many metadata attempts per parallel pass (0 unlimited)")
	command.Flags().BoolVar(&parallelSites, "parallel-sites", false, "Fetch independently per site for one --new-only client")
	command.Flags().StringVar(&skipTargets, "skip-targets-file", "", "Previously managed hashes; do not re-add deleted tasks")
	command.Flags().StringVar(&scheduledScan, "scan", "", "Scheduled discovery: delta or full")
	command.Flags().BoolVar(&pendingOnly, "pending-only", false, "Recheck only managed, paused pending tasks from the local cache")
	command.Flags().BoolVar(&includeBrush, "include-brush", false, "Also include completed _brush sources")
	command.Flags().BoolVar(&trustMatchingPieces, "trust-matching-pieces", false, "Trust complete source when all v1 piece hashes and ordered files match; otherwise recheck")
	command.Flags().BoolVar(&smallestFirst, "smallest-first", false, "Check smaller sources first")
	command.Flags().BoolVar(&newOnly, "new-only", false, "Leave all existing client tasks untouched")
	command.Flags().DurationVar(&checkWait, "check-wait", 0, "Maximum extended wait for payload verification per task")
	command.Flags().BoolVarP(&slowMode, "slow", "", false, "Slow mode. wait after handling each xseed torrent")
	command.Flags().BoolVarP(&dryRun, "dry-run", "d", false, "Dry run. Do NOT actually add xseed torrents to client")
	command.Flags().BoolVarP(&addPaused, "add-paused", "", false, "Add xseed torrents to client in paused state")
	command.Flags().BoolVarP(&check, "check", "", false, "Recheck existing pending xseeds too; new xseeds default to full checking")
	command.Flags().Int64VarP(&maxXseedTorrents, "max-torrents", "", -1,
		"Number limit of xseed torrents added. -1 == no limit")
	command.Flags().Int64VarP(&maxConsecutiveFail, "max-consecutive-fail", "", 3,
		"After consecutive fails to download torrent from a site of this times, will skip that site afterwards. "+
			"Note a 404 error does NOT count as a fail. -1 = no limit (never skip)")
	command.Flags().StringVarP(&includeSites, "include-sites", "", "",
		"Only add xseed torrents from these sites or groups (comma-separated)")
	command.Flags().StringVarP(&excludeSites, "exclude-sites", "", "",
		"Do NOT add xseed torrents from these sites or groups (comma-separated)")
	command.Flags().StringVarP(&category, "category", "", "", constants.HELP_ARG_CATEGORY_XSEED)
	command.Flags().StringVarP(&tag, "tag", "", "", constants.HELP_ARG_TAG_XSEED)
	command.Flags().StringVarP(&filter, "filter", "", "", "Only xseed torrents which name contains this")
	command.Flags().StringVarP(&addCategory, "add-category", "", "",
		"Manually set category of added xseed torrent. By Default it uses the original torrent's")
	command.Flags().StringVarP(&addTags, "add-tags", "", "", "Set tags of added xseed torrent (comma-separated)")
	command.Flags().StringVarP(&minTorrentSizeStr, "min-torrent-size", "", "1GiB",
		"Torrents with size smaller than (<) this value will NOT be xseeded. -1 == no limit")
	command.Flags().StringVarP(&maxTorrentSizeStr, "max-torrent-size", "", "-1",
		"Torrents with size larger than (>) this value will NOT be xseeded. -1 == no limit")
	cmd.AddEnumFlagP(command, &iyuuRequestServer, "request-server", "",
		common.YesNoAutoFlag("Whether or not send request to iyuu server to update local xseed db"))
	iyuu.Command.AddCommand(command)
}

func xseed(cmd *cobra.Command, args []string) error {
	if siteBatch < 0 || (siteBatch > 0 && !parallelSites) {
		return fmt.Errorf("invalid per-site batch limit")
	}
	if parallelSites && (!newOnly || check || pendingOnly || len(args) != 1) {
		return fmt.Errorf("--parallel-sites requires one --new-only client without rechecks")
	}
	if config.Get().IyuuToken == "" {
		return fmt.Errorf("you must config iyuuToken in ptool.toml to use iyuu functions")
	}

	if scheduledScan != "" && (scheduledScan != "delta" && scheduledScan != "full" || pendingOnly || !newOnly || iyuuRequestServer == "no" || len(args) != 1) {
		return fmt.Errorf("invalid scheduled scan options")
	}
	if pendingOnly && (len(args) != 1 || dryRun || scheduledScan != "") {
		return fmt.Errorf("pending-only requires one client and no scan")
	}
	includeSitesMode := false
	includeSitesFlag := map[string]bool{}
	excludeSitesFlag := map[string]bool{}
	if maxXseedTorrents == 0 {
		return fmt.Errorf("--max-torrents must be positive or -1")
	}
	if includeSites != "" && excludeSites != "" {
		return fmt.Errorf("--include-sites and --exclude-sites flags can NOT be both set")
	}
	if includeSites != "" {
		includeSitesMode = true
		sites := config.ParseGroupAndOtherNames(util.SplitCsv(includeSites)...)
		for _, site := range sites {
			includeSitesFlag[site] = true
		}
	} else if excludeSites != "" {
		sites := config.ParseGroupAndOtherNames(util.SplitCsv(excludeSites)...)
		for _, site := range sites {
			excludeSitesFlag[site] = true
		}
	}
	minTorrentSize, _ := util.RAMInBytes(minTorrentSizeStr)
	maxTorrentSize, _ := util.RAMInBytes(maxTorrentSizeStr)
	filter = strings.ToLower(filter)
	var fixedTags []string
	if addTags != "" {
		fixedTags = util.SplitCsv(addTags)
	}

	ignored := map[string]bool{}
	if skipTargets != "" {
		data, err := os.ReadFile(skipTargets)
		if err != nil {
			return err
		}
		for _, hash := range strings.Fields(string(data)) {
			if !client.IsValidInfoHash(hash) {
				return fmt.Errorf("invalid history hash")
			}
			ignored[hash] = true
		}
	}
	clientNames := args
	clientInstanceMap := map[string]client.Client{} // clientName => clientInstance
	clientInfoHashesMap := map[string][]string{}
	reqInfoHashes := []string{}
	inventory := map[string]map[string]int64{}

	cntCandidateTargetTorrents := int64(0)
	cntTargetTorrents := int64(0)
	cntXseedTorrents := int64(0)
	cntSucccessXseedTorrents := int64(0)
	cntPendingXseedTorrents := int64(0)
	errorCnt := 0

	for _, clientName := range clientNames {
		clientInstance, err := client.CreateClient(clientName)
		if err != nil {
			return fmt.Errorf("failed to create client: %w", err)
		}
		clientInstanceMap[clientName] = clientInstance

		torrents, err := clientInstance.GetTorrents("", "", true)
		if parallelSites || scheduledScan != "" || pendingOnly {
			for attempt := 1; attempt <= 2 && (err != nil || len(torrents) == 0); attempt++ {
				fmt.Printf("InventoryRetry attempt=%d\n", attempt)
				select {
				case <-cmd.Context().Done():
					return cmd.Context().Err()
				case <-time.After(time.Duration(attempt*3) * time.Second):
				}
				clientInstance.PurgeCache()
				torrents, err = clientInstance.GetTorrents("", "", true)
			}
			if err != nil || len(torrents) == 0 {
				fmt.Println("InventoryUnavailable")
				return fmt.Errorf("client inventory unavailable")
			}
		}
		if err != nil {
			log.Errorf("client %s failed to get torrents: %v", clientName, err)
			continue
		} else {
			log.Tracef("client %s has %d torrents", clientName, len(torrents))
		}
		inventory[clientName] = map[string]int64{}
		for _, t := range torrents {
			inventory[clientName][t.InfoHash] = t.Size
		}
		if !dryRun {
			if err := recordInventoryBindings(cmd.Context(), clientName, torrents); err != nil {
				return fmt.Errorf("record IYUU binding inventory for %s: %w", clientName, err)
			}
		}
		// Pending review is a read-only qB maintenance path, but it still has a
		// complete inventory. Record that inventory before reviewing held tasks so
		// demand-driven reclaim can use the binding ledger even while new writes
		// remain behind the review gate.
		if pendingOnly {
			return reviewPending(cmd.Context(), clientInstance, clientName, torrents)
		}
		sort.Slice(torrents, func(i, j int) bool {
			if torrents[i].Size != torrents[j].Size {
				if smallestFirst {
					return torrents[i].Size < torrents[j].Size
				}
				return torrents[i].Size > torrents[j].Size
			}
			a, b := 0, 0
			if torrents[i].HasTag(config.XSEED_TAG) {
				a = 1
			}
			if torrents[j].HasTag(config.XSEED_TAG) {
				b = 1
			}
			if a != b {
				return a < b
			}
			if torrents[i].Atime != torrents[j].Atime {
				return torrents[i].Atime < torrents[j].Atime
			}
			return torrents[i].TrackerDomain < torrents[j].TrackerDomain
		})
		infoHashes := []string{}
		for _, torrent := range torrents {
			if category != "" {
				if category == constants.NONE {
					if torrent.Category != "" {
						continue
					}
				} else if torrent.Category != category {
					continue
				}
			} else if strings.HasPrefix(torrent.Category, "_") && !(includeBrush && torrent.Category == "_brush") {
				continue
			}
			if torrent.HasTag(config.NOXSEED_TAG) {
				continue
			}
			if tag != "" {
				if tag == constants.NONE {
					if len(torrent.Tags) > 0 {
						continue
					}
				} else if !torrent.HasAnyTag(tag) {
					continue
				}
			}
			if torrent.State != "seeding" || !torrent.IsFullComplete() ||
				(minTorrentSize >= 0 && torrent.Size < minTorrentSize) ||
				(maxTorrentSize >= 0 && torrent.Size > maxTorrentSize) {
				continue
			}
			if filter != "" && !strings.Contains(torrent.Name, filter) {
				continue
			}
			infoHashes = append(infoHashes, torrent.InfoHash)
			reqInfoHashes = append(reqInfoHashes, torrent.InfoHash)
			cntCandidateTargetTorrents++
		}
		clientInfoHashesMap[clientName] = infoHashes
	}

	if cntCandidateTargetTorrents == 0 {
		if parallelSites {
			fmt.Println("InventoryUnavailable")
			return fmt.Errorf("no eligible sources; preserve queue")
		}
		fmt.Println("No candidate torrents to xseed.")
		return nil
	}

	reqInfoHashes = util.UniqueSlice(reqInfoHashes)
	slices.Sort(reqInfoHashes)
	allowed := func(name string) bool {
		return name != "" && ((!includeSitesMode && !excludeSitesFlag[name]) || (includeSitesMode && includeSitesFlag[name]))
	}
	var names []string
	for _, local := range config.Get().SitesEnabled {
		if allowed(local.GetName()) {
			names = append(names, local.GetName())
		}
	}
	if len(names) == 0 {
		return fmt.Errorf("no enabled destination sites")
	}
	slices.Sort(names)
	scope := util.Sha1String(strings.Join(names, ",") + "|" + strings.Join(reqInfoHashes, ","))
	doRequestServer := false
	if iyuuRequestServer == "auto" {
		var lastUpdateTime, lastScope iyuu.Meta
		iyuu.Db().Where("key = ?", "queryScope").Find(&lastScope)
		iyuu.Db().Where("key = ?", "lastUpdateTime").First(&lastUpdateTime)
		if lastScope.Value != scope || lastUpdateTime.Value == "" || util.Now()-util.ParseInt(lastUpdateTime.Value) >= 7200 {
			doRequestServer = true
		} else {
			log.Tracef("Fetched iyuu xseed data recently. Do not fetch this time")
		}
	} else if iyuuRequestServer == "yes" {
		doRequestServer = true
	}
	if scheduledScan != "" {
		if err := scanScheduled(scheduledScan, reqInfoHashes, names, scope, allowed); err != nil {
			return err
		}
	} else if doRequestServer {
		if err := updateIyuuDatabase(config.Get().IyuuToken, reqInfoHashes, scope, allowed); err != nil {
			return err
		}
	}

	var sites []iyuu.Site
	var clientTorrents []*iyuu.Torrent
	var clientTorrentsMap = map[string][]*iyuu.Torrent{} // targetInfoHash => iyuuTorrent
	if err := iyuu.Db().Find(&sites).Error; err != nil {
		return err
	}
	if err := iyuu.Db().Where("target_info_hash in ?", reqInfoHashes).Find(&clientTorrents).Error; err != nil {
		return err
	}
	site2LocalMap, err := iyuu.ResolveIyuu2LocalSiteMap(sites, config.Get().SitesEnabled)
	if err != nil {
		return fmt.Errorf("resolve IYUU site ownership: %w", err)
	}
	log.Tracef("iyuu->ptool site map: %v; clientTorrents: len=%d", site2LocalMap, len(clientTorrents))
	for _, torrent := range clientTorrents {
		list := clientTorrentsMap[torrent.TargetInfoHash]
		list = append(list, torrent)
		clientTorrentsMap[torrent.TargetInfoHash] = list
	}

	if dryRun {
		for _, name := range clientNames {
			counts := map[string]int{}
			sizes := map[string]int64{}
			matched := 0
			for _, h := range clientInfoHashesMap[name] {
				hit := false
				for _, r := range clientTorrentsMap[h] {
					dest := site2LocalMap[r.Sid]
					if _, exists := inventory[name][r.InfoHash]; exists || !allowed(dest) {
						continue
					}
					if maxXseedTorrents > 0 && cntXseedTorrents >= maxXseedTorrents {
						break
					}
					counts[dest]++
					sizes[dest] += inventory[name][h]
					cntXseedTorrents++
					hit = true
				}
				if hit {
					matched++
				}
			}
			fmt.Printf("Dry run %s: sources=%d matched=%d (unverified)\n", name, len(clientInfoHashesMap[name]), matched)
			for _, dest := range names {
				fmt.Printf("%s candidates=%d logical_GiB=%.2f\n", dest, counts[dest], float64(sizes[dest])/(1<<30))
			}
		}
		return nil
	}
	if parallelSites {
		name := clientNames[0]
		queues := map[string][]*iyuu.Torrent{}
		for _, h := range clientInfoHashesMap[name] {
			for _, r := range clientTorrentsMap[h] {
				dest := site2LocalMap[r.Sid]
				if _, exists := inventory[name][r.InfoHash]; !exists && !ignored[r.InfoHash] && allowed(dest) {
					queues[dest] = append(queues[dest], r)
				}
			}
		}
		if err := applyQueues(cmd.Context(), name, clientInstanceMap[name], queues, fixedTags); err != nil {
			return err
		}
		fmt.Println("QueueComplete")
		return nil
	}
	siteInstancesMap := map[string]site.Site{}
	siteConsecutiveFails := map[string]int64{}
	blocked := map[string]bool{}
mainloop:
	for i, clientName := range clientNames {
		log.Printf("Start xseeding client (%d/%d) %s", i+1, len(clientName), clientName)
		clientInstance := clientInstanceMap[clientName]
		cnt := len(clientInfoHashesMap[clientName])
		for i, infoHash := range clientInfoHashesMap[clientName] {
			if err := cmd.Context().Err(); err != nil {
				return err
			}
			if i > 0 && slowMode && !newOnly {
				util.Sleep(3)
			}
			xseedTorrents := clientTorrentsMap[infoHash]
			if len(xseedTorrents) == 0 {
				log.Debugf("torrent %s skipped or has no xseed candidates", infoHash)
				continue
			} else {
				log.Debugf("torrent %s has %d xseed candidates", infoHash, len(xseedTorrents))
			}
			targetTorrent, err := client.ReadTorrentFresh(clientInstance, infoHash)
			if err != nil || targetTorrent == nil {
				log.Errorf("Failed to get target torrent %s info from client: %v", infoHash, err)
				continue
			}
			cntTargetTorrents++
			log.Tracef("client torrent (%d/%d) %s: name=%s, savePath=%s",
				i+1, cnt,
				targetTorrent.InfoHash, targetTorrent.Name, targetTorrent.SavePath,
			)
			targetTorrentContentFiles, err := clientInstance.GetTorrentContents(infoHash)
			if err != nil {
				log.Tracef("Failed to get target torrent %s contents from client: %v", infoHash, err)
				continue
			}
			if newOnly && (targetTorrent.State != "seeding" || !targetTorrent.IsFullComplete() || targetTorrent.HasTag(config.NOXSEED_TAG)) {
				continue
			}
			if newOnly && slices.ContainsFunc(targetTorrentContentFiles, func(f *client.TorrentContentFile) bool { return f == nil || f.Ignored || !f.Complete }) {
				continue
			}
			for _, xseedTorrent := range xseedTorrents {
				if ignored[xseedTorrent.InfoHash] {
					continue
				}
				if newOnly {
					if _, exists := inventory[clientName][xseedTorrent.InfoHash]; exists {
						continue
					}
				}
				clientExistingTorrent, err := client.ReadTorrentFresh(clientInstance, xseedTorrent.InfoHash)
				if err != nil {
					log.Errorf("Failed to get client existing torrent info for %s", xseedTorrent.InfoHash)
					continue
				}
				sitename := site2LocalMap[xseedTorrent.Sid]
				if sitename == "" {
					log.Tracef("torrent %s xseed candidate torrent %s site sid %d not found in local",
						infoHash, xseedTorrent.InfoHash, xseedTorrent.Sid,
					)
					continue
				}
				if (includeSitesMode && !includeSitesFlag[sitename]) || (!includeSitesMode && excludeSitesFlag[sitename]) {
					log.Tracef("skip site %s torrent", sitename)
					continue
				}
				if suppressed, suppressErr := iyuu.BindingSuppressed(clientName, sitename, xseedTorrent.InfoHash, time.Now().Unix()); suppressErr != nil {
					log.Errorf("failed to read IYUU binding suppression for %s: %v", sitename, suppressErr)
					continue
				} else if suppressed {
					log.Debugf("skip detached IYUU binding %s/%s during cooldown", sitename, xseedTorrent.InfoHash)
					continue
				}
				if blocked[sitename] || (maxConsecutiveFail >= 0 && siteConsecutiveFails[sitename] >= maxConsecutiveFail) {
					log.Debugf("Skip site %s torrent %s as this site has failed too much times", sitename, xseedTorrent.InfoHash)
					continue
				}
				if newOnly && clientExistingTorrent != nil {
					continue
				}
				if clientExistingTorrent != nil && (!check || !clientExistingTorrent.HasTag(client.XseedPendingTag)) {
					log.Tracef("xseed candidate %s already existed in client", xseedTorrent.InfoHash)
					if !dryRun {
						err := common.WithXseedClientLock(cmd.Context(), clientName, func() error {
							fresh, err := client.ReadTorrentFresh(clientInstance, xseedTorrent.InfoHash)
							if err != nil {
								return err
							}
							if fresh == nil {
								return fmt.Errorf("existing xseed disappeared before tag update")
							}
							clientExistingTorrent = fresh

							tags := []string{}
							if !clientExistingTorrent.HasTag(config.XSEED_TAG) {
								tags = append(tags, config.XSEED_TAG)
							}
							siteTag := client.GenerateTorrentTagFromSite(sitename)
							if !clientExistingTorrent.HasTag(siteTag) {
								tags = append(tags, siteTag)
							}
							if len(tags) > 0 {
								return clientInstance.ModifyTorrent(clientExistingTorrent.InfoHash, &client.TorrentOption{
									Tags: tags,
								}, nil)
							}
							return nil
						})
						if err != nil {
							log.Errorf("Failed to update existing xseed tags: %v", err)
							errorCnt++
						} else if clientExistingTorrent != nil && clientExistingTorrent.ContentPath == targetTorrent.ContentPath {
							if bindingErr := recordExistingBinding(cmd.Context(), clientName, sitename, clientExistingTorrent, targetTorrent); bindingErr != nil {
								log.Errorf("Failed to record existing xseed binding: %v", bindingErr)
								errorCnt++
							}
						}
					}
					continue
				}
				if siteInstancesMap[sitename] == nil {
					siteInstance, err := site.CreateSite(sitename)
					if err != nil {
						return fmt.Errorf("failed to create iyuu sid %d (local %s) site instance: %w",
							xseedTorrent.Sid, sitename, err)
					}
					siteInstancesMap[sitename] = siteInstance
				}
				siteInstance := siteInstancesMap[sitename]
				log.Printf("Xseed torrent %s (target %s) from site %s (iyuu sid %d) / tid %d",
					xseedTorrent.InfoHash,
					targetTorrent.Name,
					sitename,
					xseedTorrent.Sid,
					xseedTorrent.Tid,
				)
				if newOnly && slowMode {
					util.Sleep(2)
				}
				xseedTorrentContent, _, err := siteInstance.DownloadTorrentById(fmt.Sprint(xseedTorrent.Tid))
				if err != nil {
					log.Errorf("Failed to download torrent from site %s: %v", sitename, err)
					msg := strings.ToLower(err.Error())
					if strings.Contains(msg, "status=403") || strings.Contains(msg, "status 403") || strings.Contains(msg, "status=401") || strings.Contains(msg, "status 401") || strings.Contains(msg, "unauthorized") || strings.Contains(msg, "not logged in") || strings.Contains(msg, "cookie expired") {
						blocked[sitename] = true
						fmt.Printf("AuthHold %s\n", sitename)
						continue
					}
					if !strings.Contains(err.Error(), "status=404") && !strings.Contains(err.Error(), "status 404") {
						siteConsecutiveFails[sitename]++
						if maxConsecutiveFail >= 0 && siteConsecutiveFails[sitename] == maxConsecutiveFail {
							log.Errorf("Site %s has consecutively failed (to download torrent) too many times, skip it from now",
								sitename)
						}
					} else {
						siteConsecutiveFails[sitename] = 0
					}
					continue
				}
				siteConsecutiveFails[sitename] = 0
				xseedTorrentInfo, err := torrentutil.ParseTorrent(xseedTorrentContent)
				if err != nil {
					log.Errorf("Failed to parse xseed torrent contents: %v", err)
					continue
				}
				if newOnly && !xseedTorrentInfo.IsPrivate() {
					continue
				}
				compareResult := xseedTorrentInfo.XseedCheckWithClientTorrent(targetTorrentContentFiles)
				if compareResult < 0 {
					if newOnly {
						fmt.Printf("Mismatch %s\n", sitename)
					}
					if compareResult == -2 {
						log.Tracef("xseed candidate is NOT identital with client torrent. (Only ROOT folders diff)")
					} else {
						log.Tracef("xseed candidate is NOT identital with client torrent.")
					}
					continue
				}
				cntXseedTorrents++

				tags := []string{config.XSEED_TAG, client.SafeCrossSeedTag, client.GenerateTorrentTagFromSite(sitename)}
				tags = append(tags, fixedTags...)
				ratioLimit := float64(0)
				if xseedTorrentInfo.IsPrivate() {
					tags = append(tags, config.PRIVATE_TAG)
				} else {
					tags = append(tags, config.PUBLIC_TAG)
					ratioLimit = config.Get().PublicTorrentRatioLimit
				}
				execution, err := common.AddXseedSafely(cmd.Context(), clientInstance, common.XseedRequest{
					ClientName:   clientName,
					SourceHash:   targetTorrent.InfoHash,
					ExpectedHash: xseedTorrent.InfoHash,
					Purpose:      "safe-cross-seed", TargetSite: sitename, NoDownloadExpected: true, NoHRExpected: true,
					Contents:   xseedTorrentContent,
					KeepPaused: addPaused,
					CheckWait:  checkWait, TrustMatchingPieces: trustMatchingPieces,
					RecheckPending: check,
					Option:         &client.TorrentOption{Category: addCategory, Tags: tags, RatioLimit: ratioLimit},
				})
				if err != nil {
					log.Errorf("Xseed %s: %v", xseedTorrent.InfoHash, err)
					errorCnt++
					if execution.Pending || strings.Contains(err.Error(), "client does not permit") {
						break mainloop
					}
				} else {
					log.Infof("Xseed %s: %s", execution.Hash, execution.Message)
					if execution.Verified {
						if bindingErr := recordVerifiedBinding(cmd.Context(), clientName, sitename, execution, targetTorrent); bindingErr != nil {
							return fmt.Errorf("record verified IYUU binding for %s: %w", sitename, bindingErr)
						}
						cntSucccessXseedTorrents++
						if newOnly && execution.Resumed {
							fresh, e := client.ReadTorrentFresh(clientInstance, execution.Hash)
							if e != nil || fresh == nil || fresh.Downloaded > 0 || !fresh.IsFullComplete() || fresh.State == "downloading" {
								return fmt.Errorf("unexpected resumed xseed state for %s; stopping batch for review", sitename)
							}
						}
						fmt.Printf("Verified %s count=%d resumed=%t matchedPieces=%t\n", sitename, cntSucccessXseedTorrents, execution.Resumed, execution.MatchedPieces)
					}
					if execution.Pending {
						cntPendingXseedTorrents++
						if execution.IncompleteStopped {
							fmt.Printf("Incomplete %s held paused\n", sitename)
						}
						if newOnly && !execution.IncompleteStopped {
							break mainloop
						}
					}
				}
				if maxXseedTorrents >= 0 && ((!newOnly && cntXseedTorrents >= maxXseedTorrents) || (newOnly && cntSucccessXseedTorrents >= maxXseedTorrents)) {
					break mainloop
				}
			}
		}
	}
	fmt.Printf("Done xseed %d clients. Target / Xseed / Verified / PausedPending: %d / %d / %d / %d\n",
		len(clientNames), cntTargetTorrents, cntXseedTorrents, cntSucccessXseedTorrents, cntPendingXseedTorrents)
	if errorCnt > 0 {
		return fmt.Errorf("%d xseed errors", errorCnt)
	}
	return nil
}

func updateIyuuDatabase(token string, hashes []string, scope string, allowed func(string) bool) error {
	sites, err := iyuu.IyuuApiSites(token)
	if err != nil {
		return fmt.Errorf("iyuu sites: %w", err)
	}
	if len(sites) == 0 {
		return fmt.Errorf("empty iyuu site list")
	}
	var records []iyuu.Site
	for _, s := range sites {
		if s == nil || s.Id <= 0 {
			return fmt.Errorf("invalid iyuu site")
		}
		records = append(records, iyuu.Site{Sid: s.Id, Name: s.Site, Nickname: s.Nickname, Url: s.GetUrl(), DownloadPage: s.Download_page})
	}
	mapped, err := iyuu.ResolveIyuu2LocalSiteMap(records, config.Get().SitesEnabled)
	if err != nil {
		return fmt.Errorf("resolve IYUU site ownership: %w", err)
	}
	selected := slices.DeleteFunc(sites, func(s *iyuu.IyuuApiSite) bool { return !allowed(mapped[s.Id]) })
	if len(selected) == 0 {
		return fmt.Errorf("no mapped IYUU destination sites")
	}
	sid, err := iyuu.IyuuApiReportExisting(token, selected)
	if err != nil {
		return fmt.Errorf("iyuu report sites: %w", err)
	}
	if sid == "" {
		return fmt.Errorf("missing iyuu site digest")
	}
	return refresh(iyuu.Db(), records, hashes, scope, func(batch []string) (map[string][]iyuu.IyuuTorrentInfoHash, error) {
		return iyuu.IyuuApiHash(token, batch, sid)
	})
}

// Fetch outside the write transaction. Publish only complete snapshots.
func refresh(db *gorm.DB, sites []iyuu.Site, hashes []string, scope string, fetch func([]string) (map[string][]iyuu.IyuuTorrentInfoHash, error)) error {
	var rows []iyuu.Torrent
	for start := 0; start < len(hashes); start += iyuu.MAX_INTOHASH_NUMBER {
		batch := hashes[start:min(start+iyuu.MAX_INTOHASH_NUMBER, len(hashes))]
		data, err := fetch(batch)
		if err != nil {
			return fmt.Errorf("iyuu query at offset %d: %w", start, err)
		}
		for _, source := range batch {
			for _, r := range data[source] {
				if r.Sid <= 0 || r.Torrent_id <= 0 || r.Info_hash == "" {
					return fmt.Errorf("invalid iyuu candidate")
				}
				rows = append(rows, iyuu.Torrent{InfoHash: r.Info_hash, Sid: r.Sid, Tid: r.Torrent_id, TargetInfoHash: source})
			}
		}
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("1 = 1").Delete(&iyuu.Site{}).Error; err != nil {
			return err
		}
		if err := tx.CreateInBatches(&sites, 100).Error; err != nil {
			return err
		}
		for start := 0; start < len(hashes); start += 300 {
			if err := tx.Where("target_info_hash IN ?", hashes[start:min(start+300, len(hashes))]).Delete(&iyuu.Torrent{}).Error; err != nil {
				return err
			}
		}
		if len(rows) > 0 {
			if err := tx.Clauses(clause.OnConflict{UpdateAll: true}).CreateInBatches(&rows, 100).Error; err != nil {
				return err
			}
		}
		return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&[]iyuu.Meta{{Key: "lastUpdateTime", Value: fmt.Sprint(util.Now())}, {Key: "queryScope", Value: scope}}).Error
	})
}
