// 实验性功能：动态保种。
// 自动从站点下载亟需保种（做种人数 < 10）的种子并做种。用户自行设置每个站点的总保种体积上限。
// 默认仅会下载免费的并且没有 HnR 的种子。
// 当前保种的种子如果没有断种风险(做种人数充足)，会在需要时自动删除以腾出空间下载新的（亟需保种）种子。
// 使用方法：在 ptoo.toml 站点配置里增加 "dynamicSeedingSize = 100GiB" 设置总保种体积上限，
// 然后定时运行 ptool dynamicseeding <client> <site> 即可。
// 动态保种添加的种子会放到 dynamic-seeding-<site> 分类里并且打上 site:<site> 标签。
// 用户也可以将手工下载的该站点种子放到该分类里（也需要打上 site:<site> 标签）以让动态保种管理。
// @todo : 动态保种种子的辅种，有辅种的种子删除时保留文件。
package dynamicseeding

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/client/transmission"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/cmd/brush"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/site"
)

const IGNORE_FILE_SIZE = 100

var command = &cobra.Command{
	Use:         "dynamicseeding {client} {site}",
	Annotations: map[string]string{"cobra-prompt-dynamic-suggestions": "dynamicseeding"},
	Short:       "Dynamic seeding torrents of sites.",
	Long:        `Dynamic seeding torrents of sites.`,
	Args:        cobra.MatchAll(cobra.ExactArgs(2), cobra.OnlyValidArgs),
	RunE:        dynamicseeding,
}

var (
	dryRun = false
)

func init() {
	command.Flags().BoolVarP(&dryRun, "dry-run", "d", false,
		"Dry run. Do NOT actually add or delete torrent to / from client")
	cmd.RootCmd.AddCommand(command)
}

func dynamicseeding(cmd *cobra.Command, args []string) (err error) {
	clientName := args[0]
	sitename := args[1]
	clientInstance, err := client.CreateClient(clientName)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	siteInstance, err := site.CreateSite(sitename)
	if err != nil {
		return fmt.Errorf("failed to create site: %w", err)
	}
	if ready, reason := brush.AssessmentReadyForGrowth(siteInstance); !ready {
		return fmt.Errorf("dynamic seeding held by assessment gate: %s", reason)
	}
	lock, err := config.LockConfigDirFile(fmt.Sprintf(config.CLIENT_LOCK_FILE, clientName))
	if err != nil {
		return err
	}
	defer lock.Unlock()
	ignoreFile, err := os.OpenFile(filepath.Join(config.ConfigDir,
		fmt.Sprintf("dynamic-seeding-%s.ignore.txt", sitename)),
		os.O_CREATE|os.O_RDWR, constants.PERM)
	if err != nil {
		return fmt.Errorf("failed to open ignore file: %w", err)
	}
	defer ignoreFile.Close()
	var ignores []string
	if contents, err := io.ReadAll(ignoreFile); err != nil {
		return fmt.Errorf("failed to read ignore file: %w", err)
	} else {
		ignores = strings.Split(string(contents), "\n")
	}
	// A workaround for transmission performance boost. tr can get all infos in batch
	if trClient, ok := clientInstance.(*transmission.Client); ok {
		if err := trClient.Sync(true); err != nil {
			return fmt.Errorf("sync client: %w", err)
		}
	}
	result, err := doDynamicSeeding(clientInstance, siteInstance, ignores)
	if err != nil {
		return err
	}
	result.Print(os.Stdout)
	if dryRun {
		log.Warnf("Dry-run. Exit")
		return nil
	}
	maxParallel := int(siteInstance.GetSiteConfig().DynamicSeedingMaxDownloadingTorrents)
	if maxParallel <= 0 {
		maxParallel = DEFAULT_MAX_PARALLEL_DOWNLOAD
	}
	execution, executionErr := common.ExecuteSeeding(cmd.Context(), clientInstance, siteInstance, common.SeedingPlan{
		Category:              result.AddTorrentsOption.Category,
		SourceTag:             client.GenerateTorrentTagFromSite(sitename),
		Quota:                 result.Size,
		MinSize:               siteInstance.GetSiteConfig().DynamicSeedingTorrentMinSizeValue,
		MaxSize:               siteInstance.GetSiteConfig().DynamicSeedingTorrentMaxSizeValue,
		MaxUnfinished:         maxParallel,
		Candidates:            result.AddTorrents,
		Reclaim:               result.DeleteTorrents,
		Option:                result.AddTorrentsOption,
		RecordOriginalSeeders: false,
		MinPromotionSeconds:   MIN_FREE_REMAINING_TIME,
		CanReclaim: func(current *client.Torrent, candidate *site.Torrent, now int64) bool {
			return canReclaimDynamicTorrent(current, candidate, now, siteInstance.GetSiteConfig())
		},
	})
	// Persist only deletions confirmed by a fresh client snapshot, including
	// successful deletions made before a later execution failure.
	if len(execution.DeletedIDs) > 0 {
		ignores = append(ignores, execution.DeletedIDs...)
		if len(ignores) > IGNORE_FILE_SIZE {
			ignores = ignores[len(ignores)-IGNORE_FILE_SIZE:]
		}
		if err := ignoreFile.Truncate(0); err != nil {
			return fmt.Errorf("save ignore file (execution: %v): %w", executionErr, err)
		}
		if _, err := ignoreFile.Seek(0, 0); err != nil {
			return fmt.Errorf("save ignore file (execution: %v): %w", executionErr, err)
		}
		if _, err := ignoreFile.WriteString(strings.Join(ignores, "\n")); err != nil {
			return fmt.Errorf("save ignore file (execution: %v): %w", executionErr, err)
		}
	}
	return executionErr
}
