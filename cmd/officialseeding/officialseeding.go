// 官方保种：自动从站点下载官方保种列表（做种人数≤阈值）的种子并做种。
// 配置：在 ptool.toml 对应站点下设置
//
//	officialSeedingSize = '5TiB'
//	officialSeedingTorrentMaxSize = '20GiB'
//	officialSeedingTorrentsUrl = 'https://example.com/rescue.php'
//	officialSeedingMember = 5
//
// 使用：ptool officialseeding <client> <site>
package officialseeding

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
	Use:         "officialseeding {client} {site}",
	Annotations: map[string]string{"cobra-prompt-dynamic-suggestions": "officialseeding"},
	Short:       "Official seeding torrents of sites.",
	Long:        `Official seeding torrents of sites.`,
	Args:        cobra.MatchAll(cobra.ExactArgs(2), cobra.OnlyValidArgs),
	RunE:        officialseeding,
}

var (
	dryRun = false
)

func init() {
	command.Flags().BoolVarP(&dryRun, "dry-run", "d", false,
		"Dry run. Do NOT actually add or delete torrent to / from client")
	cmd.RootCmd.AddCommand(command)
}

func officialseeding(cmd *cobra.Command, args []string) (err error) {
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
		return fmt.Errorf("official seeding held by assessment gate: %s", reason)
	}
	lock, err := config.LockConfigDirFile(fmt.Sprintf(config.CLIENT_LOCK_FILE, clientName))
	if err != nil {
		return err
	}
	defer lock.Unlock()
	ignoreFile, err := os.OpenFile(filepath.Join(config.ConfigDir,
		fmt.Sprintf("official-seeding-%s.ignore.txt", sitename)),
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
	// Transmission 性能优化：批量同步
	if trClient, ok := clientInstance.(*transmission.Client); ok {
		if err := trClient.Sync(true); err != nil {
			return fmt.Errorf("sync client: %w", err)
		}
	}
	result, err := doOfficialSeeding(clientInstance, siteInstance, ignores)
	if err != nil {
		return err
	}
	result.Print(os.Stdout)
	if dryRun {
		log.Warnf("Dry-run. Exit")
		return nil
	}
	maxParallel := int(siteInstance.GetSiteConfig().OfficialSeedingMaxDownloadingTorrents)
	if maxParallel <= 0 {
		maxParallel = DEFAULT_MAX_PARALLEL_DOWNLOAD
	}
	execution, executionErr := common.ExecuteSeeding(cmd.Context(), clientInstance, siteInstance, common.SeedingPlan{
		Category:              result.AddTorrentsOption.Category,
		SourceTag:             client.GenerateTorrentTagFromSite(sitename),
		Quota:                 result.Size,
		MinSize:               siteInstance.GetSiteConfig().OfficialSeedingTorrentMinSizeValue,
		MaxSize:               siteInstance.GetSiteConfig().OfficialSeedingTorrentMaxSizeValue,
		MaxUnfinished:         maxParallel,
		Candidates:            result.AddTorrents,
		Reclaim:               result.DeleteTorrents,
		Option:                result.AddTorrentsOption,
		RecordOriginalSeeders: true,
		CanReclaim:            canReclaimOfficialTorrent,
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
