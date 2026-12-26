package brush

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/spf13/cobra"
)

var qingwaCLI struct {
	Apply, DryRun, StatusOnly bool
	Pages                     int
	Budget, LockWait          time.Duration
}
var qingwaCommand = &cobra.Command{Use: "qingwa-progress {client} {site}", Short: "Advance Qingwa cumulative points, counted downloads, upload and retention ratio together", Args: cobra.ExactArgs(2), RunE: func(c *cobra.Command, args []string) error {
	if qingwaCLI.Apply && qingwaCLI.DryRun {
		return fmt.Errorf("--apply and --dry-run cannot be combined")
	}
	if qingwaCLI.Budget <= 0 || qingwaCLI.LockWait < 0 {
		return fmt.Errorf("invalid Qingwa execution time budget")
	}
	ctx, cancel := context.WithTimeout(c.Context(), qingwaCLI.Budget)
	defer cancel()
	ci, err := client.CreateClient(args[0])
	if err != nil {
		return fmt.Errorf("Qingwa client initialization failed")
	}
	si, err := site.CreateSite(args[1])
	if err != nil {
		return fmt.Errorf("Qingwa site initialization failed")
	}
	if qingwaCLI.Apply && !si.GetSiteConfig().BrushQingwaProgress {
		return fmt.Errorf("Qingwa combined progression requires brushQingwaProgress=true")
	}
	lockCtx, stop := context.WithTimeout(ctx, qingwaCLI.LockWait)
	defer stop()
	lock, err := config.LockConfigDirFileContext(lockCtx, fmt.Sprintf(config.CLIENT_LOCK_FILE, args[0]), 200*time.Millisecond)
	if err != nil {
		return fmt.Errorf("Qingwa shared client lock remained busy")
	}
	defer lock.Unlock()
	r, err := RunQingwaProgress(common.ClientPhases(ctx, lock, ci), ci, si, QingwaProgressOptions{DryRun: !qingwaCLI.Apply, StatusOnly: qingwaCLI.StatusOnly, Pages: qingwaCLI.Pages}, c.ErrOrStderr())
	if r != nil {
		if e := json.NewEncoder(c.OutOrStdout()).Encode(r); e != nil {
			return e
		}
	}
	return err
}}

func init() {
	f := qingwaCommand.Flags()
	f.BoolVar(&qingwaCLI.Apply, "apply", false, "Apply the verified Qingwa plan; default is read-only preview")
	f.BoolVar(&qingwaCLI.DryRun, "dry-run", false, "Preview without client or journal writes")
	f.BoolVar(&qingwaCLI.StatusOnly, "status-only", false, "Read account, client and local state only; do not scan candidates")
	f.IntVar(&qingwaCLI.Pages, "max-pages", 2, "Bounded pages per discovery lane (1-5)")
	f.DurationVar(&qingwaCLI.Budget, "budget", 8*time.Minute, "Maximum complete cycle duration")
	f.DurationVar(&qingwaCLI.LockWait, "lock-wait", 2*time.Minute, "Maximum wait for the shared client lock")
	cmd.RootCmd.AddCommand(qingwaCommand)
}
