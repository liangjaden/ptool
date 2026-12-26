// The production entry intentionally exposes only Piggo brushing and read-only
// verification commands. Other sites and new-user assessment commands are not
// dispatched through this independent rollout.
package main

import (
	"fmt"
	_ "time/tzdata"

	_ "github.com/sagan/ptool/client/qbittorrent"
	"github.com/sagan/ptool/cmd"
	_ "github.com/sagan/ptool/cmd/brush"
	_ "github.com/sagan/ptool/cmd/search"
	_ "github.com/sagan/ptool/cmd/status"
	_ "github.com/sagan/ptool/cmd/versioncmd"
	"github.com/sagan/ptool/config"
	_ "github.com/sagan/ptool/site/piggo"
	_ "github.com/sagan/ptool/site/tpl"
	"github.com/sagan/ptool/util/osutil"
	"github.com/spf13/cobra"
)

func main() {
	osutil.Init()
	previous := cmd.RootCmd.PersistentPreRun
	cmd.RootCmd.PersistentPreRunE = func(command *cobra.Command, args []string) error {
		if previous != nil {
			previous(command, args)
		}
		switch command.Name() {
		case "brush":
			if len(args) == 2 && args[0] == "local" && args[1] == "piggo" {
				// This admission-only worker never deletes tasks or records
				// deletion statistics. Avoid replaying the shared history into an
				// in-memory database on every scheduled scan.
				config.Get().BrushEnableStats = false
				return nil
			}
		case "status":
			if len(args) == 1 && args[0] == "piggo" {
				return nil
			}
		case "search":
			if len(args) >= 2 && args[0] == "piggo" {
				return nil
			}
		case "version":
			return nil
		}
		return fmt.Errorf("this independent entry supports only local/piggo ratio brushing and Piggo status/search; assessments are unsupported")
	}
	cmd.Execute()
}
