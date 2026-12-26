// Independent Qingwa rollout; the shared ptool binary and other workers are
// not replaced by this entry point.
package main

import (
	"fmt"
	_ "github.com/sagan/ptool/client/qbittorrent"
	"github.com/sagan/ptool/cmd"
	_ "github.com/sagan/ptool/cmd/brush"
	_ "github.com/sagan/ptool/cmd/versioncmd"
	"github.com/sagan/ptool/config"
	_ "github.com/sagan/ptool/site/nexusphp"
	_ "github.com/sagan/ptool/site/tpl"
	"github.com/sagan/ptool/util/osutil"
	"github.com/spf13/cobra"
	_ "time/tzdata"
)

func main() {
	osutil.Init()
	previous := cmd.RootCmd.PersistentPreRun
	cmd.RootCmd.PersistentPreRunE = func(c *cobra.Command, args []string) error {
		if previous != nil {
			previous(c, args)
		}
		if c.Name() == "version" {
			return nil
		}
		if c.Name() == "qingwa-progress" && len(args) == 2 && args[0] == "local" && args[1] == "qingwa" {
			config.Get().BrushEnableStats = false
			return nil
		}
		return fmt.Errorf("independent Qingwa entry supports only qingwa-progress local qingwa and version")
	}
	cmd.Execute()
}
