package audiences

import (
	"encoding/json"
	"errors"
	"github.com/sagan/ptool/cmd"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"github.com/spf13/cobra"
)

func init() {
	cmd.RootCmd.AddCommand(&cobra.Command{Use: "audiences UID", Short: "Read Audiences newcomer notification and deadline", Args: cobra.ExactArgs(1), RunE: func(c *cobra.Command, args []string) error {
		s, err := site.CreateSite("audiences")
		if err != nil {
			return errors.New("audiences site unavailable")
		}
		np, ok := s.(*nexusphp.Site)
		if !ok {
			return errors.New("unexpected audiences adapter")
		}
		progress, err := np.AudiencesProgress(args[0])
		if err != nil {
			return err
		}
		return json.NewEncoder(c.OutOrStdout()).Encode(progress)
	}})
}
