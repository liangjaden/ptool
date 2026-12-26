package brush

import (
	"context"
	"errors"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type upgradeTestSite struct {
	assessmentBrushGateSite
	listingCalls int
	listingErr   error
}

func (*upgradeTestSite) GetName() string { return "exam" }
func (s *upgradeTestSite) GetLatestTorrents(bool) ([]*site.Torrent, error) {
	s.listingCalls++
	return nil, s.listingErr
}

type upgradeTestClient struct{ additionSpaceClient }

func (*upgradeTestClient) GetClientConfig() *config.ClientConfigStruct {
	return &config.ClientConfigStruct{BrushMaxTorrents: 10, BrushMaxDownloadingTorrents: 2}
}
func (*upgradeTestClient) GetName() string { return "local" }

func TestUpgradeUsesFreshGateAndTreatsIdleAsSuccess(t *testing.T) {
	// Upgrade runs under the assessment caller's lock. It must not open a
	// second client or read/write a lock file (ConfigDir deliberately invalid).
	priorDir := config.ConfigDir
	priorForce, priorPaused, priorDry := force, addPaused, dryRun
	force, addPaused, dryRun = true, true, true
	t.Cleanup(func() { force, addPaused, dryRun = priorForce, priorPaused, priorDry })
	config.ConfigDir = t.TempDir() + "/absent"
	t.Cleanup(func() { config.ConfigDir = priorDir })
	for _, name := range []string{"idle", "read failure", "new active exam", "listing failure", "NoAdd", "cancelled"} {
		t.Run(name, func(t *testing.T) {
			si := &upgradeTestSite{assessmentBrushGateSite: assessmentBrushGateSite{
				brushGateSite: brushGateSite{cfg: &config.SiteConfigStruct{AssessmentEnabled: true}},
				snapshots:     []*site.Assessment{completedBrushAssessment()},
			}}
			ci := &upgradeTestClient{additionSpaceClient: additionSpaceClient{status: &client.Status{FreeSpaceOnDisk: 100 * brushTestGiB}}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch name {
			case "read failure":
				si.errors = []error{errors.New("unavailable")}
			case "new active exam":
				si.snapshots[0].EndsAt += 86400
			case "listing failure":
				si.listingErr = errors.New("unavailable")
			case "NoAdd":
				ci.status.NoAdd = true
			case "cancelled":
				cancel()
			}
			err := RunAssessmentUpgrade(ctx, ci, si, false)
			wantErr := name != "idle" && name != "NoAdd"
			if (err != nil) != wantErr {
				t.Fatalf("err=%v, want error=%t", err, wantErr)
			}
			if name == "NoAdd" && si.listingCalls != 0 {
				t.Fatal("upgrade bypassed NoAdd")
			}
			if name == "idle" && si.listingCalls != 1 {
				t.Fatal("upgrade never reached ordinary candidate scan")
			}
		})
	}
}
