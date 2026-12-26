package assessment

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

func TestAssessmentLifecycleHandoff(t *testing.T) {
	for _, name := range []string{"passed", "early pass", "unmet goal", "official failure", "unmet HR", "hold", "preview", "cancelled", "upgrade failure"} {
		t.Run(name, func(t *testing.T) {
			s := planTestSnapshot()
			s.Assessment.Uploaded = s.Assessment.UploadedRequired
			s.Assessment.Downloaded = s.Assessment.DownloadedRequired
			s.Assessment.SeedHours = s.Assessment.SeedHoursRequired
			s.Assessment.Bonus = s.Assessment.BonusRequired
			s.Now = s.Assessment.EndsAt
			end := s.Now
			passed := true
			s.Assessment = &site.Assessment{FinalizedAt: end - 86400, ReviewAfter: end, UpdatedAt: end, ReportedPassed: &passed}
			mode, preview := "brush", name == "preview"
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch name {
			case "early pass":
				s.Now--
			case "unmet goal":
				s.Assessment.Bonus--
			case "official failure":
				failed := false
				s.Assessment.ReportedPassed = &failed
			case "unmet HR":
				s.HnR.Unreached = 1
			case "hold":
				mode = "hold"
			case "cancelled":
				cancel()
			}
			calls := 0
			failure := errors.New("upgrade failed")
			_, err := continueAfterAssessment(ctx, &bytes.Buffer{}, nil, nil, s, mode, preview,
				func(_ context.Context, _ client.Client, _ site.Site, gotPreview bool) error {
					calls++
					if gotPreview != preview {
						t.Fatal("preview mode lost")
					}
					if name == "upgrade failure" {
						return failure
					}
					return nil
				})
			want := 0
			if name == "passed" || name == "preview" || name == "upgrade failure" {
				want = 1
			}
			if calls != want {
				t.Fatalf("upgrade calls=%d, want %d", calls, want)
			}
			if (err != nil) != (name == "cancelled" || name == "upgrade failure") {
				t.Fatalf("unexpected error: %v", err)
			}
			if name == "upgrade failure" && !errors.Is(err, failure) {
				t.Fatal("lost upgrade failure")
			}
		})
	}
}

type lifecycleTestSite struct {
	metadataCycleSite
	assessment *site.Assessment
	stateErr   error
}

func (s *lifecycleTestSite) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	return s.assessment, &site.AssessmentHnR{Limit: 20}, s.stateErr
}

type lifecycleTestClient struct {
	metadataCycleClient
	torrents        []*client.Torrent
	protectionCalls int
	failProtection  bool
}

func (c *lifecycleTestClient) GetTorrents(string, string, bool) ([]*client.Torrent, error) {
	return c.torrents, nil
}
func (c *lifecycleTestClient) ModifyTorrent(string, *client.TorrentOption, map[string]int64) error {
	c.protectionCalls++
	if c.failProtection {
		return errors.New("protection failed")
	}
	return nil
}

func TestScheduledAssessmentRoutesToUpgradeOnlyAfterProtection(t *testing.T) {
	prevDry, prevStatus, prevMode := dryRun, statusOnly, afterAssessment
	t.Cleanup(func() { dryRun, statusOnly, afterAssessment = prevDry, prevStatus, prevMode })
	for _, name := range []string{"live", "official completion", "status", "preview", "protection failure", "site read failure", "hold"} {
		t.Run(name, func(t *testing.T) {
			dryRun, statusOnly, afterAssessment = name == "preview", name == "status", "brush"
			if name == "hold" {
				afterAssessment = "hold"
			}
			a := planTestSnapshot().Assessment
			a.StartsAt, a.EndsAt = util.Now()-7200, util.Now()-3600
			a.Uploaded, a.Downloaded = a.UploadedRequired, a.DownloadedRequired
			a.SeedHours, a.Bonus = a.SeedHoursRequired, a.BonusRequired
			passedResult := true
			a = &site.Assessment{FinalizedAt: util.Now() - 25*3600, UpdatedAt: util.Now(), ReportedPassed: &passedResult}
			if name == "official completion" {
				passed := true
				a = &site.Assessment{FinalizedAt: util.Now() - 25*3600, UpdatedAt: util.Now(), ReportedPassed: &passed}
			}
			si := &lifecycleTestSite{metadataCycleSite: metadataCycleSite{Site: &executionProtectionSite{config: &config.SiteConfigStruct{Name: "nicept", AssessmentEnabled: true}}}, assessment: a}
			ci := &lifecycleTestClient{torrents: []*client.Torrent{{InfoHash: "retained", Category: "assessment-nicept"}}}
			if name == "protection failure" {
				ci.failProtection = true
			}
			if name == "site read failure" {
				si.stateErr = errors.New("read failed")
			}
			calls := 0
			var output bytes.Buffer
			err := executeAssessmentCycleWithUpgrade(context.Background(), &output, ci, si, niceptTestOptions(),
				func(_ context.Context, gotClient client.Client, gotSite site.Site, preview bool) error {
					calls++
					if gotClient != ci || gotSite != si {
						t.Fatal("handoff changed the account or client")
					}
					if preview != dryRun {
						t.Fatal("handoff lost preview mode")
					}
					if !preview && ci.protectionCalls == 0 {
						t.Fatal("upgrade ran before retaining assessment protections")
					}
					return nil
				})
			want := 0
			if name == "live" || name == "official completion" || name == "preview" {
				want = 1
			}
			if calls != want {
				t.Fatalf("upgrade calls=%d, want %d; err=%v", calls, want, err)
			}
			if (err != nil) != (name == "protection failure" || name == "site read failure") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
