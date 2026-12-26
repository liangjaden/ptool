package assessment

import (
	"context"
	"io"
	"reflect"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

type finalSnapshotSite struct {
	metadataCycleSite
	contents       []byte
	candidateCalls int
	onCandidates   func(int)
}

func (s *finalSnapshotSite) GetName() string { return "nicept" }
func (s *finalSnapshotSite) GetSiteConfig() *config.SiteConfigStruct {
	return &config.SiteConfigStruct{Name: "nicept", AssessmentOnly: true}
}
func (s *finalSnapshotSite) DownloadTorrent(string) ([]byte, string, string, error) {
	return s.contents, "", "", nil
}
func (s *finalSnapshotSite) GetAssessmentCandidates(int) ([]*site.Torrent, error) {
	s.candidateCalls++
	if s.onCandidates != nil {
		s.onCandidates(s.candidateCalls)
	}
	return []*site.Torrent{s.candidate}, nil
}

type finalSnapshotClient struct {
	metadataCycleClient
	status      client.Status
	torrents    []*client.Torrent
	statusReads int
	onStatus    func(int)
	calls       []string
}

func (c *finalSnapshotClient) PurgeCache() { c.calls = append(c.calls, "purge") }
func (c *finalSnapshotClient) GetStatus() (*client.Status, error) {
	c.statusReads++
	if c.onStatus != nil {
		c.onStatus(c.statusReads)
	}
	c.calls = append(c.calls, "status")
	snapshot := c.status // changes during a later request must not alter old snapshots
	return &snapshot, nil
}
func (c *finalSnapshotClient) GetTorrents(string, string, bool) ([]*client.Torrent, error) {
	c.calls = append(c.calls, "torrents")
	return append([]*client.Torrent(nil), c.torrents...), nil
}

func TestAssessmentSubmissionUsesClientStateAfterFinalCandidateFetch(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	dryRun, statusOnly, maxPages = false, false, 1
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	contents := metadataCycleTorrent(t)
	for _, reclaim := range []bool{false, true} {
		for _, name := range []string{"allowed", "NoAdd", "disk consumed", "new pending task"} {
			t.Run(map[bool]string{false: "normal/", true: "after reclaim/"}[reclaim]+name, func(t *testing.T) {
				ci := &finalSnapshotClient{status: client.Status{FreeSpaceOnDisk: 1024 * GiB}}
				si := &finalSnapshotSite{metadataCycleSite: metadataCycleSite{candidate: planTestCandidate("123", GiB, false)}, contents: contents}
				if reclaim {
					ci.onStatus = func(read int) {
						// Initial read and post-protection refresh precede metadata.
						if read == 3 {
							ci.status.FreeSpaceOnDisk = 0
						}
						if read == 5 {
							ci.status.FreeSpaceOnDisk = 1024 * GiB
						}
					}
				}
				finalFetch := 2
				if reclaim {
					finalFetch = 3
				}
				si.onCandidates = func(call int) {
					if call != finalFetch {
						return
					}
					ci.calls = append(ci.calls, "final candidates")
					switch name {
					case "NoAdd":
						ci.status.NoAdd = true
					case "disk consumed":
						ci.status.FreeSpaceOnDisk = 0
					case "new pending task":
						ci.torrents = []*client.Torrent{{InfoHash: "unexpected", Category: client.AssessmentCategoryPrefix + "nicept", Size: GiB, SizeTotal: GiB}}
					}
				}
				o := niceptTestOptions()
				o.MaxDownloading = 1
				if err := executeAssessmentCycle(context.Background(), io.Discard, ci, si, o); err != nil {
					t.Fatal(err)
				}
				want := 0
				if name == "allowed" {
					want = 1
				}
				if ci.addCalls != want || si.candidateCalls < finalFetch {
					t.Fatalf("stale admission: adds=%d want=%d candidate requests=%d", ci.addCalls, want, si.candidateCalls)
				}
				found := false
				for i, call := range ci.calls {
					if call == "final candidates" && len(ci.calls) > i+3 && reflect.DeepEqual(ci.calls[i+1:i+4], []string{"purge", "status", "torrents"}) {
						found = true
					}
				}
				if !found {
					t.Fatalf("last site request was not followed by complete client refresh: %v", ci.calls)
				}
			})
		}
	}
}

func TestFinalClientRefreshUpdatesClockForDeadlineAndPromotion(t *testing.T) {
	for _, name := range []string{"deadline", "promotion"} {
		t.Run(name, func(t *testing.T) {
			s := planTestSnapshot()
			now := util.Now()
			s.Now = now - 86400
			s.Assessment.StartsAt, s.Assessment.EndsAt = s.Now-3600, now+30*86400
			candidate := planTestCandidate("123", GiB, false)
			if name == "deadline" {
				s.Now = now - 20*86400
				s.Assessment.StartsAt = s.Now - 3600
				s.Assessment.EndsAt = now - 1
			} else {
				candidate.DiscountEndTime = now + niceptTestOptions().Policy.MinPromotionSeconds - 1
			}
			if p := requirePlan(t, s, []*site.Torrent{candidate}, niceptTestOptions(), 0); len(p.Candidates) != 1 {
				t.Fatalf("stale control must admit: %+v", p)
			}
			ci := &finalSnapshotClient{status: *s.Client}
			if err := refreshClientSnapshot(ci, &s); err != nil {
				t.Fatal(err)
			}
			if s.Now < now {
				t.Fatal("client refresh kept the stale clock")
			}
			if p := requirePlan(t, s, []*site.Torrent{candidate}, niceptTestOptions(), 0); len(p.Candidates) != 0 {
				t.Fatalf("fresh clock should stop %s admission: %+v", name, p)
			}
		})
	}
}
