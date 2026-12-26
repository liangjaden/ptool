package assessment

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type metadataFallbackSite struct {
	*metadataCycleSite
	rows           []*site.Torrent
	contents       []byte
	failure        error
	allFail        bool
	stateCalls     int
	unmetOnRefresh bool
	requests       []string
	failedIDs      map[string]bool
}

func (s *metadataFallbackSite) GetAssessmentCandidates(int) ([]*site.Torrent, error) {
	return append([]*site.Torrent(nil), s.rows...), nil
}
func (s *metadataFallbackSite) DownloadTorrent(id string) ([]byte, string, string, error) {
	s.requests = append(s.requests, id)
	if s.allFail || s.failedIDs[id] {
		return nil, "", "", s.failure
	}
	return s.contents, "", "", nil
}
func (s *metadataFallbackSite) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	s.stateCalls++
	a, h, e := s.metadataCycleSite.GetAssessmentState()
	if s.unmetOnRefresh && s.stateCalls > 1 {
		h.Unreached = 1
	}
	return a, h, e
}

func TestBonusBootstrapMetadataFallbackIsBoundedAndRechecksFreshGuards(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	dryRun, statusOnly, maxPages = false, false, 1
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	for _, tc := range []struct {
		name                   string
		priority               string
		failure                error
		unavailableCount       int
		allFail, unmet         bool
		wantRequests, wantAdds int
	}{
		{"404 falls through", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 404}, 1, false, false, 2, 1},
		{"several unavailable free torrents", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 404}, 6, false, false, 7, 1},
		{"404 bounded", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 404}, 1, true, false, 12, 0},
		{"fresh H&R stops fallback admission", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 404}, 1, false, true, 2, 0},
		{"default behavior unchanged", PriorityCounted, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 404}, 1, false, false, 1, 0},
		{"403 stops", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 403}, 1, false, false, 1, 0},
		{"429 stops", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 429}, 1, false, false, 1, 0},
		{"503 stops", PriorityBonusBootstrap, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: 503}, 1, false, false, 1, 0},
		{"raw404 stops without leak", PriorityBonusBootstrap, errors.New("HTTP404 secret Cookie and URL"), 1, false, false, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &metadataCycleSite{Site: &executionProtectionSite{config: &config.SiteConfigStruct{Name: "nicept", AssessmentOnly: true}}}
			si := &metadataFallbackSite{metadataCycleSite: base, contents: metadataCycleTorrent(t), failure: tc.failure, allFail: tc.allFail, unmetOnRefresh: tc.unmet, failedIDs: map[string]bool{}}
			for i := 1; i <= tc.unavailableCount; i++ {
				si.failedIDs["nicept."+strconv.Itoa(i)] = true
			}
			for _, id := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13"} {
				si.rows = append(si.rows, planTestCandidate(id, GiB, false))
			}
			ci := &metadataCycleClient{}
			o := aggressiveOptions()
			o.MaxDownloading = 1
			o.Priority = tc.priority
			var out bytes.Buffer
			err := executeAssessmentCycle(context.Background(), &out, ci, si, o)
			if len(si.requests) != tc.wantRequests || ci.addCalls != tc.wantAdds {
				t.Fatalf("requests=%d adds=%d err=%v output=%s", len(si.requests), ci.addCalls, err, out.String())
			}
			if strings.Contains(out.String(), "secret") || (err != nil && strings.Contains(err.Error(), "secret")) {
				t.Fatal("unsafe cause exposed")
			}
			if tc.wantAdds == 1 && err != nil {
				t.Fatal(err)
			}
		})
	}
}
