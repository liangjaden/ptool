package nexusphp

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

func TestAssessmentAdapterSupportsOnlyKnownNicePTIdentity(t *testing.T) {
	for _, cfg := range []*config.SiteConfigStruct{
		{Type: "nicept"}, {Name: "nicept"}, {Url: "https://www.nicept.net/"},
	} {
		si := &Site{SiteConfig: cfg}
		policy, err := si.GetAssessmentPolicy()
		if err != nil || policy.Validate() != nil || policy.MinTorrentSize != 600<<20 || policy.MaxTorrentSize != 10<<30 ||
			policy.FreePoolSize != 100<<30 || policy.MaxDiskSize != 320<<30 || policy.MaxDownloading != 2 ||
			policy.MaxOpenHR != 16 || policy.MinRatio != 1.2 || policy.UploadLimit != 12000000 || !policy.RequiresHnR {
			t.Fatalf("NicePT policy differs: %+v err=%v", policy, err)
		}
		if !si.MatchesAssessmentTracker("tracker.nicept.net", "") || !si.MatchesAssessmentTracker("", "nicept.net") ||
			si.MatchesAssessmentTracker("nicept.net.example.invalid", "example.invalid") {
			t.Fatal("NicePT legacy tracker matching must be bounded to its domain")
		}
	}
	si := &Site{Name: "other", SiteConfig: &config.SiteConfigStruct{Type: "nexusphp", AssessmentOnly: true, Url: "https://other.invalid/"}}
	if _, err := si.GetAssessmentPolicy(); !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatal(err)
	}
	if _, err := si.GetAssessmentCandidates(3); !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatal(err)
	}
	if _, err := si.GetAssessment(); !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatal(err)
	}
	if _, _, err := si.GetAssessmentState(); !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatal(err)
	}
	if _, err := si.GetAssessmentHnR(); !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatal(err)
	}
	if _, err := si.GetBonusPerHour(); !errors.Is(err, site.ErrAssessmentUnsupported) {
		t.Fatal(err)
	}
	if si.MatchesAssessmentTracker("nicept.net", "nicept.net") {
		t.Fatal("unsupported adapter must not claim tasks")
	}
}

func adapterListing(id string) string {
	row := ""
	if id != "" {
		row = fmt.Sprintf(`<tr><td><a href="details.php?id=%s">candidate %s</a><a href="download.php?id=%s">DL</a></td><td>1 GiB</td><td>3</td><td>2</td></tr>`, id, id, id)
	}
	return `<html><body><div id="info_block">上传量: 240 GiB 下载量: 200 GiB</div><table class="torrents"><tbody><tr><td>标题</td><td>大小</td><td>种子</td><td>下载</td></tr>` + row + `</tbody></table></body></html>`
}

func TestAssessmentAdapterCandidatePaging(t *testing.T) {
	for _, test := range []struct {
		name, emptyPage, failPage string
		wantIDs, wantPages        []string
		wantErr                   bool
	}{
		{"newest pages", "", "", []string{"42", "100", "101", "102"}, []string{"0", "1", "2"}, false},
		{"empty page ends scan", "1", "", []string{"42", "100"}, []string{"0", "1"}, false},
		{"failed page rejects partial results", "", "1", nil, []string{"0", "1"}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var pages []string
			latestCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/torrents.php" {
					t.Errorf("unexpected route %s", r.URL.Path)
				}
				if r.URL.Query().Get("spstate") != "2" {
					latestCalls++
					io.WriteString(w, adapterListing("42"))
					return
				}
				page := r.URL.Query().Get("page")
				pages = append(pages, page)
				if page == test.failPage {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if page == test.emptyPage {
					io.WriteString(w, adapterListing(""))
					return
				}
				io.WriteString(w, adapterListing("10"+page))
			}))
			defer server.Close()
			instance, err := NewSite("nicept", &config.SiteConfigStruct{Type: "nicept", Url: server.URL + "/", AssessmentOnly: true}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			si := instance.(*Site)
			defer si.HttpClient.Close()
			candidates, err := si.GetAssessmentCandidates(3)
			if (err != nil) != test.wantErr {
				t.Fatalf("err=%v", err)
			}
			var ids []string
			for _, torrent := range candidates {
				ids = append(ids, torrent.ID())
			}
			if !reflect.DeepEqual(ids, test.wantIDs) || !reflect.DeepEqual(pages, test.wantPages) || latestCalls != 1 {
				t.Fatalf("ids=%v pages=%v latestCalls=%d err=%v", ids, pages, latestCalls, err)
			}
		})
	}
}

func TestNicePTReportedVerdictMustPassBeforeBrushTransition(t *testing.T) {
	text := strings.ReplaceAll(assessmentSimplifiedFixture, "结果：通过", "结果：未通过")
	a, err := parseAssessment(assessmentTestDoc(t, text), nil, 123)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Requirements) != 4 || !a.Complete() || a.ReportedPassed == nil || *a.ReportedPassed || a.ReadyForBrush(a.EndsAt) {
		t.Fatal("numeric targets must not override the site's pending or failed verdict for brush transition")
	}
	a, err = parseAssessment(assessmentTestDoc(t, assessmentSimplifiedFixture), nil, 123)
	if err != nil || a.ReadyForBrush(a.EndsAt+86400) || a.ReadyForBrush(a.EndsAt-1) {
		t.Fatalf("numeric passing alone must not bypass the delayed completion recheck: %v", err)
	}
}

func TestAssessmentListingParseFailureCannotBecomeEmptySuccess(t *testing.T) {
	for _, mode := range []string{"enabled", "legacy", "ordinary"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls == 1 {
					io.WriteString(w, `<html><body><div id="info_block">上传量: 240 GiB 下载量: 200 GiB</div><div>broken listing layout</div></body></html>`)
					return
				}
				io.WriteString(w, strings.Replace(adapterListing("42"), `class="torrents"`, `id="list" class="torrents"`, 1))
			}))
			defer server.Close()
			instance, err := NewSite("nicept", &config.SiteConfigStruct{Type: "nicept", Url: server.URL + "/",
				AssessmentEnabled: mode == "enabled", AssessmentOnly: mode == "legacy", SelectorTorrentsList: "#list tbody"}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			si := instance.(*Site)
			defer si.HttpClient.Close()
			torrents, err := si.GetLatestTorrents(false)
			if mode == "ordinary" {
				if err != nil || len(torrents) != 0 {
					t.Fatalf("ordinary listing behavior changed: torrents=%d err=%v", len(torrents), err)
				}
				return
			}
			if err == nil || torrents != nil || si.datatime != 0 || si.siteStatus != nil {
				t.Fatalf("parser failure became successful cached state: torrents=%d time=%d status=%v err=%v", len(torrents), si.datatime, si.siteStatus != nil, err)
			}
			torrents, err = si.GetLatestTorrents(false)
			if err != nil || len(torrents) != 1 || torrents[0].ID() != "42" || calls != 2 {
				t.Fatalf("fresh valid response did not recover: torrents=%d calls=%d err=%v", len(torrents), calls, err)
			}
		})
	}
}
