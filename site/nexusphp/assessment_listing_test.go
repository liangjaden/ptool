package nexusphp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"

	"github.com/sagan/ptool/config"
)

func assessmentListingTestSite(t *testing.T, assessmentOnly bool, statuses ...int) (*Site, *atomic.Int32, string) {
	t.Helper()
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := int(calls.Add(1)) - 1
		if index >= len(statuses) {
			index = len(statuses) - 1
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(statuses[index])
		if statuses[index] == http.StatusOK {
			io.WriteString(w, `<html><body><div id="listing">listing ready</div></body></html>`)
		} else {
			io.WriteString(w, `<html><body>listing-secret-gateway-body</body></html>`)
		}
	}))
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(2 * time.Second)
	t.Cleanup(func() {
		if session.Transport != nil {
			session.Transport.CloseIdleConnections()
		}
		session.Close()
	})
	si := &Site{
		Name: "listing-test", HttpClient: session,
		SiteConfig: &config.SiteConfigStruct{
			Url: server.URL + "/", AssessmentOnly: assessmentOnly,
			Cookie: "session=listing-secret-cookie", UserAgent: "assessment-listing-test",
		},
	}
	return si, calls, server.URL + "/torrents.php?passkey=listing-secret-passkey"
}

func TestTorrentListingPageAssessmentRecoversFromGateway(t *testing.T) {
	si, calls, pageURL := assessmentListingTestSite(t, true, http.StatusBadGateway, http.StatusOK)
	doc, response, err := si.getTorrentListingPage(pageURL)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("gateway recovery requests=%d, want 2", calls.Load())
	}
	if response != nil || doc == nil || doc.Find("#listing").Text() != "listing ready" {
		t.Fatalf("assessment listing must return the recovered document without a raw response: response=%v, doc=%v", response != nil, doc != nil)
	}
}

func TestTorrentListingPageAssessmentCapsGatewayRetriesAndSanitizesError(t *testing.T) {
	si, calls, pageURL := assessmentListingTestSite(t, true, http.StatusBadGateway)
	doc, response, err := si.getTorrentListingPage(pageURL)
	if calls.Load() != 3 {
		t.Fatalf("persistent gateway failure requests=%d, want exactly 3", calls.Load())
	}
	if doc != nil || response != nil || err == nil || err.Error() != "failed to fetch assessment page: HTTP status 502" {
		t.Fatalf("persistent gateway failure must return only a safe status error: doc=%v, response=%v, err=%v", doc != nil, response != nil, err)
	}
	for _, secret := range []string{pageURL, "http://", "listing-secret", "passkey", "session="} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("assessment error exposed request or response details: %q", err.Error())
		}
	}
}

func TestTorrentListingPageAssessmentDoesNotRetryForbidden(t *testing.T) {
	si, calls, pageURL := assessmentListingTestSite(t, true, http.StatusForbidden, http.StatusOK)
	doc, response, err := si.getTorrentListingPage(pageURL)
	if calls.Load() != 1 || doc != nil || response != nil || err == nil ||
		err.Error() != "failed to fetch assessment page: HTTP status 403" {
		t.Fatalf("forbidden listing must fail immediately without retrying or exposing a raw response: requests=%d, doc=%v, response=%v, err=%v",
			calls.Load(), doc != nil, response != nil, err)
	}
}

func TestTorrentListingPageAssessmentRejectsGatewayWithAcceptAnyHTTPStatus(t *testing.T) {
	si, calls, pageURL := assessmentListingTestSite(t, true, http.StatusBadGateway)
	si.SiteConfig.AcceptAnyHttpStatus = true
	doc, response, err := si.getTorrentListingPage(pageURL)
	if calls.Load() != 3 || doc != nil || response != nil || err == nil ||
		err.Error() != "failed to fetch assessment page: HTTP status 502" {
		t.Fatalf("accept-any must not turn an exhausted gateway response into an empty listing: requests=%d doc=%v response=%v err=%v",
			calls.Load(), doc != nil, response != nil, err)
	}
}

func TestTorrentListingPageOrdinarySiteRetainsSingleRequestAndResponse(t *testing.T) {
	si, calls, pageURL := assessmentListingTestSite(t, false, http.StatusBadGateway, http.StatusOK)
	doc, response, err := si.getTorrentListingPage(pageURL)
	if calls.Load() != 1 {
		t.Fatalf("ordinary site must retain its original single-request behavior: requests=%d", calls.Load())
	}
	if err == nil || !strings.Contains(err.Error(), "status=502") || response == nil ||
		response.StatusCode != http.StatusBadGateway || response.Request == nil || response.Request.Url != pageURL {
		t.Fatalf("ordinary site must preserve its original HTTP response and error: response=%v, err=%v", response != nil, err)
	}
	if doc == nil || !strings.Contains(doc.Text(), "listing-secret-gateway-body") {
		t.Fatal("ordinary site must preserve its original response document even on HTTP failure")
	}
}
