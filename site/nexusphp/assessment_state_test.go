package nexusphp

import (
	"html"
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

func assessmentStatePage(banner, counters string) string {
	return `<html><body><a href="messages.php">` + html.EscapeString(banner) +
		`</a><a href="myhr.php">` + counters + `</a></body></html>`
}

func assessmentStateTestSite(t *testing.T, respond func(int, http.ResponseWriter)) (*Site, *atomic.Int32) {
	t.Helper()
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/index.php" {
			t.Errorf("unexpected assessment request: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		respond(int(calls.Add(1)), w)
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
	return &Site{
		Name: "assessment-state-test", HttpClient: session, Location: time.UTC,
		SiteConfig: &config.SiteConfigStruct{Type: "nicept", Url: server.URL + "/", AssessmentOnly: true},
	}, calls
}

func TestGetAssessmentStateUsesOneFreshHomepagePerCall(t *testing.T) {
	si, calls := assessmentStateTestSite(t, func(call int, w http.ResponseWriter) {
		if call == 1 {
			io.WriteString(w, assessmentStatePage(assessmentTraditionalFixture, "0/0/20"))
		} else {
			io.WriteString(w, assessmentStatePage(assessmentSimplifiedFixture, "7/2/20"))
		}
	})
	first, firstHnR, err := si.GetAssessmentState()
	if err != nil || first == nil || firstHnR == nil || calls.Load() != 1 {
		t.Fatalf("first snapshot must use one GET: calls=%d, assessment=%v, hr=%v, err=%v", calls.Load(), first != nil, firstHnR != nil, err)
	}
	second, secondHnR, err := si.GetAssessmentState()
	if err != nil || second == nil || secondHnR == nil || calls.Load() != 2 {
		t.Fatalf("next snapshot must perform another single GET: calls=%d, assessment=%v, hr=%v, err=%v", calls.Load(), second != nil, secondHnR != nil, err)
	}
	if first.Uploaded != 0 || firstHnR.Inspecting != 0 || firstHnR.Unreached != 0 ||
		second.Uploaded <= 0 || secondHnR.Inspecting != 7 || secondHnR.Unreached != 2 {
		t.Fatalf("combined state was stale or mixed across pages: first=%+v/%+v, second=%+v/%+v", first, firstHnR, second, secondHnR)
	}
	if first.UpdatedAt != firstHnR.UpdatedAt || second.UpdatedAt != secondHnR.UpdatedAt {
		t.Fatal("each combined snapshot must share its observation time")
	}
}

func TestGetAssessmentStateNeverReturnsPartialState(t *testing.T) {
	for _, test := range []struct {
		name, banner, counters, message string
	}{
		{"missing assessment", "", "0/0/20", "assessment progress unavailable"},
		{"invalid assessment", "unrecognized assessment", "0/0/20", "assessment progress unavailable"},
		{"missing H&R", assessmentTraditionalFixture, "", "site H&R status unavailable"},
		{"invalid H&R", assessmentTraditionalFixture, "0/20", "site H&R status unavailable"},
	} {
		t.Run(test.name, func(t *testing.T) {
			si, calls := assessmentStateTestSite(t, func(_ int, w http.ResponseWriter) {
				io.WriteString(w, assessmentStatePage(test.banner, test.counters))
			})
			assessment, hnr, err := si.GetAssessmentState()
			if err == nil || !strings.Contains(err.Error(), test.message) || assessment != nil || hnr != nil || calls.Load() != 1 {
				t.Fatalf("invalid combined snapshot must fail without partial state or extra requests: calls=%d, assessment=%v, hr=%v, err=%v", calls.Load(), assessment != nil, hnr != nil, err)
			}
		})
	}
}

func TestGetAssessmentStateHTTPFailureDoesNotReturnPageData(t *testing.T) {
	si, calls := assessmentStateTestSite(t, func(_ int, w http.ResponseWriter) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, assessmentStatePage(assessmentTraditionalFixture, "0/0/20"))
	})
	assessment, hnr, err := si.GetAssessmentState()
	if assessment != nil || hnr != nil || calls.Load() != 1 || err == nil ||
		err.Error() != "failed to fetch assessment page: HTTP status 403" {
		t.Fatalf("HTTP error must stop even with parseable body: calls=%d, assessment=%v, hr=%v, err=%v", calls.Load(), assessment != nil, hnr != nil, err)
	}
}
