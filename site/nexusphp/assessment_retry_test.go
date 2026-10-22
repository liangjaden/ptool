package nexusphp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/PuerkitoBio/goquery"

	"github.com/sagan/ptool/config"
)

func TestAssessmentRetryClosesIdleOnlyBeforeTimeoutRetries(t *testing.T) {
	for _, test := range []struct {
		name          string
		statuses      []int
		timeouts      []bool
		wantCloses    int
		acceptAny     bool
		wantErrSuffix string
	}{
		{"two timeouts then success", []int{0, 0, 200}, []bool{true, true, false}, 2, false, ""},
		{"timeout with response then success", []int{200, 200}, []bool{true, false}, 1, false, ""},
		{"gateway then timeout then success", []int{502, 200, 200}, []bool{false, true, false}, 1, false, ""},
		{"gateway then success", []int{503, 200}, []bool{false, false}, 0, false, ""},
		{"three timeouts", []int{0, 0, 0}, []bool{true, true, true}, 2, false, "timeout"},
		{"timeout partial body and accept-any", []int{200, 200, 200}, []bool{true, true, true}, 2, true, "timeout"},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := assessmentTestDoc(t, "retry result")
			calls, closes := 0, 0
			var sleeps []time.Duration
			got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
				if calls >= len(test.statuses) {
					t.Fatal("request exceeded expected retry sequence")
				}
				status, timedOut := test.statuses[calls], test.timeouts[calls]
				calls++
				var res *azuretls.Response
				if status != 0 {
					res = &azuretls.Response{StatusCode: status}
				}
				if timedOut {
					return doc, res, context.DeadlineExceeded
				}
				if status != 200 {
					return doc, res, errors.New("secret gateway body")
				}
				return doc, res, nil
			}, test.acceptAny, func(delay time.Duration) {
				sleeps = append(sleeps, delay)
			}, func() { closes++ })
			wantSleeps := []time.Duration{500 * time.Millisecond}
			if len(test.statuses) == 3 {
				wantSleeps = append(wantSleeps, time.Second)
			}
			if calls != len(test.statuses) || closes != test.wantCloses || !reflect.DeepEqual(sleeps, wantSleeps) {
				t.Fatalf("unexpected retry/reset policy: calls=%d closes=%d sleeps=%v", calls, closes, sleeps)
			}
			if test.wantErrSuffix != "" {
				if got != nil || err == nil || err.Error() != "failed to fetch assessment page: "+test.wantErrSuffix+"; category=transport_timeout" {
					t.Fatalf("exhausted timeout must reject partial body safely: doc=%v err=%v", got != nil, err)
				}
			} else if got != doc || err != nil {
				t.Fatalf("retry recovery failed: doc=%v err=%v", got == doc, err)
			}
		})
	}
}

func TestAssessmentAuthAndRateLimitOverrideTimeoutRetry(t *testing.T) {
	for _, acceptAny := range []bool{false, true} {
		for _, test := range []struct {
			name, responseURL, requestURL string
			status                        int
			want                          string
		}{
			{"unauthorized", "", "", 401, "HTTP status 401"},
			{"forbidden", "", "", 403, "HTTP status 403"},
			{"rate limited", "", "", 429, "HTTP status 429"},
			{"login response", "https://example.invalid/login.php?secret=token", "", 502, "requires login"},
			{"login request", "", "https://example.invalid/login.php?secret=token", 504, "requires login"},
		} {
			t.Run(fmt.Sprintf("%s/accept-any=%v", test.name, acceptAny), func(t *testing.T) {
				calls := 0
				got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
					calls++
					return assessmentTestDoc(t, "blocked response"), &azuretls.Response{
						StatusCode: test.status, Url: test.responseURL, Request: &azuretls.Request{Url: test.requestURL},
					}, context.DeadlineExceeded
				}, acceptAny, func(time.Duration) {
					t.Fatal("authentication/rate-limit must not back off")
				}, func() { t.Fatal("authentication/rate-limit must not reset connections") })
				if calls != 1 || got != nil || err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "secret") {
					t.Fatalf("blocked response must fail once with safe cause: calls=%d doc=%v err=%v", calls, got != nil, err)
				}
			})
		}
	}
}

func TestAssessmentExhaustedGatewayRejectsAcceptAnyAndParseableBody(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		for _, fetchErr := range []error{nil, errors.New("secret gateway response details")} {
			t.Run(fmt.Sprintf("status=%d/fetch-error=%v", status, fetchErr != nil), func(t *testing.T) {
				calls := 0
				doc := assessmentTestDoc(t, assessmentTraditionalFixture)
				var sleeps []time.Duration
				got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
					calls++
					return doc, &azuretls.Response{StatusCode: status}, fetchErr
				}, true, func(delay time.Duration) {
					sleeps = append(sleeps, delay)
				}, func() { t.Fatal("gateway status alone must not clear idle connections") })
				if calls != 3 || got != nil || err == nil ||
					err.Error() != fmt.Sprintf("failed to fetch assessment page: HTTP status %d", status) ||
					!reflect.DeepEqual(sleeps, []time.Duration{500 * time.Millisecond, time.Second}) {
					t.Fatalf("accept-any must not admit exhausted gateway body: calls=%d doc=%v sleeps=%v err=%v", calls, got != nil, sleeps, err)
				}
			})
		}
	}
}

func TestAssessmentListingRetriesRealTimeoutTwiceThenRecovers(t *testing.T) {
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			<-r.Context().Done()
			return
		}
		io.WriteString(w, `<html><body><div id="recovered">ready</div></body></html>`)
	}))
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(100 * time.Millisecond)
	si := &Site{HttpClient: session, SiteConfig: &config.SiteConfigStruct{Url: server.URL + "/", AssessmentOnly: true}}
	t.Cleanup(si.closeAssessmentIdleConnections)
	doc, response, err := si.getTorrentListingPage(server.URL + "/torrents.php")
	if err != nil || response != nil || doc == nil || doc.Find("#recovered").Text() != "ready" || calls.Load() != 3 {
		t.Fatalf("real timeouts must allow exactly two retries: calls=%d doc=%v response=%v err=%v", calls.Load(), doc != nil, response != nil, err)
	}
}

func TestAssessmentIdleResetPreservesActiveConnections(t *testing.T) {
	for _, assessmentOnly := range []bool{true, false} {
		t.Run(fmt.Sprint(assessmentOnly), func(t *testing.T) {
			activeStarted, releaseActive := make(chan struct{}), make(chan struct{})
			connections := &atomic.Int32{}
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/active" {
					close(activeStarted)
					select {
					case <-releaseActive:
					case <-r.Context().Done():
						return
					}
				}
				io.WriteString(w, `<html><body>ready</body></html>`)
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			server.Start()
			t.Cleanup(server.Close)
			session := azuretls.NewSession()
			session.SetTimeout(2 * time.Second)
			si := &Site{HttpClient: session, SiteConfig: &config.SiteConfigStruct{Url: server.URL + "/", AssessmentOnly: assessmentOnly}}
			t.Cleanup(func() {
				if session.Transport != nil {
					session.Transport.CloseIdleConnections()
				}
			})
			activeResult := make(chan error, 1)
			go func() {
				_, err := session.Get(server.URL + "/active")
				activeResult <- err
			}()
			select {
			case <-activeStarted:
			case <-time.After(time.Second):
				t.Fatal("active request did not start")
			}
			// Keep the active request blocked while a second connection becomes idle.
			for range 2 {
				if _, err := session.Get(server.URL + "/warm"); err != nil {
					t.Fatal(err)
				}
			}
			if connections.Load() != 2 {
				t.Fatalf("normal requests should reuse the idle connection: got %d total connections", connections.Load())
			}
			si.closeAssessmentIdleConnections()
			select {
			case err := <-activeResult:
				t.Fatalf("idle reset interrupted active request: %v", err)
			default:
			}
			if _, err := session.Get(server.URL + "/warm"); err != nil {
				t.Fatal(err)
			}
			wantConnections := int32(2)
			if assessmentOnly {
				wantConnections = 3
			}
			if connections.Load() != wantConnections {
				t.Fatalf("idle reset assessment=%v: connections=%d want=%d", assessmentOnly, connections.Load(), wantConnections)
			}
			close(releaseActive)
			select {
			case err := <-activeResult:
				if err != nil {
					t.Fatalf("active request must complete after idle reset: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("active request did not complete after release")
			}
		})
	}
}
