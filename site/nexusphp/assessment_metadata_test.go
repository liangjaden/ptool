package nexusphp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

func metadataTestResponse(status int, contentType string) *azuretls.Response {
	return &azuretls.Response{
		StatusCode: status, Body: []byte("metadata-secret-body"),
		Header: map[string][]string{"Content-Type": {contentType}},
	}
}

func TestAssessmentMetadataRetryBoundAndIdleReset(t *testing.T) {
	for _, test := range []struct {
		name       string
		statuses   []int
		timeouts   []bool
		wantCloses int
		wantKind   site.AssessmentFetchFailure
		wantStatus int
	}{
		{"timeouts recover", []int{0, 0, 200}, []bool{true, true, false}, 2, 0, 0},
		{"response timeout recovers", []int{200, 200}, []bool{true, false}, 1, 0, 0},
		{"502 recovers", []int{502, 200}, []bool{false, false}, 0, 0, 0},
		{"503 recovers", []int{503, 200}, []bool{false, false}, 0, 0, 0},
		{"504 recovers", []int{504, 200}, []bool{false, false}, 0, 0, 0},
		{"gateway exhausted", []int{502, 503, 504}, []bool{false, false, false}, 0, site.AssessmentFetchHTTP, 504},
		{"timeouts exhausted", []int{0, 0, 0}, []bool{true, true, true}, 2, site.AssessmentFetchTimeout, 0},
		{"mixed failures exhausted", []int{0, 502, 0}, []bool{true, false, true}, 1, site.AssessmentFetchTimeout, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls, closes := 0, 0
			var sleeps []time.Duration
			got, err := fetchAssessmentTorrentWithRetry(func() (*azuretls.Response, error) {
				if calls >= len(test.statuses) {
					t.Fatal("metadata request exceeded its retry sequence")
				}
				status, timedOut := test.statuses[calls], test.timeouts[calls]
				calls++
				var res *azuretls.Response
				if status != 0 {
					contentType := "application/x-bittorrent"
					if status != 200 {
						contentType = "text/html"
					}
					res = metadataTestResponse(status, contentType)
				}
				if timedOut {
					return res, fmt.Errorf("secret request URL and Cookie: %w", context.DeadlineExceeded)
				}
				return res, nil
			}, func(delay time.Duration) { sleeps = append(sleeps, delay) }, func() { closes++ })
			wantSleeps := []time.Duration{500 * time.Millisecond}
			if len(test.statuses) == 3 {
				wantSleeps = append(wantSleeps, time.Second)
			}
			if calls != len(test.statuses) || closes != test.wantCloses || !reflect.DeepEqual(sleeps, wantSleeps) {
				t.Fatalf("metadata retry policy differs: calls=%d closes=%d sleeps=%v", calls, closes, sleeps)
			}
			if test.wantKind == 0 {
				if err != nil || !bytes.Equal(got, []byte("metadata-secret-body")) {
					t.Fatalf("metadata retry did not recover: got-body=%v err=%v", got != nil, err)
				}
			} else {
				var safe *site.AssessmentFetchError
				if got != nil || !errors.As(err, &safe) || safe.Kind != test.wantKind || safe.HTTPStatus != test.wantStatus ||
					strings.Contains(err.Error(), "secret") || errors.Unwrap(err) != nil {
					t.Fatalf("metadata failure must contain only safe category/status: got-body=%v err=%v", got != nil, err)
				}
			}
		})
	}
}

func TestAssessmentMetadataRejectsUnsafeResponseWithoutRetry(t *testing.T) {
	for _, test := range []struct {
		name     string
		res      *azuretls.Response
		err      error
		wantKind site.AssessmentFetchFailure
		status   int
	}{
		{"401 overrides timeout", metadataTestResponse(401, "text/html"), context.DeadlineExceeded, site.AssessmentFetchHTTP, 401},
		{"403 overrides timeout", metadataTestResponse(403, "text/html"), context.DeadlineExceeded, site.AssessmentFetchHTTP, 403},
		{"429 overrides timeout", metadataTestResponse(429, "text/html"), context.DeadlineExceeded, site.AssessmentFetchHTTP, 429},
		{"404", metadataTestResponse(404, "text/html"), nil, site.AssessmentFetchHTTP, 404},
		{"HTML", metadataTestResponse(200, "text/html; secret=token"), nil, site.AssessmentFetchContentType, 0},
		{"malformed MIME", metadataTestResponse(200, "application/x-bittorrent; secret=\""), nil, site.AssessmentFetchContentType, 0},
		{"transport", nil, errors.New("Get https://secret.invalid/?passkey=secret: Cookie=session=secret"), site.AssessmentFetchTransport, 0},
		{"missing response", nil, nil, site.AssessmentFetchTransport, 0},
		{"error with body", metadataTestResponse(200, "application/x-bittorrent"), errors.New("secret body read failure"), site.AssessmentFetchTransport, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			got, err := fetchAssessmentTorrentWithRetry(func() (*azuretls.Response, error) {
				calls++
				return test.res, test.err
			}, func(time.Duration) { t.Fatal("unsafe response must not back off") },
				func() { t.Fatal("unsafe response must not reset connections") })
			var safe *site.AssessmentFetchError
			if calls != 1 || got != nil || !errors.As(err, &safe) || safe.Kind != test.wantKind || safe.HTTPStatus != test.status ||
				strings.Contains(err.Error(), "secret") || errors.Unwrap(err) != nil {
				t.Fatalf("unsafe metadata response must fail once without raw details: calls=%d got-body=%v err=%v", calls, got != nil, err)
			}
		})
	}
	for _, requestURL := range []bool{false, true} {
		res := metadataTestResponse(502, "text/html")
		if requestURL {
			res.Request = &azuretls.Request{Url: "https://secret.invalid/login.php?passkey=secret"}
		} else {
			res.Url = "https://secret.invalid/login.php?passkey=secret"
		}
		got, err := fetchAssessmentTorrentWithRetry(func() (*azuretls.Response, error) { return res, context.DeadlineExceeded },
			func(time.Duration) { t.Fatal("login must not retry") }, func() { t.Fatal("login must not reset") })
		var safe *site.AssessmentFetchError
		if got != nil || !errors.As(err, &safe) || safe.Kind != site.AssessmentFetchLogin || strings.Contains(err.Error(), "secret") {
			t.Fatalf("login must override gateway/timeout safely: got-body=%v err=%v", got != nil, err)
		}
	}
}

func TestAssessmentMetadataRetainsOriginalAcceptedMIMETypes(t *testing.T) {
	for _, contentType := range []string{"", "application/octet-stream", "application/x-bittorrent", "application/x-bittorrent; charset=binary"} {
		t.Run(contentType, func(t *testing.T) {
			got, err := fetchAssessmentTorrentWithRetry(func() (*azuretls.Response, error) {
				return metadataTestResponse(200, contentType), nil
			}, func(time.Duration) { t.Fatal("valid MIME must not retry") }, nil)
			if err != nil || len(got) == 0 {
				t.Fatalf("previously accepted metadata MIME must remain accepted: %v", err)
			}
		})
	}
}

func metadataDownloadTestSite(t *testing.T, assessmentOnly bool, respond http.HandlerFunc) (*Site, string) {
	t.Helper()
	server := httptest.NewServer(respond)
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(100 * time.Millisecond)
	t.Cleanup(func() {
		if session.Transport != nil {
			session.Transport.CloseIdleConnections()
		}
		session.Close()
	})
	return &Site{
		Name: "metadata-test", HttpClient: session,
		SiteConfig: &config.SiteConfigStruct{Url: server.URL + "/", AssessmentOnly: assessmentOnly,
			Cookie: "session=metadata-secret-cookie", UserAgent: "metadata-test"},
		torrentsParserOption: &TorrentsParserOption{},
	}, server.URL
}

func TestAssessmentMetadataDownloadRoutesRetryGETOnly(t *testing.T) {
	for _, directURL := range []bool{false, true} {
		t.Run(fmt.Sprintf("direct-URL=%v", directURL), func(t *testing.T) {
			calls := &atomic.Int32{}
			si, baseURL := metadataDownloadTestSite(t, true, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.Header.Get("Cookie") != "session=metadata-secret-cookie" {
					t.Error("metadata must retain authenticated GET semantics")
				}
				if calls.Add(1) == 1 {
					w.WriteHeader(http.StatusBadGateway)
					io.WriteString(w, "metadata-secret-gateway-body")
					return
				}
				w.Header().Set("Content-Type", "application/x-bittorrent")
				w.Header().Set("Content-Disposition", `attachment; filename="metadata-secret-filename.torrent"`)
				io.WriteString(w, "metadata-test-body")
			})
			input := "metadata-test.42"
			if directURL {
				input = baseURL + "/download.php?id=42&passkey=metadata-secret-passkey"
			}
			body, filename, id, err := si.DownloadTorrent(input)
			if err != nil || string(body) != "metadata-test-body" || id != "42" ||
				filename != "metadata-test.42.torrent" || calls.Load() != 2 {
				t.Fatalf("assessment metadata route did not recover safely: body=%v safe-filename=%v id-ok=%v calls=%d err=%v",
					body != nil, filename == "metadata-test.42.torrent", id == "42", calls.Load(), err)
			}
		})
	}
}

func TestAssessmentMetadataDownloadRetriesActualTimeout(t *testing.T) {
	calls := &atomic.Int32{}
	si, _ := metadataDownloadTestSite(t, true, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/x-bittorrent")
		io.WriteString(w, "metadata-test-body")
	})
	body, _, err := si.DownloadTorrentById("42")
	if err != nil || string(body) != "metadata-test-body" || calls.Load() != 3 {
		t.Fatalf("actual metadata timeouts must allow two retries: body=%v calls=%d err=%v", body != nil, calls.Load(), err)
	}
}

func TestOrdinaryMetadataDownloadRetainsSingleRequest(t *testing.T) {
	calls := &atomic.Int32{}
	si, _ := metadataDownloadTestSite(t, false, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
		io.WriteString(w, "ordinary gateway body")
	})
	body, _, err := si.DownloadTorrentById("42")
	var safe *site.AssessmentFetchError
	if body != nil || err == nil || calls.Load() != 1 || errors.As(err, &safe) {
		t.Fatalf("ordinary metadata path must retain the original one-request behavior: body=%v calls=%d err=%v", body != nil, calls.Load(), err)
	}
}

func TestAssessmentMetadataTimeoutDefaultsAndValidation(t *testing.T) {
	si, _ := metadataDownloadTestSite(t, true, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-bittorrent")
		io.WriteString(w, "metadata-test-body")
	})
	sessionTimeout := si.HttpClient.TimeOut
	var requestTimeouts []time.Duration
	si.HttpClient.PreHook = func(req *azuretls.Request) error {
		requestTimeouts = append(requestTimeouts, req.TimeOut)
		return nil
	}
	download := func(wantTimeout time.Duration) {
		t.Helper()
		body, _, err := si.DownloadTorrentById("42")
		if err != nil || string(body) != "metadata-test-body" {
			t.Fatalf("metadata timeout configuration prevented a valid download: body=%v err=%v", body != nil, err)
		}
		if got := requestTimeouts[len(requestTimeouts)-1]; got != wantTimeout {
			t.Fatalf("effective metadata request timeout=%s, want %s", got, wantTimeout)
		}
		if si.HttpClient.TimeOut != sessionTimeout ||
			si.HttpClient.Transport.ResponseHeaderTimeout != sessionTimeout ||
			si.HttpClient.Transport.TLSHandshakeTimeout != sessionTimeout {
			t.Fatal("metadata timeout must not alter the session or transport timeout budgets")
		}
	}

	download(sessionTimeout)
	if err := si.SetAssessmentMetadataTimeout(time.Second); err != nil {
		t.Fatalf("positive metadata timeout was rejected: %v", err)
	}
	download(time.Second)
	if err := si.SetAssessmentMetadataTimeout(-time.Nanosecond); err == nil {
		t.Fatal("negative metadata timeout must be rejected")
	}
	download(time.Second)
	if err := si.SetAssessmentMetadataTimeout(0); err != nil {
		t.Fatalf("zero metadata timeout must restore session inheritance: %v", err)
	}
	download(sessionTimeout)
	if len(requestTimeouts) != 4 {
		t.Fatalf("timeout configuration must not add metadata requests: got %d, want 4", len(requestTimeouts))
	}
}

func TestAssessmentMetadataTimeoutAllowsSlowBodyWithoutExtendingPages(t *testing.T) {
	var metadataCalls, pageCalls atomic.Int32
	si, _ := metadataDownloadTestSite(t, true, func(w http.ResponseWriter, r *http.Request) {
		metadata := r.URL.Path == "/download.php"
		if metadata {
			metadataCalls.Add(1)
			w.Header().Set("Content-Type", "application/x-bittorrent")
		} else {
			pageCalls.Add(1)
			w.Header().Set("Content-Type", "text/html")
		}
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		timer := time.NewTimer(250 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
		}
		if metadata {
			io.WriteString(w, "metadata-test-body")
		} else {
			io.WriteString(w, "<html><body>assessment-test-page</body></html>")
		}
	})
	sessionTimeout := si.HttpClient.TimeOut
	var requestTimeouts []time.Duration
	si.HttpClient.PreHook = func(req *azuretls.Request) error {
		requestTimeouts = append(requestTimeouts, req.TimeOut)
		return nil
	}
	if err := si.SetAssessmentMetadataTimeout(time.Second); err != nil {
		t.Fatalf("positive metadata timeout was rejected: %v", err)
	}
	body, _, err := si.DownloadTorrentById("42")
	if err != nil || string(body) != "metadata-test-body" || metadataCalls.Load() != 1 {
		t.Fatalf("longer metadata timeout must allow a slow complete body: body=%v calls=%d err=%v",
			body != nil, metadataCalls.Load(), err)
	}
	doc, err := si.getAssessmentPage("index.php")
	if doc != nil || err == nil || !strings.Contains(err.Error(), "timeout") || pageCalls.Load() != 3 {
		t.Fatalf("assessment pages must retain their original body timeout and retry bound: document=%v calls=%d err=%v",
			doc != nil, pageCalls.Load(), err)
	}
	wantTimeouts := []time.Duration{time.Second, sessionTimeout, sessionTimeout, sessionTimeout}
	if !reflect.DeepEqual(requestTimeouts, wantTimeouts) || si.HttpClient.TimeOut != sessionTimeout ||
		si.HttpClient.Transport.ResponseHeaderTimeout != sessionTimeout ||
		si.HttpClient.Transport.TLSHandshakeTimeout != sessionTimeout {
		t.Fatalf("metadata override escaped its request: effective timeouts=%v, want %v", requestTimeouts, wantTimeouts)
	}
}

func TestAssessmentMetadataTimeoutRetainsThreeAttemptLimit(t *testing.T) {
	si, _ := metadataDownloadTestSite(t, true, func(w http.ResponseWriter, r *http.Request) {
		t.Error("the timeout hook must fail before network I/O")
	})
	sessionTimeout := si.HttpClient.TimeOut
	if err := si.SetAssessmentMetadataTimeout(time.Second); err != nil {
		t.Fatalf("positive metadata timeout was rejected: %v", err)
	}
	calls := 0
	si.HttpClient.PreHook = func(req *azuretls.Request) error {
		calls++
		if req.Method != http.MethodGet || req.TimeOut != time.Second {
			t.Error("each read-only metadata attempt must receive the explicit timeout")
		}
		return context.DeadlineExceeded
	}
	body, _, err := si.DownloadTorrentById("42")
	var safe *site.AssessmentFetchError
	if body != nil || !errors.As(err, &safe) || safe.Kind != site.AssessmentFetchTimeout || calls != 3 ||
		si.HttpClient.TimeOut != sessionTimeout {
		t.Fatalf("metadata timeout override must retain exactly three bounded attempts: body=%v calls=%d err=%v",
			body != nil, calls, err)
	}
}
