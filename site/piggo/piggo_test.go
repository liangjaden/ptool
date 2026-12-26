package piggo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const testAuthorization = "Bearer 0123456789abcdef0123456789abcdef"

func testSite(t *testing.T, handler http.HandlerFunc) *Site {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(time.Second)
	t.Cleanup(session.Close)
	return &Site{name: "piggo", cfg: &config.SiteConfigStruct{}, http: session, authorization: testAuthorization,
		apiBase: server.URL, ctx: context.Background()}
}

func TestCookieAndPasskeyCannotEnablePiggo(t *testing.T) {
	for _, cfg := range []*config.SiteConfigStruct{
		{Cookie: "old-cookie", Passkey: "old-passkey"},
		{HttpHeaders: [][]string{{"Authorization", "Bearer wrong"}}},
		{HttpHeaders: [][]string{{"Authorization", testAuthorization}, {"authorization", testAuthorization}}},
	} {
		if _, err := NewSite("piggo", cfg, &config.ConfigStruct{}); err == nil {
			t.Fatal("accepted missing, invalid or duplicate token")
		}
	}
}

func TestStatusUsesLaboratoryPOSTAndRejectsAccountGates(t *testing.T) {
	for _, test := range []struct {
		name, body string
		fail       bool
	}{
		{"valid", `{"user":{"username":"tester","enabled":true,"download_allowed":true,"stats":{"uploaded":"7.25 TB","downloaded":"0 B"}},"notice_gate":null,"wiki_gate":null}`, false},
		{"disabled", `{"user":{"username":"tester","enabled":false,"download_allowed":true}}`, true},
		{"unknown permission", `{"user":{"username":"tester","enabled":true}}`, true},
		{"wiki gate", `{"user":{"username":"tester","enabled":true,"download_allowed":true},"wiki_gate":{"id":1}}`, true},
		{"missing counters", `{"user":{"username":"tester","enabled":true,"download_allowed":true}}`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := testSite(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/api/me" || r.Method != "POST" || r.Header.Get("Authorization") != testAuthorization || r.Header.Get("Cookie") != "" {
					t.Errorf("incorrect API method, path or credential scope")
				}
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`{"code":0,"data":` + test.body + `}`))
			})
			status, err := s.GetStatus()
			if (err != nil) != test.fail {
				t.Fatalf("status=%+v, err=%v", status, err)
			}
			if err == nil && (status.UserName != "tester" || status.UserDownloaded != 0 || status.UserUploaded <= 0) {
				t.Fatalf("bad counters: %+v", status)
			}
		})
	}
}

func TestAPIFailuresDoNotRetryOrLeakBody(t *testing.T) {
	for _, test := range []struct {
		status       int
		body, reason string
	}{
		{403, `{"code":0,"data":{"code":"notice_unread","notice_gate":{"body_md":"secret"}}}`, "required unread notice"},
		{429, `{"code":429,"msg":"secret"}`, "rate limited"},
		{401, `{"code":401,"msg":"secret"}`, "HTTP 401"},
		{200, `{"code":0,"data":null}`, "missing data"},
		{200, `{"data":{}}`, "missing data"},
		{200, `<html>secret</html>`, "invalid JSON"},
	} {
		calls := 0
		s := testSite(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
			w.WriteHeader(test.status)
			w.Write([]byte(test.body))
		})
		var result map[string]any
		err := s.api("/me", map[string]any{}, &result)
		if err == nil || !strings.Contains(err.Error(), test.reason) || strings.Contains(err.Error(), "secret") || calls != 1 {
			t.Fatalf("calls=%d, err=%v", calls, err)
		}
	}
}

func TestSearchNeverFabricatesFreeOrHRExemption(t *testing.T) {
	s := testSite(t, func(w http.ResponseWriter, r *http.Request) {
		var q map[string]any
		if json.NewDecoder(r.Body).Decode(&q) != nil || q["q"] != "test" {
			t.Error("missing search JSON")
		}
		w.Write([]byte(`{"code":0,"data":{"items":[{"id":12,"name":"test","size":1024,"seeders":2,"leechers":1,"times_completed":4,"added_at":"2026-11-24 12:00:00"}],"page":1,"pages":2}}`))
	})
	rows, err := s.SearchTorrents("test", "")
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	row := rows[0]
	if row.DownloadMultiplier == 0 || !row.HasHnR || !row.Paid || !row.PolicyUnknown || row.DiscountEndTime != -1 || !row.HasTag("piggo:policy-unknown") {
		t.Fatalf("unsafe policy defaults: %+v", row)
	}
	var output bytes.Buffer
	site.PrintTorrents(&output, rows, "", time.Now().Unix(), true, false, nil)
	if !strings.Contains(output.String(), "?") || strings.Contains(output.String(), "!$") {
		t.Fatalf("unknown policy displayed as established rules: %s", output.String())
	}
	if _, err := s.GetLatestTorrents(true); err == nil {
		t.Fatal("API brush enabled without account-ratio opt-in")
	}
}

func TestDownloadsRejectUntrustedLinksAndLegacyURLs(t *testing.T) {
	for _, link := range []string{"https://evil.example/v1/web/torrents/12/dl/x", "https://api.piggo.me/v1/web/torrents/13/dl/x", "http://piggo.me/v1/web/torrents/12/dl/x", "https://piggo.me/v1/web/torrents/12/dl/x?passkey=secret"} {
		s := testSite(t, func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"url": link}})
		})
		if _, _, err := s.DownloadTorrentById("12"); err == nil {
			t.Fatal("accepted untrusted link")
		}
		if _, _, _, err := s.DownloadTorrent("https://piggo.me/download.php?id=12&passkey=secret"); err == nil {
			t.Fatal("accepted legacy URL")
		}
	}
}

func TestRequestCredentialsAndRedirectsAreIsolated(t *testing.T) {
	followed := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { followed = true }))
	defer target.Close()
	s := testSite(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("download received API credentials")
		}
		http.Redirect(w, r, target.URL, http.StatusFound)
	})
	res, err := s.request(http.MethodGet, s.apiBase, nil, false)
	if err != nil || res.StatusCode != 302 || followed {
		t.Fatalf("redirect leaked or failed: followed=%v err=%v", followed, err)
	}
}

func TestRateWaitCanBeCancelledAndPurgeDoesNotResetIt(t *testing.T) {
	s := testSite(t, func(w http.ResponseWriter, r *http.Request) { t.Error("cancelled request reached API") })
	s.interval = time.Hour
	s.lastRequest = time.Now()
	s.PurgeCache()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	s.SetContext(ctx)
	_, err := s.request(http.MethodPost, s.apiBase, map[string]any{}, true)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait was not cancelled: %v", err)
	}
}
