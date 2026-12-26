package nexusphp

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/flags"
	log "github.com/sirupsen/logrus"
)

func TestDownloadTorrentUsesSelectedPasskeyWithoutLoggingIt(t *testing.T) {
	var logs bytes.Buffer
	logger := log.StandardLogger()
	previousOutput, previousLevel := logger.Out, logger.Level
	previousHeaders, previousBodies := flags.DumpHeaders, flags.DumpBodies
	defer func() {
		logger.SetOutput(previousOutput)
		logger.SetLevel(previousLevel)
		flags.DumpHeaders, flags.DumpBodies = previousHeaders, previousBodies
	}()
	logger.SetOutput(&logs)
	logger.SetLevel(log.TraceLevel)
	flags.DumpHeaders, flags.DumpBodies = true, true
	for _, test := range []struct{ name, configured, cached, want string }{
		{"configured only", "marker-configured", "", "marker-configured"},
		{"configured wins", "marker-configured", "marker-cached", "marker-configured"},
		{"cached fallback", "", "marker-cached", "marker-cached"},
		{"query escaping", "marker+with&reserved=chars", "", "marker+with&reserved=chars"},
	} {
		t.Run(test.name, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.URL.Query().Get("passkey") != test.want {
					t.Error("request did not use the selected passkey")
				}
				if r.URL.Query().Get("id") != "123" {
					t.Error("torrent id changed")
				}
				w.Header().Set("Content-Type", "application/x-bittorrent")
				w.Write([]byte("marker-torrent-body"))
			}))
			defer server.Close()
			instance, err := NewSite("passkey-test-"+test.name, &config.SiteConfigStruct{
				Url: server.URL + "/", Name: "passkey-test-" + test.name, UsePasskey: true, Passkey: test.configured,
				UserAgent: "ptool-test", Impersonate: constants.NONE, Ja3: constants.NONE,
				H2Fingerprint: constants.NONE, Proxy: constants.NONE, Timeout: 2,
			}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			np := instance.(*Site)
			defer np.HttpClient.Close()
			np.passkey = test.cached
			body, _, err := np.DownloadTorrentById("123")
			if err != nil || string(body) != "marker-torrent-body" || requests != 1 {
				t.Fatalf("download failed or performed an unnecessary listing request: requests=%d err=%v", requests, err)
			}
		})
	}
	if strings.Contains(logs.String(), "marker-") {
		t.Fatalf("passkey or torrent contents leaked: %s", logs.String())
	}
}

func TestPurgeAllowsPasskeyDiscoveryToRecoverAfterTemporaryFailure(t *testing.T) {
	var listings atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/torrents.php" {
			if listings.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			page := iloliCandidatePage(iloliCandidateRow("123", "405", ""))
			w.Write([]byte(strings.Replace(page, "download.php?id=123", "download.php?id=123&amp;passkey=recovered", 1)))
			return
		}
		if r.URL.Query().Get("passkey") != "recovered" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/x-bittorrent")
		w.Write([]byte("torrent-body"))
	}))
	defer server.Close()
	instance, err := NewSite("passkey-recovery", &config.SiteConfigStruct{
		Name: "passkey-recovery", Url: server.URL + "/", UsePasskey: true,
		UserAgent: "ptool-test", Impersonate: constants.NONE, Ja3: constants.NONE,
		H2Fingerprint: constants.NONE, Proxy: constants.NONE, Timeout: 2,
	}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	np := instance.(*Site)
	defer np.HttpClient.Close()
	if _, _, err := np.DownloadTorrentById("123"); err == nil {
		t.Fatal("missing passkey unexpectedly downloaded successfully")
	}
	if listings.Load() != 1 || np.dlExtraParamsErr == nil {
		t.Fatal("temporary discovery failure was not recorded")
	}
	np.PurgeCache()
	body, _, err := np.DownloadTorrentById("123")
	if err != nil || string(body) != "torrent-body" || listings.Load() != 2 {
		t.Fatalf("purged site did not recover discovery: listings=%d err=%v", listings.Load(), err)
	}
	// Fetched credentials must be refreshed together when an account's key is
	// rotated; explicit SiteConfig.Passkey is unaffected by clearing this cache.
	np.cuhash, np.digitHashPasskey = "cached-cuhash", "cached-digithash"
	np.PurgeCache()
	if np.passkey != "" || np.cuhash != "" || np.digitHashPasskey != "" || np.dlExtraParamsErr != nil {
		t.Fatal("purge retained derived download credentials")
	}
}
