package helper_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	log "github.com/sirupsen/logrus"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/flags"
	"github.com/sagan/ptool/util/helper"
)

func TestRemoteTorrentDiagnosticsDoNotExposeURLOrResponseSecrets(t *testing.T) {
	// All configuration in this package's tests is local to a fresh directory.
	config.ConfigDir, config.ConfigName, config.ConfigType = t.TempDir(), "ptool", "toml"
	var output bytes.Buffer
	logger := log.StandardLogger()
	oldOutput, oldLevel := logger.Out, logger.Level
	oldHeaders, oldBodies := flags.DumpHeaders, flags.DumpBodies
	t.Cleanup(func() {
		logger.SetOutput(oldOutput)
		logger.SetLevel(oldLevel)
		flags.DumpHeaders, flags.DumpBodies = oldHeaders, oldBodies
	})
	logger.SetOutput(&output)
	logger.SetLevel(log.TraceLevel)
	flags.DumpHeaders, flags.DumpBodies = true, true
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"HTTP failure", "marker-private-response", http.StatusForbidden},
		{"invalid metadata", "d8:announce15:marker-metadatae", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.Header().Set("Content-Type", "application/x-bittorrent")
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer server.Close()
			address := strings.Replace(server.URL, "http://", "http://marker-user:marker-password@", 1) + "/marker-path?passkey=marker-query"
			_, _, _, _, _, _, _, err := helper.GetTorrentContent(address, "", false, true, nil, false, nil)
			if err == nil || strings.Contains(err.Error(), "marker-") || requests.Load() != 1 {
				t.Fatalf("unsafe or unexpected failure: requests=%d err=%v", requests.Load(), err)
			}
		})
	}
	if strings.Contains(output.String(), "marker-") {
		t.Fatalf("remote torrent diagnostics exposed credentials or metadata: %s", output.String())
	}
}
