package qbittorrent

import (
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
)

type capturedAssessmentLimits struct {
	method      string
	contentType string
	form        url.Values
	torrent     string
	err         error
}

func assessmentLimitsClient(t *testing.T, handler http.HandlerFunc) client.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	instance, err := NewClient("assessment-test", &config.ClientConfigStruct{
		Url: server.URL + "/", QbittorrentNoLogin: true,
	}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	return instance
}

func requireAssessmentLimits(t *testing.T, form url.Values, expected map[string]string) {
	t.Helper()
	for field, value := range expected {
		if values := form[field]; !reflect.DeepEqual(values, []string{value}) {
			t.Errorf("%s=%v; want exactly [%s]", field, values, value)
		}
	}
}

func TestAddTorrentDisableSeedingLimits(t *testing.T) {
	for _, test := range []struct {
		name  string
		ratio float64
		time  int64
	}{
		{"defaults", 0, 0},
		{"overrides explicit stopping limits", 2, 600},
	} {
		t.Run(test.name, func(t *testing.T) {
			captured := make(chan capturedAssessmentLimits, 1)
			instance := assessmentLimitsClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v2/torrents/add" {
					http.NotFound(w, r)
					return
				}
				request := capturedAssessmentLimits{method: r.Method, contentType: r.Header.Get("Content-Type")}
				request.err = r.ParseMultipartForm(1 << 20)
				if request.err == nil {
					defer r.MultipartForm.RemoveAll()
					request.form = r.MultipartForm.Value
					file, _, err := r.FormFile("torrents")
					request.err = err
					if err == nil {
						contents, err := io.ReadAll(file)
						file.Close()
						request.torrent, request.err = string(contents), err
					}
				}
				captured <- request
				io.WriteString(w, "Ok.")
			})
			const torrentContent = "local assessment torrent fixture"
			err := instance.AddTorrent([]byte(torrentContent), &client.TorrentOption{
				DisableSeedingLimits: true, RatioLimit: test.ratio, SeedingTimeLimit: test.time,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			var request capturedAssessmentLimits
			select {
			case request = <-captured:
			default:
				t.Fatal("AddTorrent returned without sending an add request")
			}
			if request.err != nil {
				t.Fatal(request.err)
			}
			mediaType, params, err := mime.ParseMediaType(request.contentType)
			if err != nil || mediaType != "multipart/form-data" || params["boundary"] == "" || request.method != http.MethodPost {
				t.Fatalf("expected multipart POST, got %s %q (%v)", request.method, request.contentType, err)
			}
			if request.torrent != torrentContent {
				t.Fatalf("multipart torrent changed: %q", request.torrent)
			}
			requireAssessmentLimits(t, request.form, map[string]string{
				"ratioLimit": "-1", "seedingTimeLimit": "-1", "inactiveSeedingTimeLimit": "-1",
			})
		})
	}
}

func TestModifyTorrentDisableSeedingLimits(t *testing.T) {
	for _, test := range []struct {
		name    string
		disable bool
		ratio   float64
		time    int64
		want    map[string]string
	}{
		{"defaults", true, 0, 0, map[string]string{
			"ratioLimit": "-1", "seedingTimeLimit": "-1", "inactiveSeedingTimeLimit": "-1",
		}},
		{"overrides explicit stopping limits", true, 2, 600, map[string]string{
			"ratioLimit": "-1", "seedingTimeLimit": "-1", "inactiveSeedingTimeLimit": "-1",
		}},
		{"ordinary limits retain inactive global default", false, 2, 600, map[string]string{
			"ratioLimit": "2", "seedingTimeLimit": "11", "inactiveSeedingTimeLimit": "-2",
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			captured := make(chan capturedAssessmentLimits, 1)
			instance := assessmentLimitsClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v2/sync/maindata":
					w.Header().Set("Content-Type", "application/json")
					io.WriteString(w, `{"server_state":{},"torrents":{"assessment-hash":{"name":"assessment","state":"uploading","size":10,"completed":10}}}`)
				case "/api/v2/torrents/setShareLimits":
					err := r.ParseForm()
					captured <- capturedAssessmentLimits{
						method: r.Method, contentType: r.Header.Get("Content-Type"), form: r.PostForm, err: err,
					}
					io.WriteString(w, "Ok.")
				default:
					http.NotFound(w, r)
				}
			})
			err := instance.ModifyTorrent("assessment-hash", &client.TorrentOption{
				DisableSeedingLimits: test.disable, RatioLimit: test.ratio, SeedingTimeLimit: test.time,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			var request capturedAssessmentLimits
			select {
			case request = <-captured:
			default:
				t.Fatal("ModifyTorrent returned without setting share limits")
			}
			if request.err != nil {
				t.Fatal(request.err)
			}
			if request.method != http.MethodPost || request.contentType != "application/x-www-form-urlencoded" {
				t.Fatalf("expected form POST, got %s %q", request.method, request.contentType)
			}
			requireAssessmentLimits(t, request.form, test.want)
			if hashes := request.form["hashes"]; !reflect.DeepEqual(hashes, []string{"assessment-hash"}) {
				t.Fatalf("request targeted %v; want only assessment-hash", hashes)
			}
		})
	}
}
