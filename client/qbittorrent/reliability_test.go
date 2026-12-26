package qbittorrent

import (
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

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
)

func reliabilityClient(t *testing.T, handler http.HandlerFunc, login bool) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	instance, err := NewClient("reliability-test", &config.ClientConfigStruct{
		Url: server.URL + "/", QbittorrentNoLogin: !login,
		Username: "test-user", Password: "test-password",
	}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	return instance.(*Client)
}

func TestControlRoutesFollowApplicationVersion(t *testing.T) {
	for _, version := range []struct{ version, pause, resume string }{
		{"v4.6.7", "pause", "resume"}, {"v5.0.4", "stop", "start"}, {"5.1.0beta1", "stop", "start"},
	} {
		t.Run(version.version, func(t *testing.T) {
			requests := make(chan string, 5)
			var versionReads atomic.Int32
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v2/app/version" {
					versionReads.Add(1)
					io.WriteString(w, version.version)
					return
				}
				if r.Method != http.MethodPost {
					t.Errorf("control used %s", r.Method)
				}
				r.ParseForm()
				if r.PostForm.Get("hashes") != "a|b" {
					t.Errorf("unexpected targets: %v", r.PostForm)
				}
				requests <- r.URL.Path
			}, false)
			if err := ci.PauseTorrents([]string{"a", "b"}); err != nil {
				t.Fatal(err)
			}
			if err := ci.ResumeTorrents([]string{"a", "b"}); err != nil {
				t.Fatal(err)
			}
			if got, want := []string{<-requests, <-requests}, []string{"/api/v2/torrents/" + version.pause, "/api/v2/torrents/" + version.resume}; !reflect.DeepEqual(got, want) {
				t.Fatalf("routes=%v, want %v", got, want)
			}
			if versionReads.Load() != 1 {
				t.Fatalf("version reads=%d", versionReads.Load())
			}
			ci.PurgeCache()
			if err := ci.PauseTorrents([]string{"a", "b"}); err != nil {
				t.Fatal(err)
			}
			if versionReads.Load() != 2 {
				t.Fatal("purge must refresh version after a server upgrade")
			}
		})
	}
}

func TestUnknownControlVersionDoesNotAttemptMutation(t *testing.T) {
	var writes atomic.Int32
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			writes.Add(1)
		}
		io.WriteString(w, "<html>login required</html>")
	}, false)
	if err := ci.PauseTorrents([]string{"a"}); err == nil || writes.Load() != 0 {
		t.Fatalf("unknown version allowed control: err=%v writes=%d", err, writes.Load())
	}
}

func TestModifyControlPropagatesFailureWithoutAlternateWrite(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(fmt.Sprint("resume=", resume), func(t *testing.T) {
			var writes atomic.Int32
			state, route := "uploading", "/api/v2/torrents/stop"
			if resume {
				state, route = "stoppedUP", "/api/v2/torrents/start"
			}
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v2/app/version":
					io.WriteString(w, "v5.0.4")
				case "/api/v2/sync/maindata":
					fmt.Fprintf(w, `{"server_state":{},"torrents":{"probe":{"state":%q,"size":10,"completed":10}}}`, state)
				default:
					writes.Add(1)
					if r.URL.Path != route {
						t.Errorf("unexpected write route %s", r.URL.Path)
					}
					http.Error(w, "failed", http.StatusInternalServerError)
				}
			}, false)
			err := ci.ModifyTorrent("probe", &client.TorrentOption{Pause: !resume, Resume: resume}, nil)
			var status *apiStatusError
			if !errors.As(err, &status) || status.status != 500 || writes.Load() != 1 {
				t.Fatalf("err=%v writes=%d; want propagated 500 and one write", err, writes.Load())
			}
		})
	}
}

func TestModifyRemoveTagsUsesRemovalList(t *testing.T) {
	for _, add := range [][]string{nil, {"new"}, {"old"}} {
		t.Run(fmt.Sprint(add), func(t *testing.T) {
			removed := make(chan string, 1)
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v2/sync/maindata":
					io.WriteString(w, `{"server_state":{},"torrents":{"probe":{"state":"uploading","tags":"old","size":10,"completed":10}}}`)
				case "/api/v2/torrents/removeTags":
					r.ParseForm()
					removed <- r.PostForm.Get("tags")
				case "/api/v2/torrents/addTags":
				default:
					http.NotFound(w, r)
				}
			}, false)
			if err := ci.ModifyTorrent("probe", &client.TorrentOption{Tags: add, RemoveTags: []string{"old"}}, nil); err != nil {
				t.Fatal(err)
			}
			if got := <-removed; got != "old" {
				t.Fatalf("removed %q, want old", got)
			}
		})
	}
}

func TestStoppedDownloadReservationMatchesPausedDownload(t *testing.T) {
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"server_state":{"free_space_on_disk":1000},"torrents":{"paused":{"state":"pausedDL","size":10,"completed":4},"stopped":{"state":"stoppedDL","size":10,"completed":4},"active":{"state":"downloading","size":10,"completed":4}}}`)
	}, false)
	status, err := ci.GetStatus()
	if err != nil {
		t.Fatal(err)
	}
	if status.UnfinishedSize != 18 || status.UnfinishedDownloadingSize != 6 {
		t.Fatalf("all=%d active=%d, want 18/6", status.UnfinishedSize, status.UnfinishedDownloadingSize)
	}
}

func TestReadAuthenticationRecoveryIsBounded(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		t.Run(fmt.Sprint("permanent=", permanent), func(t *testing.T) {
			var reads, logins atomic.Int32
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v2/auth/login" {
					logins.Add(1)
					http.SetCookie(w, &http.Cookie{Name: "SID", Value: "fresh", Path: "/"})
					io.WriteString(w, "Ok.")
					return
				}
				reads.Add(1)
				cookie, _ := r.Cookie("SID")
				if permanent || cookie == nil || cookie.Value != "fresh" {
					w.WriteHeader(403)
					return
				}
				io.WriteString(w, `["tag"]`)
			}, true)
			ci.Logined = true // previously authenticated SID has expired
			tags, err := ci.GetTags()
			if permanent && err == nil || !permanent && (err != nil || !reflect.DeepEqual(tags, []string{"tag"})) {
				t.Fatalf("tags=%v err=%v", tags, err)
			}
			if reads.Load() != 2 || logins.Load() != 1 {
				t.Fatalf("reads=%d logins=%d", reads.Load(), logins.Load())
			}
			if permanent && ci.Logined {
				t.Fatal("second 403 must leave authentication invalid")
			}
		})
	}
}

func TestAuthenticationFailureDoesNotReplayMutation(t *testing.T) {
	for _, add := range []bool{false, true} {
		t.Run(fmt.Sprint("add=", add), func(t *testing.T) {
			var writes, logins atomic.Int32
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v2/auth/login" {
					logins.Add(1)
					io.WriteString(w, "Ok.")
					return
				}
				writes.Add(1)
				w.WriteHeader(403)
			}, true)
			ci.Logined = true
			var err error
			if add {
				err = ci.AddTorrent([]byte("fixture"), &client.TorrentOption{}, nil)
			} else {
				err = ci.AddTagsToTorrents([]string{"a"}, []string{"tag"})
			}
			if err == nil || writes.Load() != 1 || logins.Load() != 0 || ci.Logined {
				t.Fatalf("err=%v writes=%d logins=%d authenticated=%v", err, writes.Load(), logins.Load(), ci.Logined)
			}
		})
	}
}

func TestNoLoginDoesNotRetryForbiddenRead(t *testing.T) {
	var calls atomic.Int32
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(403) }, false)
	if _, err := ci.GetTags(); err == nil || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestRequestTimeoutBoundsHeadersAndBodyWithoutRetry(t *testing.T) {
	for _, body := range []bool{false, true} {
		t.Run(fmt.Sprint("body=", body), func(t *testing.T) {
			var calls atomic.Int32
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if body {
					io.WriteString(w, "[")
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}, false)
			ci.HttpClient.Timeout = 50 * time.Millisecond
			start := time.Now()
			_, err := ci.GetTags()
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second || calls.Load() != 1 {
				t.Fatalf("err=%v elapsed=%s calls=%d", err, time.Since(start), calls.Load())
			}
		})
	}
}

func TestCommandContextCancelsWriteWithInfiniteRequestTimeout(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	var writes atomic.Int32
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
		writes.Add(1)
		io.Copy(io.Discard, r.Body)
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}, false)
	ci.HttpClient.Timeout = 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ci.SetContext(ctx)
	done := make(chan error, 1)
	go func() { done <- ci.AddTagsToTorrents([]string{"a"}, []string{"tag"}) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("request did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || writes.Load() != 1 {
			t.Fatalf("err=%v writes=%d", err, writes.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("canceled request did not return")
	}
}

func TestMutationRedirectAndFailureBodyAreNotAcceptedOrReplayed(t *testing.T) {
	for _, redirect := range []bool{false, true} {
		t.Run(fmt.Sprint("redirect=", redirect), func(t *testing.T) {
			var calls atomic.Int32
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if redirect {
					w.Header().Set("Location", "/other")
					w.WriteHeader(307)
					return
				}
				io.WriteString(w, "Fails.")
			}, false)
			if err := ci.AddTorrent([]byte("fixture"), nil, nil); err == nil || calls.Load() != 1 {
				t.Fatalf("err=%v calls=%d", err, calls.Load())
			}
		})
	}
}

func TestClientTimeoutConfiguration(t *testing.T) {
	previous := config.Timeout
	t.Cleanup(func() { config.Timeout = previous })
	for _, test := range []struct {
		seconds int64
		want    time.Duration
	}{{0, 30 * time.Second}, {7, 7 * time.Second}, {-1, 0}} {
		config.Timeout = test.seconds
		instance, err := NewClient("timeout", &config.ClientConfigStruct{Url: "http://example.invalid/"}, &config.ConfigStruct{SiteTimeout: 1})
		if err != nil {
			t.Fatal(err)
		}
		if got := instance.(*Client).HttpClient.Timeout; got != test.want {
			t.Fatalf("timeout=%s want %s", got, test.want)
		}
	}
}

func TestSetPreferencesChecksHTTPFailure(t *testing.T) {
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/api/v2/app/setPreferences" || !strings.HasPrefix(string(data), "json=") {
			t.Errorf("unexpected preferences request %s %s", r.URL.Path, data)
		}
		w.WriteHeader(500)
	}, false)
	if err := ci.setPreferences(map[string]any{"dl_limit": 100}); err == nil {
		t.Fatal("preferences 500 reported as success")
	}
}

func TestLoginRequiresPositiveResponse(t *testing.T) {
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "<html>Login</html>") }, true)
	if _, err := ci.GetTags(); err == nil || ci.Logined {
		t.Fatalf("login accepted HTML: err=%v authenticated=%v", err, ci.Logined)
	}
}

func TestGetTorrentFreshTargetsOneHashWithoutRefreshingCache(t *testing.T) {
	var calls atomic.Int32
	ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/api/v2/torrents/info" || r.URL.Query().Get("hashes") != "abc" {
			t.Errorf("unexpected request: %s", r.URL)
		}
		fmt.Fprintf(w, `[{"hash":"abc","size":10,"total_size":10,"completed":%d,"tags":"_retention,nodel","category":"_brush"}]`, calls.Load())
	}, false)
	old := &apiSyncMaindata{Torrents: map[string]*apiTorrentInfo{"old": {Hash: "old"}}}
	ci.data, ci.datatime = old, 1
	for n := 1; n <= 2; n++ {
		torrent, err := ci.GetTorrentFresh("abc")
		if err != nil || torrent == nil || torrent.InfoHash != "abc" || torrent.SizeCompleted != int64(n) {
			t.Fatalf("fresh read %d: torrent=%+v err=%v", n, torrent, err)
		}
	}
	if calls.Load() != 2 || ci.data != old || ci.datatime != 1 {
		t.Fatal("single-task reads must bypass and preserve the full snapshot")
	}
}

func TestGetTorrentFreshRejectsUnexpectedIdentity(t *testing.T) {
	for _, response := range []string{`[]`, `[{"hash":"other"}]`, `[null]`, `[{"hash":"abc"},{"hash":"abc"}]`} {
		t.Run(response, func(t *testing.T) {
			ci := reliabilityClient(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, response) }, false)
			torrent, err := ci.GetTorrentFresh("abc")
			if torrent != nil || response != `[]` && err == nil || response == `[]` && err != nil {
				t.Fatalf("response=%s torrent=%+v err=%v", response, torrent, err)
			}
		})
	}
}
