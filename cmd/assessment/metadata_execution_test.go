package assessment

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
	"github.com/sagan/ptool/util/torrentutil"
)

func TestAssessmentTorrentFetchErrorOnlyPreservesDirectSafeCauses(t *testing.T) {
	safe := &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: http.StatusServiceUnavailable}
	for _, test := range []struct {
		name string
		cfg  *config.SiteConfigStruct
		err  error
		want string
	}{
		{"assessment HTTP", &config.SiteConfigStruct{AssessmentOnly: true}, safe, safe.Error()},
		{"assessment timeout", &config.SiteConfigStruct{AssessmentOnly: true}, &site.AssessmentFetchError{Kind: site.AssessmentFetchTimeout}, "timeout"},
		{"assessment content type", &config.SiteConfigStruct{AssessmentOnly: true}, &site.AssessmentFetchError{Kind: site.AssessmentFetchContentType}, "invalid content-type"},
		{"assessment login", &config.SiteConfigStruct{AssessmentOnly: true}, &site.AssessmentFetchError{Kind: site.AssessmentFetchLogin}, "login required"},
		{"assessment transport", &config.SiteConfigStruct{AssessmentOnly: true}, &site.AssessmentFetchError{Kind: site.AssessmentFetchTransport}, "transport error"},
		{"ordinary safe cause", &config.SiteConfigStruct{}, safe, ""},
		{"missing config", nil, safe, ""},
		{"raw assessment cause", &config.SiteConfigStruct{AssessmentOnly: true}, errors.New("timeout URL=https://example.invalid/?passkey=raw-secret Cookie: session=raw-secret filename=raw-secret body=raw-secret"), ""},
		{"wrapped assessment cause", &config.SiteConfigStruct{AssessmentOnly: true}, fmt.Errorf("Cookie: session=raw-secret: %w", safe), ""},
		{"nil safe cause", &config.SiteConfigStruct{AssessmentOnly: true}, (*site.AssessmentFetchError)(nil), ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := assessmentTorrentFetchError(&executionProtectionSite{config: test.cfg}, "123", test.err)
			const prefix = "failed to fetch assessment torrent 123"
			if !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("missing safe command context: %v", err)
			}
			if test.want == "" && err.Error() != prefix || test.want != "" && !strings.Contains(err.Error(), test.want) {
				t.Fatalf("unexpected metadata classification: %v", err)
			}
			var preserved *site.AssessmentFetchError
			if errors.Unwrap(err) != nil || errors.Is(err, test.err) || errors.As(err, &preserved) {
				t.Fatal("command metadata error must not retain an underlying error chain")
			}
			for _, secret := range []string{"raw-secret", "https://", "passkey=", "Cookie:", "filename=", "body="} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("command metadata error leaked an unsafe field: %q", secret)
				}
			}
		})
	}
}

type metadataCycleSite struct {
	site.Site
	candidate     *site.Torrent
	downloadCalls int
}

func (s *metadataCycleSite) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	now := time.Now().Unix()
	return &site.Assessment{
		StartsAt: now - 3600, EndsAt: now + 30*24*3600,
		UploadedRequired: 200 * GiB, DownloadedRequired: 200 * GiB,
		SeedHoursRequired: 200, BonusRequired: 30000,
	}, &site.AssessmentHnR{Limit: 20}, nil
}

func (s *metadataCycleSite) PurgeCache() {}

func (s *metadataCycleSite) GetStatus() (*site.Status, error) { return &site.Status{}, nil }

func (s *metadataCycleSite) GetAssessmentPolicy() (site.AssessmentPolicy, error) {
	return niceptTestOptions().Policy, nil
}
func (s *metadataCycleSite) GetAssessmentCandidates(int) ([]*site.Torrent, error) {
	return []*site.Torrent{s.candidate}, nil
}

func (s *metadataCycleSite) GetLatestTorrents(bool) ([]*site.Torrent, error) {
	return []*site.Torrent{s.candidate}, nil
}

func (s *metadataCycleSite) GetAllTorrents(string, bool, string, string) ([]*site.Torrent, string, error) {
	return nil, "", nil
}

func (s *metadataCycleSite) DownloadTorrent(id string) ([]byte, string, string, error) {
	s.downloadCalls++
	return s.Site.DownloadTorrent(id)
}

type metadataCycleClient struct {
	client.Client
	addCalls int
	addErr   error
	created  *client.Torrent
}

func (c *metadataCycleClient) PurgeCache() {}

func (c *metadataCycleClient) GetStatus() (*client.Status, error) {
	return &client.Status{FreeSpaceOnDisk: 1024 * GiB}, nil
}

func (c *metadataCycleClient) GetTorrents(string, string, bool) ([]*client.Torrent, error) {
	return nil, nil
}

func (c *metadataCycleClient) GetClientConfig() *config.ClientConfigStruct {
	return &config.ClientConfigStruct{Type: "qbittorrent"}
}

func (c *metadataCycleClient) MakeCategory(string, string) error { return nil }

func (c *metadataCycleClient) TorrentRootPathExists(string) bool { return false }

func (c *metadataCycleClient) AddTorrent(contents []byte, option *client.TorrentOption, meta map[string]int64) error {
	c.addCalls++
	if c.addErr != nil {
		return c.addErr
	}
	info, err := torrentutil.ParseTorrent(contents)
	if err != nil {
		return err
	}
	c.created = &client.Torrent{
		InfoHash: info.InfoHash, Size: info.Size, SizeTotal: info.Size,
		Category: option.Category, Tags: append([]string(nil), option.Tags...),
		UploadedSpeedLimit: option.UploadSpeedLimit, Meta: meta,
		SeedingLimits: &client.SeedingLimits{Ratio: -1, SeedingMinutes: -1, InactiveMinutes: -1,
			EffectiveRatio: -1, EffectiveSeedingMinutes: -1, EffectiveInactiveMinutes: -1},
	}
	return nil
}

func (c *metadataCycleClient) GetTorrent(string) (*client.Torrent, error) { return c.created, nil }

func metadataCycleTorrent(t *testing.T) []byte {
	t.Helper()
	private := true
	infoBytes, err := bencode.Marshal(metainfo.Info{
		Name: "metadata-test.bin", Length: GiB, PieceLength: 1 << 20,
		Pieces: make([]byte, 20*1024), Private: &private,
	})
	if err != nil {
		t.Fatal(err)
	}
	var contents bytes.Buffer
	metadata := metainfo.MetaInfo{InfoBytes: infoBytes}
	if err := metadata.Write(&contents); err != nil {
		t.Fatal(err)
	}
	return contents.Bytes()
}

func TestAssessmentMetadataRetriesNeverRepeatClientAdd(t *testing.T) {
	previousDryRun, previousStatusOnly, previousMaxPages := dryRun, statusOnly, maxPages
	dryRun, statusOnly, maxPages = false, false, 1
	t.Cleanup(func() { dryRun, statusOnly, maxPages = previousDryRun, previousStatusOnly, previousMaxPages })
	contents := metadataCycleTorrent(t)
	for _, test := range []struct {
		name         string
		metadataFail bool
		addFail      bool
		wantAdds     int
		wantGETs     int32
	}{
		{"metadata retry then accepted", false, false, 1, 2},
		{"metadata retry then add failure", false, true, 1, 2},
		{"metadata rejected before add", true, false, 0, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/download.php" {
					t.Errorf("unexpected local metadata request: %s %s", r.Method, r.URL.Path)
				}
				attempt := requests.Add(1)
				if test.metadataFail {
					w.WriteHeader(http.StatusForbidden)
					io.WriteString(w, "synthetic private response body")
					return
				}
				if attempt == 1 {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				w.Header().Set("Content-Type", "application/x-bittorrent")
				w.Write(contents)
			}))
			t.Cleanup(server.Close)
			np, err := nexusphp.NewSite("nicept", &config.SiteConfigStruct{
				Name: "nicept", Url: server.URL + "/", AssessmentOnly: true,
				Cookie: "session=synthetic-test-cookie", UserAgent: "assessment-metadata-test",
				Impersonate: constants.NONE, Ja3: constants.NONE, H2Fingerprint: constants.NONE,
				Proxy: constants.NONE, Timeout: 2,
			}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if session := np.(*nexusphp.Site).HttpClient; session.Transport != nil {
					session.Transport.CloseIdleConnections()
				}
			})
			si := &metadataCycleSite{Site: np, candidate: planTestCandidate("123", GiB, false)}
			ci := &metadataCycleClient{}
			if test.addFail {
				ci.addErr = errors.New("synthetic private add error")
			}
			o := niceptTestOptions()
			o.MaxDownloading = 1
			err = executeAssessmentCycle(context.Background(), io.Discard, ci, si, o)
			if (err != nil) != (test.metadataFail || test.addFail) {
				t.Fatalf("unexpected cycle result: %v", err)
			}
			if requests.Load() != test.wantGETs || si.downloadCalls != 1 || ci.addCalls != test.wantAdds {
				t.Fatalf("read-only metadata retries must precede one client submission: metadata GETs=%d, downloads=%d, adds=%d", requests.Load(), si.downloadCalls, ci.addCalls)
			}
			if test.metadataFail && !strings.Contains(err.Error(), "HTTP status 403") {
				t.Fatalf("safe HTTP classification was not preserved by the command: %v", err)
			}
			if err != nil && (strings.Contains(err.Error(), "synthetic") || strings.Contains(err.Error(), server.URL)) {
				t.Fatal("cycle error exposed private metadata or client failure details")
			}
		})
	}
}
