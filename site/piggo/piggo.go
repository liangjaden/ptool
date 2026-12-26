// Package piggo implements only the documented laboratory token API. The SPA
// and its private web endpoints must never be used as scraping fallbacks.
package piggo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

const apiOrigin = "https://api.piggo.me"

var (
	tokenPattern = regexp.MustCompile(`^Bearer [0-9a-f]{32}$`)
	idPattern    = regexp.MustCompile(`^[1-9][0-9]*$`)
)

type Site struct {
	name          string
	cfg           *config.SiteConfigStruct
	http          *azuretls.Session
	authorization string
	apiBase       string
	ctx           context.Context
	mu            sync.Mutex
	lastRequest   time.Time
	interval      time.Duration
}

var _ site.Site = (*Site)(nil)

func NewSite(name string, sc *config.SiteConfigStruct, gc *config.ConfigStruct) (site.Site, error) {
	var authorization string
	for _, header := range sc.HttpHeaders {
		if len(header) == 2 && strings.EqualFold(header[0], "Authorization") {
			if authorization != "" {
				return nil, fmt.Errorf("Piggo requires exactly one Authorization header")
			}
			authorization = header[1]
		}
	}
	if !tokenPattern.MatchString(authorization) {
		return nil, fmt.Errorf("Piggo requires httpHeaders = [['Authorization', 'Bearer <32 lowercase hex token>']]; cookies and passkeys are no longer supported")
	}
	transport := *sc
	transport.Url, transport.Cookie, transport.Passkey = apiOrigin+"/", "", ""
	transport.HttpHeaders = [][]string{{"Authorization", authorization}}
	transport.Secure, transport.Insecure, transport.NoCookie = true, false, true
	hc, _, err := site.CreateSiteHttpClient(&transport, gc)
	if err != nil {
		return nil, err
	}
	// Credentials go only in explicit API requests. Generic download helpers
	// receive neither the old cookie nor the laboratory bearer token.
	cfg := *sc
	cfg.Cookie, cfg.Passkey, cfg.HttpHeaders = "", "", nil
	return &Site{name: name, cfg: &cfg, http: hc, authorization: authorization, apiBase: apiOrigin,
		ctx: context.Background(), interval: 4 * time.Second}, nil
}

func (s *Site) GetName() string                         { return s.name }
func (s *Site) GetSiteConfig() *config.SiteConfigStruct { return s.cfg }
func (s *Site) GetDefaultHttpHeaders() [][]string       { return nil }
func (s *Site) PurgeCache()                             {}
func (s *Site) SetContext(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.ctx = ctx
	s.http.SetContext(ctx)
}
func (s *Site) GetLatestTorrents(bool) ([]*site.Torrent, error) {
	if _, err := s.GetRatioBrushPolicy(); err != nil {
		return nil, err
	}
	rows, _, err := s.list(map[string]any{"page": 1, "per_page": 50})
	return rows, err
}
func (s *Site) PublishTorrent([]byte, url.Values) (string, error) { return "", site.ErrUnimplemented }

// Pace every operation (including metadata downloads) below the strictest API
// limit of 20/min. Failed requests count; no automatic retries or SPA fallback.
func (s *Site) request(method, address string, body any, authenticated bool) (*azuretls.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if wait := time.Until(s.lastRequest.Add(s.interval)); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		case <-timer.C:
		}
	}
	s.lastRequest = time.Now()
	headers := [][]string{{"Accept", "application/json"}, {"Content-Type", "application/json"}}
	if authenticated {
		headers = append(headers, []string{"Authorization", s.authorization})
	}
	res, err := s.http.Do(&azuretls.Request{Method: method, Url: address, Body: body, NoCookie: true, DisableRedirects: true}, azuretls.OrderedHeaders(headers))
	if err != nil {
		if ctxErr := s.ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("Piggo request failed (transport or timeout)")
	}
	return res, nil
}

func (s *Site) api(path string, body any, result any) error {
	res, err := s.request(http.MethodPost, s.apiBase+"/v1/api"+path, body, true)
	if err != nil {
		return err
	}
	var envelope struct {
		Code *int            `json:"code"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(res.Body, &envelope) != nil {
		return fmt.Errorf("Piggo API returned invalid JSON (HTTP %d)", res.StatusCode)
	}
	var gate struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(envelope.Data, &gate)
	if gate.Code == "notice_unread" {
		return fmt.Errorf("Piggo has a required unread notice; read it in Chrome before retrying")
	}
	if res.StatusCode != http.StatusOK {
		if res.StatusCode == 429 {
			return fmt.Errorf("Piggo API rate limited (HTTP 429); wait for the next scheduled cycle")
		}
		return fmt.Errorf("Piggo API rejected request (HTTP %d)", res.StatusCode)
	}
	if envelope.Code == nil || *envelope.Code != 0 || len(envelope.Data) == 0 || string(envelope.Data) == "null" || gate.Code != "" {
		return fmt.Errorf("Piggo API returned an unsuccessful or missing data envelope")
	}
	if json.Unmarshal(envelope.Data, result) != nil {
		return fmt.Errorf("Piggo API returned invalid data")
	}
	return nil
}

type profileResponse struct {
	User struct {
		ID              int64  `json:"id"`
		Username        string `json:"username"`
		Enabled         *bool  `json:"enabled"`
		DownloadAllowed *bool  `json:"download_allowed"`
		MailUnread      struct {
			HR *int64 `json:"hr"`
		} `json:"mail_unread"`
		Stats struct {
			Uploaded   string `json:"uploaded"`
			Downloaded string `json:"downloaded"`
		} `json:"stats"`
	} `json:"user"`
	NoticeGate    json.RawMessage `json:"notice_gate"`
	WikiGate      json.RawMessage `json:"wiki_gate"`
	UnreadNotices int             `json:"unread_notices"`
}

func (s *Site) fetchProfile() (*profileResponse, error) {
	var data profileResponse
	if err := s.api("/me", map[string]any{}, &data); err != nil {
		return nil, err
	}
	if data.User.Username == "" || data.User.Enabled == nil || !*data.User.Enabled || data.User.DownloadAllowed == nil || !*data.User.DownloadAllowed {
		return nil, fmt.Errorf("Piggo account or download permission is unavailable")
	}
	for _, gate := range []json.RawMessage{data.NoticeGate, data.WikiGate} {
		if len(gate) > 0 && string(gate) != "null" {
			return nil, fmt.Errorf("Piggo requires reading a notice or wiki page in Chrome")
		}
	}
	if data.UnreadNotices > 0 {
		return nil, fmt.Errorf("Piggo has unread required notices")
	}
	return &data, nil
}

func (s *Site) GetStatus() (*site.Status, error) {
	data, err := s.fetchProfile()
	if err != nil {
		return nil, err
	}
	up, err := util.RAMInBytes(strings.ReplaceAll(data.User.Stats.Uploaded, " ", ""))
	if err != nil || up < 0 {
		return nil, fmt.Errorf("Piggo uploaded total is invalid")
	}
	down, err := util.RAMInBytes(strings.ReplaceAll(data.User.Stats.Downloaded, " ", ""))
	if err != nil || down < 0 {
		return nil, fmt.Errorf("Piggo downloaded total is invalid")
	}
	return &site.Status{UserName: data.User.Username, UserUploaded: up, UserDownloaded: down}, nil
}

type torrentRow struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Description string `json:"small_descr"`
	Size        int64  `json:"size"`
	Seeders     int64  `json:"seeders"`
	Leechers    int64  `json:"leechers"`
	Completed   int64  `json:"times_completed"`
	AddedAt     string `json:"added_at"`
}

func (s *Site) list(query map[string]any) ([]*site.Torrent, string, error) {
	var data struct {
		Items []torrentRow `json:"items"`
		Page  int          `json:"page"`
		Pages int          `json:"pages"`
	}
	if err := s.api("/torrents", query, &data); err != nil {
		return nil, "", err
	}
	if data.Items == nil || data.Page < 1 || data.Pages < 0 {
		return nil, "", fmt.Errorf("Piggo returned incomplete pagination")
	}
	loc, _ := time.LoadLocation("Asia/Shanghai")
	torrents := make([]*site.Torrent, 0, len(data.Items))
	for _, row := range data.Items {
		if row.ID <= 0 || row.Name == "" || row.Size <= 0 || row.Seeders < 0 || row.Leechers < 0 || row.Completed < 0 {
			return nil, "", fmt.Errorf("Piggo returned invalid torrent metadata")
		}
		added, err := time.ParseInLocation("2006-01-02 15:04:05", row.AddedAt, loc)
		if err != nil {
			return nil, "", fmt.Errorf("Piggo returned invalid torrent time")
		}
		id := strconv.FormatInt(row.ID, 10)
		torrents = append(torrents, &site.Torrent{Id: s.name + "." + id, DownloadUrl: id, Name: row.Name, Description: row.Description,
			Size: row.Size, IsSizeAccurate: true, Seeders: row.Seeders, Leechers: row.Leechers, Snatched: row.Completed, Time: added.Unix(),
			DownloadMultiplier: 1, UploadMultiplier: 1, DiscountEndTime: -1, HasHnR: true, Paid: true, PolicyUnknown: true, Tags: []string{"piggo:policy-unknown"}})
	}
	next := ""
	if data.Page < data.Pages {
		next = strconv.Itoa(data.Page + 1)
	}
	return torrents, next, nil
}

func (s *Site) SearchTorrents(keyword, baseURL string) ([]*site.Torrent, error) {
	if baseURL != "" {
		return nil, fmt.Errorf("Piggo custom page URLs are unsupported; use the laboratory API")
	}
	rows, _, err := s.list(map[string]any{"q": keyword, "page": 1, "per_page": 50})
	return rows, err
}
func (s *Site) GetAllTorrents(sort string, desc bool, marker, baseURL string) ([]*site.Torrent, string, error) {
	if baseURL != "" || (sort != "" && sort != "none" && sort != "time") || !desc && sort != "" && sort != "none" {
		return nil, "", site.ErrUnimplemented
	}
	page := 1
	if marker != "" {
		var err error
		page, err = strconv.Atoi(marker)
		if err != nil || page < 1 {
			return nil, "", fmt.Errorf("invalid Piggo page number")
		}
	}
	return s.list(map[string]any{"page": page, "per_page": 50})
}

func (s *Site) DownloadTorrent(raw string) ([]byte, string, string, error) {
	id := strings.TrimPrefix(raw, s.name+".")
	if !idPattern.MatchString(id) {
		return nil, "", "", fmt.Errorf("Piggo downloads require a numeric ID; old URLs and passkeys are unsupported")
	}
	body, name, err := s.DownloadTorrentById(id)
	return body, name, id, err
}
func (s *Site) DownloadTorrentById(id string) ([]byte, string, error) {
	if !idPattern.MatchString(id) {
		return nil, "", fmt.Errorf("invalid Piggo torrent ID")
	}
	var data struct {
		URL string `json:"url"`
	}
	if err := s.api("/torrents/"+id+"/download-link", map[string]any{}, &data); err != nil {
		return nil, "", err
	}
	u, err := url.Parse(data.URL)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" || (u.Host != "piggo.me" && u.Host != "api.piggo.me") ||
		!strings.HasPrefix(u.Path, "/v1/web/torrents/"+id+"/dl/") || strings.Contains(strings.ToLower(u.RawQuery), "passkey") {
		return nil, "", fmt.Errorf("Piggo returned an untrusted download link")
	}
	res, err := s.request(http.MethodGet, data.URL, nil, false)
	if err != nil {
		return nil, "", err
	}
	if res.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("Piggo torrent download failed (HTTP %d)", res.StatusCode)
	}
	typ, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || (typ != "application/x-bittorrent" && typ != "application/octet-stream") {
		return nil, "", fmt.Errorf("Piggo returned an invalid torrent content type")
	}
	meta, err := metainfo.Load(bytes.NewReader(res.Body))
	if err != nil {
		return nil, "", fmt.Errorf("Piggo returned invalid torrent data")
	}
	if _, err := meta.UnmarshalInfo(); err != nil {
		return nil, "", fmt.Errorf("Piggo returned invalid torrent info")
	}
	return res.Body, s.name + "." + id + ".torrent", nil
}

func init() { site.Register(&site.RegInfo{Name: "piggo-api", Creator: NewSite}) }
