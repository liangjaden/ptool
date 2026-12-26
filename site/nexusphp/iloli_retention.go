package nexusphp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	tls "github.com/Noooste/utls"
	"github.com/PuerkitoBio/goquery"

	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

// IloliRetentionSnapshot contains only the account and reward counters needed
// by the opt-in Iloli pilot. Spendable magic and cumulative seeding points are
// deliberately separate; neither is substituted for the other.
type IloliRetentionSnapshot struct {
	// Stable identity of the verified site origin and authenticated own profile.
	// Only the digest is exposed; the account UUID and profile URL stay private.
	AccountFingerprint string
	ObservedAt         int64
	JoinedAt           int64
	Rank               string
	UploadedBytes      int64
	DownloadedBytes    int64
	Wallet             float64
	SeedingPoints      float64
	PointsPerHour      float64
	MagicPerHour       float64
	FeaturedCount      int
	FeaturedSizeBytes  int64
	FeaturedA          float64
	FormulaE           float64
	FormulaD           float64
}

// The evidence error deliberately has no underlying cause and no exported
// fields. Raw transport errors can contain authenticated URLs or request data.
type iloliRetentionEvidenceError struct {
	phase, category, detail string
	status                  int
	retryable               bool
	page                    int
	hasPage                 bool
}

func (e *iloliRetentionEvidenceError) Error() string {
	if e == nil {
		return "Iloli evidence unavailable"
	}
	if e.hasPage {
		return fmt.Sprintf("Iloli evidence phase=%s page=%d HTTP=%d category=%s: %s", e.phase, e.page, e.status, e.category, e.detail)
	}
	return fmt.Sprintf("Iloli evidence phase=%s HTTP=%d category=%s: %s", e.phase, e.status, e.category, e.detail)
}

// IloliRetentionSafeError returns a description only for errors directly
// issued by this adapter. Arbitrary provider errors and ordinary wrappers are
// not trusted and return an empty string. No raw cause is retained or exposed.
func IloliRetentionSafeError(err error) string {
	if safe, ok := err.(*iloliRetentionEvidenceError); ok && safe != nil {
		return safe.Error()
	}
	return ""
}

func iloliEvidenceFailure(phase string, err error) error {
	if safe, ok := err.(*iloliRetentionEvidenceError); ok && safe != nil {
		return &iloliRetentionEvidenceError{phase: phase, category: safe.category, detail: safe.detail, status: safe.status}
	}
	return &iloliRetentionEvidenceError{phase: phase, category: "evidence_invalid", detail: iloliFixedParseDetail(err)}
}

// Keep the allowlist explicit: even an accidentally propagated raw error in a
// future parser change must not become a user-visible diagnostic.
func iloliFixedParseDetail(err error) string {
	if err == nil {
		return "account evidence unavailable"
	}
	text := err.Error()
	for _, fixed := range []string{
		"Iloli retention is unsupported for this site", "Iloli site HTTP client is unavailable",
		"Iloli account header is unavailable or ambiguous", "Iloli site origin is invalid",
		"Iloli own profile link is unavailable or ambiguous", "Iloli own profile link is unavailable",
		"Iloli profile account identity is unavailable or changed", "Iloli retention documents are unavailable",
		"Iloli featured reward columns changed", "Iloli featured count is invalid", "Iloli featured size is invalid",
		"Iloli counter is not a complete nonnegative number", "Iloli counter is invalid",
		"Iloli featured reward weight is invalid", "Iloli featured base reward disagrees with points",
		"Iloli total magic rate is invalid", "Iloli displayed points disagree with the verified formula",
		"Iloli magic wallet is unavailable or ambiguous", "Iloli cumulative seeding points are invalid",
		"Iloli account join date is invalid", "Iloli account rank is unavailable or ambiguous", "Iloli account rank is invalid",
		"Iloli account traffic header is unavailable or ambiguous", "Iloli account traffic is unavailable",
	} {
		if text == fixed {
			return fixed
		}
	}
	for _, label := range []string{"精选种子奖励/做种积分", "这是你的做种积分，多多做种，多多积分！", "加入日期", "等级"} {
		if fixed := "Iloli " + label + " row is unavailable or ambiguous"; text == fixed {
			return fixed
		}
	}
	for _, parameter := range []string{"D", "E"} {
		for _, suffix := range []string{" is unavailable or ambiguous", " is invalid", " conflicts across reward sections"} {
			if fixed := "Iloli formula parameter " + parameter + suffix; text == fixed {
				return fixed
			}
		}
	}
	return "account parser rejected evidence"
}

var (
	iloliUUIDRE     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	iloliIDRE       = regexp.MustCompile(`^[0-9]{1,12}$`)
	iloliNumberRE   = regexp.MustCompile(`^(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?$`)
	iloliPointsRE   = regexp.MustCompile(`^((?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?)\s*(?:$|[（(]更新时间\s*[:：])`)
	iloliJoinRE     = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})(?:\s*[（(].*)?$`)
	iloliWalletRE   = regexp.MustCompile(`用你的魔力值\s*[（(]当前\s*([0-9][0-9,.]*)\s*[）)]\s*换东东`)
	iloliWalletHead = regexp.MustCompile(`魔力值\s*(?:\[使用\])?\s*[:：]\s*([0-9][0-9,.]*)`)
)

func (npclient *Site) supportsIloliRetention() bool {
	if npclient == nil || npclient.SiteConfig == nil {
		return false
	}
	if strings.EqualFold(npclient.SiteConfig.Type, "ilolicon") ||
		strings.EqualFold(npclient.SiteConfig.Name, "ilolicon") || strings.EqualFold(npclient.Name, "ilolicon") {
		return true
	}
	u, err := url.Parse(npclient.SiteConfig.Url)
	return err == nil && strings.EqualFold(strings.TrimSuffix(u.Hostname(), "."), "mua.xloli.cc")
}

// GetIloliRetentionSnapshot performs two read-only page GETs. The profile UUID
// comes exclusively from the authenticated header on the bonus page, and the
// request is rebuilt on the configured site's own origin.
func (npclient *Site) GetIloliRetentionSnapshot() (*IloliRetentionSnapshot, error) {
	if !npclient.supportsIloliRetention() {
		return nil, iloliEvidenceFailure("site_identity", fmt.Errorf("Iloli retention is unsupported for this site"))
	}
	bonus, err := npclient.getIloliRetentionPage("mybonus.php")
	if err != nil {
		return nil, iloliEvidenceFailure("bonus_fetch", err)
	}
	profilePath, err := iloliOwnProfilePath(bonus, npclient.SiteConfig.Url)
	if err != nil {
		return nil, iloliEvidenceFailure("account_identity", err)
	}
	profile, err := npclient.getIloliRetentionPage(profilePath)
	if err != nil {
		return nil, iloliEvidenceFailure("profile_fetch", err)
	}
	// A returned profile must retain the same authenticated account header.
	profileOwnPath, err := iloliOwnProfilePath(profile, npclient.SiteConfig.Url)
	if err != nil || profileOwnPath != profilePath {
		return nil, iloliEvidenceFailure("profile_identity", fmt.Errorf("Iloli profile account identity is unavailable or changed"))
	}
	snapshot, err := parseIloliRetentionSnapshot(bonus, profile, npclient.Location, util.Now())
	if err != nil {
		return nil, iloliEvidenceFailure("snapshot_parse", err)
	}
	snapshot.AccountFingerprint, err = iloliAccountFingerprint(npclient.SiteConfig.Url, profilePath)
	if err != nil {
		return nil, iloliEvidenceFailure("account_identity", err)
	}
	return snapshot, nil
}

func iloliAccountFingerprint(baseURL, selfPath string) (string, error) {
	base, err := url.Parse(baseURL)
	if err != nil || base.Hostname() == "" || base.User != nil {
		return "", fmt.Errorf("Iloli site origin is invalid")
	}
	scheme := strings.ToLower(base.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("Iloli site origin is invalid")
	}
	host, port := strings.ToLower(strings.TrimSuffix(base.Hostname(), ".")), base.Port()
	if scheme == "https" && port == "443" || scheme == "http" && port == "80" {
		port = ""
	}
	if port != "" {
		host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	profile, err := url.Parse(selfPath)
	if err != nil || profile.IsAbs() || profile.Host != "" || profile.Fragment != "" ||
		strings.TrimPrefix(profile.Path, "/") != "userdetails.php" || len(profile.Query()) != 1 ||
		len(profile.Query()["uuid"]) != 1 || !iloliUUIDRE.MatchString(profile.Query().Get("uuid")) {
		return "", fmt.Errorf("Iloli own profile link is unavailable or ambiguous")
	}
	canonicalProfile := "/userdetails.php?uuid=" + url.QueryEscape(profile.Query().Get("uuid"))
	digest := sha256.Sum256([]byte("iloli-account-v1\n" + scheme + "://" + host + "\n" + canonicalProfile))
	return fmt.Sprintf("%x", digest), nil
}

func (npclient *Site) getIloliRetentionPage(path string) (*goquery.Document, error) {
	response, err := npclient.fetchIloliRetention(path)
	if err != nil {
		return nil, err
	}
	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(response.Body))
	if err != nil || doc == nil {
		return nil, &iloliRetentionEvidenceError{phase: "page_fetch", status: 200, category: "document_missing", detail: "page could not be read"}
	}
	if doc.Find(`input[type="password"]`).Length() > 0 {
		return nil, &iloliRetentionEvidenceError{phase: "page_fetch", status: 200, category: "login_required", detail: "page contains a login form"}
	}
	return doc, nil
}

// fetchIloliRetention is deliberately separate from ordinary site traffic.
// AzureTLS ForceHTTP1 only changes ALPN when dialing; a shared session could
// reuse an already warm HTTP/2 connection. Each pilot GET therefore owns a
// fresh connection pool, preserves the configured TLS identity, and
// refuses redirects before any authenticated follow-up request is sent.
func (npclient *Site) fetchIloliRetention(path string) (*azuretls.Response, error) {
	ctx := context.Background()
	if npclient != nil && npclient.HttpClient != nil && npclient.HttpClient.Context() != nil {
		ctx = npclient.HttpClient.Context()
	}
	return fetchIloliRetentionWithRetry(ctx, func() (*azuretls.Response, error) {
		return npclient.fetchIloliRetentionAttempt(path)
	}, waitIloliRetry)
}

func waitIloliRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func iloliContextFailure(err error) error {
	category := "transport_canceled"
	if errors.Is(err, context.DeadlineExceeded) {
		category = "transport_timeout"
	}
	return &iloliRetentionEvidenceError{phase: "page_fetch", category: category, detail: "request context ended"}
}

func fetchIloliRetentionWithRetry(ctx context.Context, fetch func() (*azuretls.Response, error),
	sleep func(context.Context, time.Duration) error) (*azuretls.Response, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, iloliContextFailure(err)
		}
		response, err := fetch()
		if err := ctx.Err(); err != nil {
			return nil, iloliContextFailure(err)
		}
		safe, trusted := err.(*iloliRetentionEvidenceError)
		if err == nil || !trusted || safe == nil || !safe.retryable || attempt == 2 {
			return response, err
		}
		if err := sleep(ctx, time.Duration(attempt+1)*500*time.Millisecond); err != nil {
			return nil, iloliContextFailure(err)
		}
	}
}

func (npclient *Site) fetchIloliRetentionAttempt(path string) (*azuretls.Response, error) {
	fail := func(status int, category, detail string) (*azuretls.Response, error) {
		return nil, &iloliRetentionEvidenceError{phase: "page_fetch", status: status, category: category, detail: detail}
	}
	if npclient == nil || npclient.SiteConfig == nil || npclient.HttpClient == nil {
		return fail(0, "client_unavailable", "Iloli site HTTP client is unavailable")
	}
	target := npclient.SiteConfig.ParseSiteUrl(path, false)
	base, baseErr := url.Parse(npclient.SiteConfig.Url)
	want, targetErr := url.Parse(target)
	if baseErr != nil || targetErr != nil || base.Host == "" || base.User != nil ||
		(base.Scheme != "http" && base.Scheme != "https") || want.Host != base.Host ||
		want.Scheme != base.Scheme || want.User != nil || want.Fragment != "" {
		return fail(0, "invalid_origin", "request URL is not on the configured site")
	}
	source := npclient.HttpClient
	if source.Proxy != "" || source.ProxyDialer != nil || source.InsecureSkipVerify {
		return fail(0, "transport_configuration", "pilot requires direct verified TLS")
	}
	session := azuretls.NewSessionWithContext(source.Context())
	session.Browser = source.Browser
	session.TimeOut = source.TimeOut
	// Three read-only attempts have a maximum transport budget of 180s plus
	// 1.5s backoff, even when ordinary site traffic allows an infinite wait.
	if session.TimeOut <= 0 || session.TimeOut > 60*time.Second {
		session.TimeOut = 60 * time.Second
	}
	session.UserAgent = source.UserAgent
	session.ModifyDialer = source.ModifyDialer
	clientHello := source.GetClientHelloSpec
	if clientHello == nil {
		clientHello = azuretls.GetBrowserClientHelloFunc(source.Browser)
	}
	session.GetClientHelloSpec = func() *tls.ClientHelloSpec {
		spec := clientHello()
		if spec == nil {
			return nil
		}
		// AzureTLS mutates the ALPN extension for ForceHTTP1. Do not let a
		// custom ClientHello factory share that mutation with ordinary traffic.
		copySpec := *spec
		copySpec.Extensions = append([]tls.TLSExtension(nil), spec.Extensions...)
		for i, ext := range copySpec.Extensions {
			if alpn, ok := ext.(*tls.ALPNExtension); ok {
				copyALPN := *alpn
				copySpec.Extensions[i] = &copyALPN
			}
		}
		return &copySpec
	}
	defer func() {
		if session.Transport != nil {
			session.Transport.CloseIdleConnections()
		}
		session.Close()
	}()
	if err := session.InitTransport(session.Browser); err != nil {
		return fail(0, "transport_configuration", "isolated HTTP session could not be configured")
	}
	if source.Transport != nil && source.Transport.TLSClientConfig != nil {
		session.Transport.TLSClientConfig = source.Transport.TLSClientConfig.Clone()
	}
	if err := site.InitIloliRetentionTransport(session); err != nil {
		return fail(0, "transport_configuration", "isolated HTTP session could not be configured")
	}
	response, err := session.Do(&azuretls.Request{
		Method: "GET", Url: target, NoCookie: true,
		ForceHTTP1: true, DisableRedirects: true,
		OrderedHeaders: util.GetHttpReqHeaders(npclient.GetDefaultHttpHeaders(),
			npclient.SiteConfig.Cookie, site.GetUa(npclient)),
	})
	if err != nil || response == nil || response.StatusCode != 200 {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		category := assessmentTransportFailureCategory(err)
		if response != nil && response.StatusCode != 200 {
			category = "http_status"
		} else if err == nil {
			category = "document_missing"
		}
		if response != nil && response.StatusCode >= 300 && response.StatusCode < 400 {
			category = "unexpected_redirect"
		}
		retryable := isIloliTransientReadError(err)
		if response != nil && response.StatusCode != 200 {
			retryable = response.StatusCode == 502 || response.StatusCode == 503 || response.StatusCode == 504
		}
		return nil, &iloliRetentionEvidenceError{phase: "page_fetch", status: status, category: category,
			detail: "page could not be read", retryable: retryable}
	}
	if response.Request == nil || response.Request.Url != target || response.Url != target {
		return fail(200, "unexpected_redirect", "page origin or path changed")
	}
	return response, nil
}

func isIloliTransientReadError(err error) bool {
	if err == nil {
		return false
	}
	if isAssessmentTimeout(err) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" && op.Temporary() {
		return true
	}
	// AzureTLS stringifies these exact EOF reasons. Do not interpret arbitrary
	// URLs, headers, or error substrings as permission to repeat a request.
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		for _, prefix := range []string{"failed to dial: ", "failed to handshake: ", "read body: "} {
			if detail, ok := strings.CutPrefix(cause.Error(), prefix); ok && (detail == "EOF" || detail == "unexpected EOF") {
				return true
			}
		}
	}
	return false
}

// GetIloliRetentionMetadata fetches only the configured same-origin generated
// URL. Dynamic download authentication is intentionally unsupported here: it
// must never fall back to the ordinary sync/download path or another protocol.
func (npclient *Site) GetIloliRetentionMetadata(id string) ([]byte, error) {
	fail := func(category, detail string) ([]byte, error) {
		return nil, &iloliRetentionEvidenceError{phase: "metadata_fetch", category: category, detail: detail}
	}
	if !npclient.supportsIloliRetention() {
		return fail("site_identity", "Iloli retention is unsupported for this site")
	}
	if !iloliIDRE.MatchString(id) {
		return fail("invalid_id", "torrent ID must be numeric")
	}
	cfg := npclient.SiteConfig
	if cfg.UseCuhash || cfg.UsePasskey || cfg.UseDigitHash {
		return fail("unsupported_authentication", "dynamic download authentication is unsupported")
	}
	path := generateTorrentDownloadUrl(id, cfg.TorrentDownloadUrl, !cfg.NexusphpNoLetDown)
	response, err := npclient.fetchIloliRetention(path)
	if err != nil {
		return nil, iloliEvidenceFailure("metadata_fetch", err)
	}
	mediaType, _, mimeErr := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if mimeErr != nil || mediaType != "application/x-bittorrent" && mediaType != "application/octet-stream" {
		return nil, &iloliRetentionEvidenceError{phase: "metadata_fetch", status: 200, category: "content_type", detail: "metadata content type is invalid"}
	}
	if len(response.Body) == 0 {
		return nil, &iloliRetentionEvidenceError{phase: "metadata_fetch", status: 200, category: "empty_body", detail: "metadata body is empty"}
	}
	return response.Body, nil
}

func iloliOwnProfilePath(doc *goquery.Document, baseURL string) (string, error) {
	if doc == nil || doc.Find("#info_block").Length() != 1 {
		return "", fmt.Errorf("Iloli account header is unavailable or ambiguous")
	}
	base, err := url.Parse(baseURL)
	if err != nil || base.Host == "" {
		return "", fmt.Errorf("Iloli site origin is invalid")
	}
	ids := map[string]bool{}
	invalid := false
	doc.Find("#info_block a[href]").Each(func(_ int, el *goquery.Selection) {
		href, err := url.Parse(el.AttrOr("href", ""))
		if err != nil || href.Path != "/userdetails.php" && href.Path != "userdetails.php" {
			return
		}
		u := base.ResolveReference(href)
		if u.Host != base.Host || u.Scheme != base.Scheme || u.User != nil ||
			len(u.Query()["uuid"]) != 1 || !iloliUUIDRE.MatchString(u.Query().Get("uuid")) {
			invalid = true
			return
		}
		ids[u.Query().Get("uuid")] = true
	})
	if invalid || len(ids) != 1 {
		return "", fmt.Errorf("Iloli own profile link is unavailable or ambiguous")
	}
	for uuid := range ids {
		return "userdetails.php?uuid=" + url.QueryEscape(uuid), nil
	}
	return "", fmt.Errorf("Iloli own profile link is unavailable")
}

func iloliText(s string) string { return strings.Join(strings.Fields(s), " ") }

func iloliRow(doc *goquery.Document, label string) (*goquery.Selection, error) {
	var rows []*goquery.Selection
	doc.Find("tr").Each(func(_ int, tr *goquery.Selection) {
		cells := tr.ChildrenFiltered("td,th")
		if cells.Length() >= 2 && iloliText(cells.First().Text()) == label {
			rows = append(rows, cells)
		}
	})
	if len(rows) != 1 {
		return nil, fmt.Errorf("Iloli %s row is unavailable or ambiguous", label)
	}
	return rows[0], nil
}

func iloliNumber(s string) (float64, error) {
	s = strings.TrimSpace(s)
	if !iloliNumberRE.MatchString(s) {
		return 0, fmt.Errorf("Iloli counter is not a complete nonnegative number")
	}
	n, err := strconv.ParseFloat(strings.ReplaceAll(s, ",", ""), 64)
	if err != nil || !iloliFinite(n) || n < 0 {
		return 0, fmt.Errorf("Iloli counter is invalid")
	}
	return n, nil
}

func iloliFinite(n float64) bool { return !math.IsNaN(n) && !math.IsInf(n, 0) }

func parseIloliRetentionSnapshot(bonus, profile *goquery.Document, location *time.Location, now int64) (*IloliRetentionSnapshot, error) {
	if bonus == nil || profile == nil {
		return nil, fmt.Errorf("Iloli retention documents are unavailable")
	}
	s := &IloliRetentionSnapshot{ObservedAt: now}
	featured, err := iloliRow(bonus, "精选种子奖励/做种积分")
	if err != nil {
		return nil, err
	}
	if featured.Length() != 8 {
		return nil, fmt.Errorf("Iloli featured reward columns changed")
	}
	count, err := iloliNumber(featured.Eq(1).Text())
	if err != nil || count != math.Trunc(count) || count > math.MaxInt32 {
		return nil, fmt.Errorf("Iloli featured count is invalid")
	}
	s.FeaturedCount = int(count)
	// Reuse the strict account traffic parser for the displayed binary size.
	empty, _ := goquery.NewDocumentFromReader(strings.NewReader("<html></html>"))
	size, _, err := parseAssessmentAccountTraffic(empty.Find("html"), "上传量: "+iloliText(featured.Eq(2).Text())+" 下载量: 0 B", "", "")
	if err != nil {
		return nil, fmt.Errorf("Iloli featured size is invalid")
	}
	s.FeaturedSizeBytes = size
	if s.FeaturedA, err = iloliNumber(featured.Eq(3).Text()); err != nil {
		return nil, err
	}
	if s.PointsPerHour, err = iloliNumber(featured.Eq(4).Text()); err != nil {
		return nil, err
	}
	weight, err := iloliNumber(featured.Eq(5).Text())
	if err != nil || weight != 1 {
		return nil, fmt.Errorf("Iloli featured reward weight is invalid")
	}
	baseMagic, err := iloliNumber(featured.Eq(6).Text())
	if err != nil || math.Abs(baseMagic-s.PointsPerHour) > 0.0011 {
		return nil, fmt.Errorf("Iloli featured base reward disagrees with points")
	}
	if s.MagicPerHour, err = iloliNumber(featured.Eq(7).Text()); err != nil || s.MagicPerHour+0.001 < s.PointsPerHour {
		return nil, fmt.Errorf("Iloli total magic rate is invalid")
	}
	text := iloliText(bonus.Text())
	for _, item := range []struct {
		name string
		out  *float64
	}{{"D", &s.FormulaD}, {"E", &s.FormulaE}} {
		re := regexp.MustCompile(`(?:^|[^A-Za-z])` + item.name + `\s*=\s*([0-9][0-9,.]*)(?:$|[^0-9.,])`)
		matches := re.FindAllStringSubmatch(text, -1)
		if len(matches) == 0 {
			return nil, fmt.Errorf("Iloli formula parameter %s is unavailable or ambiguous", item.name)
		}
		*item.out, err = iloliNumber(matches[0][1])
		if err != nil || *item.out <= 0 {
			return nil, fmt.Errorf("Iloli formula parameter %s is invalid", item.name)
		}
		// The page repeats the same parameters in the featured and ordinary
		// reward explanations. Conflicting values cannot safely be merged.
		for _, match := range matches[1:] {
			value, parseErr := iloliNumber(match[1])
			if parseErr != nil || value != *item.out {
				return nil, fmt.Errorf("Iloli formula parameter %s conflicts across reward sections", item.name)
			}
		}
	}
	predicted, err := IloliPointsPerHour(s.FeaturedA, s.FormulaE, s.FormulaD)
	// A is shown to three decimals, as is B; allow only display rounding.
	if err != nil || math.Abs(predicted-s.PointsPerHour) > 0.002 {
		return nil, fmt.Errorf("Iloli displayed points disagree with the verified formula")
	}
	walletMatches := iloliWalletRE.FindAllStringSubmatch(text, -1)
	if len(walletMatches) == 0 && !strings.Contains(text, "用你的魔力值") && bonus.Find("#info_block").Length() == 1 {
		walletMatches = iloliWalletHead.FindAllStringSubmatch(iloliText(bonus.Find("#info_block").Text()), -1)
	}
	if len(walletMatches) != 1 {
		return nil, fmt.Errorf("Iloli magic wallet is unavailable or ambiguous")
	}
	if s.Wallet, err = iloliNumber(walletMatches[0][1]); err != nil {
		return nil, err
	}
	points, err := iloliRow(profile, "这是你的做种积分，多多做种，多多积分！")
	if err != nil {
		return nil, err
	}
	m := iloliPointsRE.FindStringSubmatch(iloliText(points.Eq(1).Text()))
	if m == nil {
		return nil, fmt.Errorf("Iloli cumulative seeding points are invalid")
	}
	if s.SeedingPoints, err = iloliNumber(m[1]); err != nil {
		return nil, err
	}
	joined, err := iloliRow(profile, "加入日期")
	if err != nil {
		return nil, err
	}
	m = iloliJoinRE.FindStringSubmatch(iloliText(joined.Eq(1).Text()))
	if m == nil {
		return nil, fmt.Errorf("Iloli account join date is invalid")
	}
	if location == nil {
		location = time.FixedZone("CST", 8*3600)
	}
	joinedTime, err := time.ParseInLocation("2006-01-02 15:04:05", m[1], location)
	if err != nil || joinedTime.Unix() <= 0 || joinedTime.Unix() > now {
		return nil, fmt.Errorf("Iloli account join date is invalid")
	}
	s.JoinedAt = joinedTime.Unix()
	rank, err := iloliRow(profile, "等级")
	if err != nil || rank.Eq(1).Find("img[title]").Length() != 1 {
		return nil, fmt.Errorf("Iloli account rank is unavailable or ambiguous")
	}
	s.Rank = strings.TrimSpace(rank.Eq(1).Find("img[title]").AttrOr("title", ""))
	if s.Rank == "" {
		return nil, fmt.Errorf("Iloli account rank is invalid")
	}
	if bonus.Find("#info_block").Length() != 1 {
		return nil, fmt.Errorf("Iloli account traffic header is unavailable or ambiguous")
	}
	s.UploadedBytes, s.DownloadedBytes, err = parseAssessmentAccountTraffic(bonus.Find("html"),
		iloliText(bonus.Find("#info_block").Text()), "", "")
	if err != nil {
		return nil, fmt.Errorf("Iloli account traffic is unavailable")
	}
	return s, nil
}

// IloliSeedAgeFactor takes the torrent's age in weeks, not account age.
func IloliSeedAgeFactor(weeks float64) (float64, error) {
	if !iloliFinite(weeks) || weeks < 0 {
		return 0, fmt.Errorf("Iloli torrent age is invalid")
	}
	return math.Min(1, 0.5+0.5*weeks), nil
}

func IloliSeedSizeFactor(sizeGiB float64) (float64, error) {
	if !iloliFinite(sizeGiB) || sizeGiB <= 0 {
		return 0, fmt.Errorf("Iloli torrent size is invalid")
	}
	if sizeGiB < 27 {
		return sizeGiB, nil
	}
	if sizeGiB < 828 {
		return sizeGiB * (1.481 - 0.146*math.Log(sizeGiB)), nil
	}
	return sizeGiB * 0.5, nil
}

func IloliSeederFactor(seeders int64) (float64, error) {
	if seeders < 1 {
		return 0, fmt.Errorf("Iloli seeder count is invalid")
	}
	return 1.7 * math.Exp(-0.35*((-3+math.Sqrt(9+8*float64(seeders)))/2)), nil
}

func IloliPointsPerHour(a, e, d float64) (float64, error) {
	if !iloliFinite(a) || !iloliFinite(e) || !iloliFinite(d) || a < 0 || e <= 0 || d <= 0 {
		return 0, fmt.Errorf("Iloli reward formula inputs are invalid")
	}
	result := e * math.Log1p(a/d)
	if !iloliFinite(result) {
		return 0, fmt.Errorf("Iloli reward formula overflowed")
	}
	return result, nil
}

// IloliCandidateMarginal estimates the additional base points at completion.
// currentSeeders excludes this new client; its completed contribution uses N+1.
func IloliCandidateMarginal(sizeGiB, ageWeeks float64, currentSeeders int64, weight, a, e, d float64) (float64, error) {
	g, err := IloliSeedAgeFactor(ageWeeks)
	if err != nil {
		return 0, err
	}
	f, err := IloliSeedSizeFactor(sizeGiB)
	if err != nil {
		return 0, err
	}
	if currentSeeders < 1 || currentSeeders == math.MaxInt64 || !iloliFinite(weight) || weight <= 0 || weight > 1 {
		return 0, fmt.Errorf("Iloli candidate seeder count or reward weight is invalid")
	}
	h, err := IloliSeederFactor(currentSeeders + 1)
	if err != nil {
		return 0, err
	}
	before, err := IloliPointsPerHour(a, e, d)
	if err != nil {
		return 0, err
	}
	after, err := IloliPointsPerHour(a+g*f*h*weight, e, d)
	if err != nil || !iloliFinite(after) || after < before {
		return 0, fmt.Errorf("Iloli marginal reward is invalid")
	}
	return after - before, nil
}

func EstimateIloliMarginal(snapshot *IloliRetentionSnapshot, torrent *site.Torrent) (float64, error) {
	if snapshot == nil || torrent == nil || snapshot.ObservedAt <= 0 || torrent.Time <= 0 || torrent.Time > snapshot.ObservedAt {
		return 0, fmt.Errorf("Iloli reward snapshot or torrent age is unavailable")
	}
	return IloliCandidateMarginal(float64(torrent.Size)/(1<<30), float64(snapshot.ObservedAt-torrent.Time)/(7*86400),
		torrent.Seeders, 1, snapshot.FeaturedA, snapshot.FormulaE, snapshot.FormulaD)
}

// GetIloliRetentionCandidates requests a bounded set of ordinary animation
// free-listing pages. No torrent metadata or content is fetched by this method.
func (npclient *Site) GetIloliRetentionCandidates(pages int) ([]*site.Torrent, error) {
	return npclient.getIloliRetentionCandidates(pages, iloliCandidatesFree, 1)
}

// GetIloliRetentionCandidatesWithSeederRange keeps both source bounds in the
// server query and verifies them locally even if the server ignores its filter.
func (npclient *Site) GetIloliRetentionCandidatesWithSeederRange(pages int, minSeeders, maxSeeders int64) ([]*site.Torrent, error) {
	return npclient.getIloliRetentionCandidatesRange(pages, iloliCandidatesFree, minSeeders, maxSeeders)
}

// GetIloliRetentionValidationCandidates favors smaller samples with more sources
// so the pilot can validate the download-to-seeding path before the slow pool finishes.
func (npclient *Site) GetIloliRetentionValidationCandidates(pages int) ([]*site.Torrent, error) {
	return npclient.getIloliRetentionCandidates(pages, iloliCandidatesFast, 1)
}

// GetIloliRetentionBudgetedCandidates explicitly includes charged downloads.
// Callers must reserve the full torrent size against a separately validated
// download budget; unrecognized discounts remain conservatively fully charged.
// Paid purchases, HR, neutral torrents and rows outside 1-5 seeders are excluded.
func (npclient *Site) GetIloliRetentionBudgetedCandidates(pages int) ([]*site.Torrent, error) {
	return npclient.GetIloliRetentionBudgetedCandidatesWithMinSeeders(pages, 1)
}

// GetIloliRetentionBudgetedCandidatesWithMinSeeders applies the requested source
// floor to both the listing query and local eligibility after duplicate checks.
// The floor must be 1-5; all other budgeted admission restrictions are unchanged.
func (npclient *Site) GetIloliRetentionBudgetedCandidatesWithMinSeeders(pages int, minSeeders int64) ([]*site.Torrent, error) {
	if minSeeders < 1 || minSeeders > 5 {
		return nil, iloliCandidateFailure("candidate_request", -1, "invalid_seeder_bound", "Iloli budgeted minimum seeders must be between 1 and 5")
	}
	return npclient.getIloliRetentionCandidates(pages, iloliCandidatesBudgeted, minSeeders)
}

func (npclient *Site) GetIloliRetentionBudgetedCandidatesWithSeederRange(pages int, minSeeders, maxSeeders int64) ([]*site.Torrent, error) {
	return npclient.getIloliRetentionCandidatesRange(pages, iloliCandidatesBudgeted, minSeeders, maxSeeders)
}

// GetIloliRetentionObservationRows reads existing tasks independently of the
// admission policy. A task remains observable when sources disappear or grow,
// or its promotion changes. smallFirst changes only the bounded scan's order.
// Rows still require explicit, verified featured-animation evidence; absence
// from these pages is a coverage gap, not evidence that the task disappeared.
func (npclient *Site) GetIloliRetentionObservationRows(pages int, smallFirst bool) ([]*site.Torrent, error) {
	mode := iloliObservationOrdinary
	if smallFirst {
		mode = iloliObservationSmall
	}
	return npclient.getIloliRetentionCandidates(pages, mode, 1)
}

type iloliCandidateMode uint8

const (
	iloliCandidatesFree iloliCandidateMode = iota
	iloliCandidatesFast
	iloliCandidatesBudgeted
	iloliObservationOrdinary
	iloliObservationSmall
)

func (npclient *Site) getIloliRetentionCandidates(pages int, mode iloliCandidateMode, minSeeders int64) ([]*site.Torrent, error) {
	return npclient.getIloliRetentionCandidatesRange(pages, mode, minSeeders, 5)
}

func (npclient *Site) getIloliRetentionCandidatesRange(pages int, mode iloliCandidateMode, minSeeders, maxSeeders int64) ([]*site.Torrent, error) {
	if !npclient.supportsIloliRetention() {
		return nil, iloliCandidateFailure("candidate_identity", -1, "unsupported_site", "Iloli retention is unsupported for this site")
	}
	if pages < 1 || pages > 10 {
		return nil, iloliCandidateFailure("candidate_request", -1, "invalid_page_bound", "Iloli candidate pages must be between 1 and 10")
	}
	if minSeeders < 1 || maxSeeders > 5 || minSeeders > maxSeeders {
		return nil, iloliCandidateFailure("candidate_request", -1, "invalid_seeder_bound", "Iloli ordinary seeders must define an ordered range between 1 and 5")
	}
	query := "?cat405=1&tag_id=25,-21,-17,-11&spstate=2&incldead=1&seeders_begin=" + strconv.FormatInt(minSeeders, 10) + "&seeders_end=" + strconv.FormatInt(maxSeeders, 10) + "&sort=7&type=asc"
	if mode == iloliCandidatesFast {
		query = "?cat405=1&tag_id=25,-21,-17,-11&spstate=2&incldead=1&seeders_begin=3&seeders_end=20&sort=5&type=asc"
	} else if mode == iloliCandidatesBudgeted {
		// NexusPHP spstate=0 includes normal and discounted torrents; the
		// existing free-only entry points retain their explicit spstate=2.
		query = "?cat405=1&tag_id=25,-21,-17,-11&spstate=0&incldead=1&seeders_begin=" + strconv.FormatInt(minSeeders, 10) + "&seeders_end=" + strconv.FormatInt(maxSeeders, 10) + "&sort=7&type=asc"
	} else if mode == iloliObservationOrdinary || mode == iloliObservationSmall {
		// Do not constrain existing tasks by source count, live/dead status or
		// promotion. In particular, completing our own download can move a
		// five-seeder admission outside the admission list's upper bound.
		query = "?cat405=1&tag_id=25&spstate=0&incldead=0&sort=7&type=asc"
		if mode == iloliObservationSmall {
			query = "?cat405=1&tag_id=25&spstate=0&incldead=0&sort=5&type=asc"
		}
	}
	var candidates []*site.Torrent
	seen := map[string]*site.Torrent{}
	latestDeadline := map[string]int64{}
	for page := 0; page < pages; page++ {
		doc, err := npclient.getIloliRetentionPage("torrents.php" + query + "&page=" + strconv.Itoa(page))
		if err != nil {
			failure := iloliCandidateFailure("candidate_fetch", page, "evidence_invalid", "candidate listing could not be read")
			if safe, ok := err.(*iloliRetentionEvidenceError); ok && safe != nil {
				failure.category, failure.detail, failure.status = safe.category, safe.detail, safe.status
			}
			return nil, failure
		}
		if npclient.torrentsParserOption == nil {
			return nil, iloliCandidateFailure("candidate_parse", page, "parser_unavailable", "Iloli torrent parser is unavailable")
		}
		torrents, err := npclient.parseTorrentsFromDoc(doc, util.Now())
		if err != nil {
			return nil, iloliCandidateFailure("candidate_parse", page, "listing_parse", "candidate listing could not be parsed")
		}
		if (mode == iloliObservationOrdinary || mode == iloliObservationSmall) && !applyIloliObservationActivity(doc, torrents) {
			return nil, iloliCandidateFailure("candidate_deduplicate", page, "candidate_snapshot_changed", "Iloli activity evidence changed across duplicate listing rows")
		}
		if mode == iloliCandidatesBudgeted || mode == iloliObservationOrdinary || mode == iloliObservationSmall {
			// Iloli's default parser configuration has no neutral selector.
			// Retain explicit badge evidence before comparing duplicate rows.
			neutral, consistent := iloliNeutralRows(doc)
			if !consistent {
				return nil, iloliCandidateFailure("candidate_deduplicate", page, "candidate_snapshot_changed", "Iloli candidate neutral state changed across duplicate listing rows")
			}
			for _, torrent := range torrents {
				if torrent != nil && neutral[strings.TrimPrefix(torrent.Id, npclient.Name+".")] {
					torrent.Neutral = true
				}
			}
		}
		verified := iloliVerifiedFeaturedRows(doc)
		for id, valid := range verified {
			if !valid && seen[npclient.Name+"."+id] != nil {
				return nil, iloliCandidateFailure("candidate_deduplicate", page, "candidate_evidence_changed", "Iloli candidate evidence changed across listing pages")
			}
		}
		for _, torrent := range torrents {
			if torrent != nil && torrent.Id != "" && verified[strings.TrimPrefix(torrent.Id, npclient.Name+".")] {
				if previous := seen[torrent.Id]; previous != nil {
					if !iloliSameCandidate(previous, torrent) || !iloliSameDeadline(latestDeadline[torrent.Id], torrent.DiscountEndTime) {
						return nil, iloliCandidateFailure("candidate_deduplicate", page, "candidate_snapshot_changed", "Iloli candidate counters changed across duplicate listing rows")
					}
					// Countdown-derived absolute deadlines can drift across page
					// reads. Keep the earliest deadline, and bound the entire group
					// so a chain of small decrements cannot widen the tolerance.
					latestDeadline[torrent.Id] = max(latestDeadline[torrent.Id], torrent.DiscountEndTime)
					previous.DiscountEndTime = min(previous.DiscountEndTime, torrent.DiscountEndTime)
					continue
				}
				seen[torrent.Id] = torrent
				latestDeadline[torrent.Id] = torrent.DiscountEndTime
				torrent.Tags = append(torrent.Tags, "精选", "iloli-category:405")
				candidates = append(candidates, torrent)
			}
		}
		if len(torrents) == 0 {
			break
		}
	}
	if mode == iloliCandidatesBudgeted || mode == iloliCandidatesFree {
		// Filter after deduplication so an unsafe later snapshot cannot hide
		// a change in a previously observed candidate's admission state.
		eligible := candidates[:0]
		for _, torrent := range candidates {
			if mode == iloliCandidatesBudgeted && iloliBudgetedCandidateEligible(torrent, minSeeders) && torrent.Seeders <= maxSeeders ||
				mode == iloliCandidatesFree && torrent != nil && torrent.Seeders >= minSeeders && torrent.Seeders <= maxSeeders {
				eligible = append(eligible, torrent)
			}
		}
		candidates = eligible
	}
	return candidates, nil
}

func iloliBudgetedCandidateEligible(torrent *site.Torrent, minSeeders int64) bool {
	return torrent != nil && !torrent.HasHnR && !torrent.Paid && !torrent.Bought && !torrent.Neutral &&
		torrent.Seeders >= minSeeders && torrent.Seeders <= 5 &&
		iloliFinite(torrent.DownloadMultiplier) && torrent.DownloadMultiplier >= 0 && torrent.DownloadMultiplier <= 1 &&
		iloliFinite(torrent.UploadMultiplier) && torrent.UploadMultiplier > 0
}

func iloliNeutralRows(doc *goquery.Document) (map[string]bool, bool) {
	neutral := map[string]bool{}
	consistent := true
	doc.Find("table.torrents > tbody > tr").Each(func(_ int, row *goquery.Selection) {
		isNeutral := row.Find("img.pro_nl,.s-tag-neutral").Length() > 0
		row.Find("img,span").Each(func(_ int, badge *goquery.Selection) {
			for _, label := range []string{badge.AttrOr("alt", ""), badge.AttrOr("title", ""), badge.Text()} {
				switch strings.ToLower(iloliText(label)) {
				case "neutral", "中性", "中性种子", "中性種子":
					isNeutral = true
				}
			}
		})
		row.Find(`a[href*="details.php?"]`).Each(func(_ int, link *goquery.Selection) {
			if id := parseTorrentIdFromUrl(link.AttrOr("href", ""), nil); id != "" {
				previous, seen := neutral[id]
				if seen && previous != isNeutral {
					consistent = false
				}
				neutral[id] = previous || isNeutral
			}
		})
	})
	return neutral, consistent
}

func iloliCandidateFailure(phase string, page int, category, detail string) *iloliRetentionEvidenceError {
	return &iloliRetentionEvidenceError{phase: phase, category: category, detail: detail, page: page, hasPage: page >= 0}
}

func iloliSameDeadline(a, b int64) bool {
	if a == b {
		return true
	}
	if a <= 0 || b <= 0 {
		return false
	}
	// Both values are positive, so this subtraction cannot overflow int64.
	return max(a, b)-min(a, b) <= 120
}

func iloliSameCandidate(a, b *site.Torrent) bool {
	if a == nil || b == nil {
		return false
	}
	return a.Id == b.Id && a.Size == b.Size && a.Time == b.Time && a.Seeders == b.Seeders &&
		a.DownloadMultiplier == b.DownloadMultiplier && a.UploadMultiplier == b.UploadMultiplier &&
		iloliSameDeadline(a.DiscountEndTime, b.DiscountEndTime) && a.HasHnR == b.HasHnR && a.Paid == b.Paid && a.Bought == b.Bought && a.Neutral == b.Neutral &&
		a.IsActive == b.IsActive && a.IsCurrentActive == b.IsCurrentActive && a.ActivityState == b.ActivityState &&
		a.InfoHash == b.InfoHash && a.IsSizeAccurate == b.IsSizeAccurate
}

// Pinned rows can ignore the requested search filters. Check each outer row's
// actual category and badges before adding explicit featured evidence to Tags.
func iloliVerifiedFeaturedRows(doc *goquery.Document) map[string]bool {
	verified, rejected := map[string]bool{}, map[string]bool{}
	doc.Find("table.torrents > tbody > tr").Each(func(_ int, row *goquery.Selection) {
		ids := map[string]bool{}
		row.Find(`a[href*="details.php?"]`).Each(func(_ int, link *goquery.Selection) {
			if id := parseTorrentIdFromUrl(link.AttrOr("href", ""), nil); id != "" {
				ids[id] = true
			}
		})
		if len(ids) == 0 {
			return
		}
		category := ""
		validCategory := true
		row.ChildrenFiltered("td").First().Find("a[href]").Each(func(_ int, link *goquery.Selection) {
			u, err := url.Parse(link.AttrOr("href", ""))
			if err != nil || u.Query().Get("cat") == "" {
				return
			}
			cat := u.Query().Get("cat")
			if len(u.Query()["cat"]) != 1 || category != "" && category != cat {
				validCategory = false
			}
			category = cat
		})
		featured, forbidden := false, false
		row.Find("span[title],img[alt],img[title]").Each(func(_ int, badge *goquery.Selection) {
			text := strings.ToLower(iloliText(badge.Text()))
			alt := strings.ToLower(iloliText(badge.AttrOr("alt", "")))
			title := strings.ToLower(iloliText(badge.AttrOr("title", "")))
			if text == "精选" && strings.Contains(title, "精选种子") && strings.Contains(title, "做种积分") {
				featured = true
			}
			for _, banned := range []string{"分集", "零魔", "loli", "r18", "r-18", "18禁", "成人", "里番"} {
				if strings.Contains(text, banned) || strings.Contains(alt, banned) || strings.Contains(title, banned) {
					forbidden = true
				}
			}
		})
		valid := len(ids) == 1 && validCategory && category == "405" && featured && !forbidden
		for id := range ids {
			if !valid {
				rejected[id] = true
			}
			verified[id] = valid && !rejected[id]
		}
	})
	return verified
}
