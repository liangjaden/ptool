package nexusphp

import (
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
	"github.com/PuerkitoBio/goquery"

	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

var (
	assessmentLabels = strings.NewReplacer(
		"名稱", "名称", "時間", "时间", "指標", "指标", "上傳", "上传", "下載", "下载",
		"當前", "当前", "結果", "结果", "做種", "做种", "通過", "通过",
		"小時", "小时", "獲取", "获取", "個", "个",
	)
	assessmentNameRE                 = regexp.MustCompile(`考核名称\s*[：:]\s*(.*?)\s*考核时间\s*[：:]`)
	assessmentTimeRE                 = regexp.MustCompile(`考核时间\s*[：:]\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s*(?:~|～|至)\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})`)
	assessmentIndexRE                = regexp.MustCompile(`考核指标\s*\d+\s*[：:]`)
	assessmentMetricRE               = regexp.MustCompile(`考核指标\s*\d+\s*[：:]\s*(上传增量|下载增量|平均做种时间|魔力增量)\s*[,，]\s*要求\s*[：:]\s*(.+?)\s*[,，]\s*当前\s*[：:]\s*(.+?)\s*[,，]\s*结果\s*[：:]\s*(未通过|通过)`)
	assessmentNumberRE               = regexp.MustCompile(`^(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?$`)
	assessmentHoursRE                = regexp.MustCompile(`(?i)^([0-9][0-9,.]*)\s*(?:hours?|h|小时)$`)
	assessmentBonusRE                = regexp.MustCompile(`你当前每小时能获取\s*([0-9][0-9,.]*)\s*个魔力值`)
	assessmentHnRRE                  = regexp.MustCompile(`^([0-9]+)\s*/\s*([0-9]+)\s*/\s*([0-9]+)$`)
	assessmentAccountUploadRE        = regexp.MustCompile(`(?i)(?:^|[^a-z])(?:上傳量|上傳|上传量|上传|Uploaded|Up)[：:\s]+`)
	assessmentAccountDownloadRE      = regexp.MustCompile(`(?i)(?:^|[^a-z])(?:下載量|下載|下载量|下载|Downloaded|Down)[：:\s]+`)
	assessmentAccountTrafficRE       = regexp.MustCompile(`(?i)^((?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?)\s*([KMGTP]i?B|B)$`)
	assessmentAccountTrafficPrefixRE = regexp.MustCompile(`(?i)^((?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?\s*(?:[KMGTP]i?B|B))(?:$|[^a-z0-9.,])`)
)

var (
	_ site.AssessmentProvider              = (*Site)(nil)
	_ site.AssessmentBonusProvider         = (*Site)(nil)
	_ site.AssessmentHnRProvider           = (*Site)(nil)
	_ site.AssessmentStateProvider         = (*Site)(nil)
	_ site.AssessmentMetadataTimeoutSetter = (*Site)(nil)
	_ site.AssessmentPolicyProvider        = (*Site)(nil)
	_ site.AssessmentCandidateProvider     = (*Site)(nil)
	_ site.AssessmentTrackerMatcher        = (*Site)(nil)
)

// NexusPHP installations have different assessment banners and rules. The
// implemented parser and policy are registered only for NicePT, even when a
// different NexusPHP account explicitly opts into assessment mode.
func (npclient *Site) supportsNicePTAssessment() bool {
	if npclient == nil || npclient.SiteConfig == nil {
		return false
	}
	if strings.EqualFold(npclient.Name, "nicept") || strings.EqualFold(npclient.SiteConfig.Name, "nicept") ||
		strings.EqualFold(npclient.SiteConfig.Type, "nicept") {
		return true
	}
	parsed, err := url.Parse(npclient.SiteConfig.Url)
	return err == nil && isNicePTDomain(parsed.Hostname())
}

func isNicePTDomain(domain string) bool {
	domain = strings.TrimSuffix(strings.ToLower(domain), ".")
	return domain == "nicept.net" || strings.HasSuffix(domain, ".nicept.net")
}

func (npclient *Site) GetAssessmentPolicy() (site.AssessmentPolicy, error) {
	if !npclient.supportsNicePTAssessment() {
		return site.AssessmentPolicy{}, site.ErrAssessmentUnsupported
	}
	return site.AssessmentPolicy{
		MinTorrentSize: 600 << 20, MaxTorrentSize: 10 << 30,
		FreePoolSize: 100 << 30, MaxDiskSize: 320 << 30,
		MaxTorrents: 80, MaxDownloading: 2, MaxOpenHR: 16, MinRatio: 1.2,
		UploadLimit: 12000000, LocalHRSeedSeconds: 100 * 3600, LocalHRRatio: 2.1,
		MinPromotionSeconds: 24 * 3600, DeadlineBufferSeconds: 24 * 3600, RequiresHnR: true,
	}, nil
}

func (npclient *Site) MatchesAssessmentTracker(trackerDomain, trackerBaseDomain string) bool {
	return npclient.supportsNicePTAssessment() && (isNicePTDomain(trackerDomain) || isNicePTDomain(trackerBaseDomain))
}

// GetAssessmentCandidates scans NicePT's latest list and newest free pages.
// Generic NexusPHP batch paging normally starts at the oldest page, so this
// adapter supplies explicit page numbers instead of following its markers.
func (npclient *Site) GetAssessmentCandidates(pages int) ([]*site.Torrent, error) {
	if !npclient.supportsNicePTAssessment() {
		return nil, site.ErrAssessmentUnsupported
	}
	if pages < 1 || pages > 10 {
		return nil, fmt.Errorf("assessment candidate pages must be between 1 and 10")
	}
	latest, err := npclient.GetLatestTorrents(false)
	if err != nil {
		if npclient.SiteConfig.UsesAssessment() {
			return nil, fmt.Errorf("failed to fetch current assessment candidates: %w", err)
		}
		return nil, fmt.Errorf("failed to fetch current assessment candidates")
	}
	candidates := append([]*site.Torrent{}, latest...)
	for page := 0; page < pages; page++ {
		torrents, _, err := npclient.GetAllTorrents("", false, strconv.Itoa(page), "?incldead=1&spstate=2")
		if err != nil {
			if npclient.SiteConfig.UsesAssessment() {
				return nil, fmt.Errorf("failed to fetch free assessment candidates at page %d: %w", page, err)
			}
			return nil, fmt.Errorf("failed to fetch free assessment candidates at page %d", page)
		}
		candidates = append(candidates, torrents...)
		if len(torrents) == 0 {
			break
		}
	}
	return candidates, nil
}

func (npclient *Site) SetAssessmentMetadataTimeout(timeout time.Duration) error {
	if timeout < 0 {
		return fmt.Errorf("assessment metadata timeout must not be negative")
	}
	npclient.assessmentMetadataTimeout = timeout
	return nil
}

// GetAssessmentState parses both admission checks from the same freshly fetched
// homepage. Nothing is cached or returned if either check cannot be parsed.
func (npclient *Site) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	if !npclient.supportsNicePTAssessment() {
		return nil, nil, site.ErrAssessmentUnsupported
	}
	doc, err := npclient.getAssessmentPage("index.php")
	if err != nil {
		return nil, nil, err
	}
	now := util.Now()
	assessment, err := parseAssessment(doc, npclient.Location, now)
	if err != nil {
		return nil, nil, fmt.Errorf("assessment progress unavailable: %w", err)
	}
	hnr, err := parseAssessmentHnR(doc, now)
	if err != nil {
		return nil, nil, fmt.Errorf("site H&R status unavailable: %w", err)
	}
	return assessment, hnr, nil
}

// GetAssessment reads the site's own assessment banner without fetching torrents
// or substituting client-side estimates for the reported progress.
func (npclient *Site) GetAssessment() (*site.Assessment, error) {
	if !npclient.supportsNicePTAssessment() {
		return nil, site.ErrAssessmentUnsupported
	}
	doc, err := npclient.getAssessmentPage("index.php")
	if err != nil {
		return nil, err
	}
	return parseAssessment(doc, npclient.Location, util.Now())
}

func (npclient *Site) GetBonusPerHour() (float64, error) {
	if !npclient.supportsNicePTAssessment() {
		return 0, site.ErrAssessmentUnsupported
	}
	doc, err := npclient.getAssessmentPage("mybonus.php")
	if err != nil {
		return 0, err
	}
	return parseAssessmentBonusPerHour(doc)
}

// GetAssessmentHnR reads aggregate counters only. It does not decide whether
// any individual torrent has fulfilled its H&R obligation.
func (npclient *Site) GetAssessmentHnR() (*site.AssessmentHnR, error) {
	if !npclient.supportsNicePTAssessment() {
		return nil, site.ErrAssessmentUnsupported
	}
	doc, err := npclient.getAssessmentPage("index.php")
	if err != nil {
		return nil, err
	}
	return parseAssessmentHnR(doc, util.Now())
}

func (npclient *Site) getAssessmentPage(path string) (*goquery.Document, error) {
	if npclient == nil || npclient.SiteConfig == nil || npclient.HttpClient == nil {
		return nil, fmt.Errorf("assessment site is not configured")
	}
	pageURL := npclient.SiteConfig.ParseSiteUrl(path, false)
	return fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
		return util.GetUrlDocWithAzuretls(pageURL, npclient.HttpClient,
			npclient.SiteConfig.Cookie, site.GetUa(npclient), npclient.GetDefaultHttpHeaders())
	}, npclient.SiteConfig.AcceptAnyHttpStatus, time.Sleep, npclient.closeAssessmentIdleConnections)
}

func (npclient *Site) closeAssessmentIdleConnections() {
	if npclient != nil && npclient.SiteConfig != nil && npclient.SiteConfig.UsesAssessment() &&
		npclient.HttpClient != nil && npclient.HttpClient.Transport != nil {
		npclient.HttpClient.Transport.CloseIdleConnections()
	}
}

// downloadAssessmentTorrent retries only the read-only metadata GET. It does
// not submit anything to a torrent client, write files or accept partial bodies.
func (npclient *Site) downloadAssessmentTorrent(torrentURL, id string) ([]byte, string, error) {
	if npclient == nil || npclient.SiteConfig == nil || npclient.HttpClient == nil {
		return nil, "", &site.AssessmentFetchError{Kind: site.AssessmentFetchTransport}
	}
	contents, err := fetchAssessmentTorrentWithRetry(func() (*azuretls.Response, error) {
		return npclient.HttpClient.Do(&azuretls.Request{
			Method: "GET", Url: torrentURL, NoCookie: true,
			TimeOut: npclient.assessmentMetadataTimeout,
			OrderedHeaders: util.GetHttpReqHeaders(npclient.GetDefaultHttpHeaders(),
				npclient.SiteConfig.Cookie, site.GetUa(npclient)),
		})
	}, time.Sleep, npclient.closeAssessmentIdleConnections)
	if err != nil {
		return nil, "", err
	}
	filename := npclient.GetName()
	if id != "" {
		filename += "." + id
	}
	return contents, filename + ".torrent", nil
}

func fetchAssessmentTorrentWithRetry(fetch func() (*azuretls.Response, error),
	sleep func(time.Duration), closeIdle func()) ([]byte, error) {
	for attempt := 0; attempt < 3; attempt++ {
		res, err := fetch()
		if res != nil {
			if strings.Contains(res.Url, "/login.php") ||
				res.Request != nil && strings.Contains(res.Request.Url, "/login.php") {
				return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchLogin}
			}
			if res.StatusCode == 401 || res.StatusCode == 403 || res.StatusCode == 429 {
				return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: res.StatusCode}
			}
			if res.StatusCode == 200 {
				rawContentType := strings.TrimSpace(res.Header.Get("content-type"))
				contentType, _, parseErr := mime.ParseMediaType(rawContentType)
				if rawContentType != "" && (parseErr != nil ||
					contentType != "application/octet-stream" && contentType != "application/x-bittorrent") {
					return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchContentType}
				}
			}
		}
		timedOut := isAssessmentTimeout(err)
		gateway := res != nil && (res.StatusCode == 502 || res.StatusCode == 503 || res.StatusCode == 504)
		if !timedOut && !gateway {
			if err != nil || res == nil {
				return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchTransport}
			}
			if res.StatusCode != 200 {
				return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: res.StatusCode}
			}
			return res.Body, nil
		}
		if attempt == 2 {
			if gateway {
				return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchHTTP, HTTPStatus: res.StatusCode}
			}
			return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchTimeout}
		}
		if timedOut && closeIdle != nil {
			closeIdle()
		}
		sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
	}
	return nil, &site.AssessmentFetchError{Kind: site.AssessmentFetchTransport}
}

// Assessment listings use the same bounded read-only gateway retries and safe
// errors as assessment status pages. Other sites retain their existing behavior.
func (npclient *Site) getTorrentListingPage(pageURL string) (*goquery.Document, *azuretls.Response, error) {
	if npclient.SiteConfig != nil && npclient.SiteConfig.UsesAssessment() {
		doc, err := npclient.getAssessmentPage(pageURL)
		return doc, nil, err
	}
	return util.GetUrlDocWithAzuretls(pageURL, npclient.HttpClient,
		npclient.SiteConfig.Cookie, site.GetUa(npclient), npclient.GetDefaultHttpHeaders())
}

func fetchAssessmentPageWithRetry(fetch func() (*goquery.Document, *azuretls.Response, error),
	acceptAnyHTTPStatus bool, sleep func(time.Duration), closeIdle func()) (*goquery.Document, error) {
	var doc *goquery.Document
	var res *azuretls.Response
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		doc, res, err = fetch()
		if res != nil {
			if strings.Contains(res.Url, "/login.php") ||
				res.Request != nil && strings.Contains(res.Request.Url, "/login.php") {
				return nil, fmt.Errorf("assessment page requires login: HTTP status %d", res.StatusCode)
			}
			if res.StatusCode == 401 || res.StatusCode == 403 || res.StatusCode == 429 {
				return nil, assessmentPageFetchError(err, res.StatusCode)
			}
		}
		timedOut := isAssessmentTimeout(err)
		retry := timedOut || res != nil && (res.StatusCode == 502 || res.StatusCode == 503 || res.StatusCode == 504)
		if !retry || attempt == 2 {
			break
		}
		if timedOut && closeIdle != nil {
			closeIdle()
		}
		sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
	}
	if res != nil && (res.StatusCode == 502 || res.StatusCode == 503 || res.StatusCode == 504) {
		return nil, assessmentPageFetchError(err, res.StatusCode)
	}
	if isAssessmentTimeout(err) {
		return nil, assessmentPageFetchError(err, 0)
	}
	if err != nil && !acceptAnyHTTPStatus {
		// Transport errors may contain the request URL, including credentials.
		status := 0
		if res != nil {
			status = res.StatusCode
		}
		return nil, assessmentPageFetchError(err, status)
	}
	if doc == nil {
		if res != nil {
			return nil, fmt.Errorf("assessment page has no document: HTTP status %d", res.StatusCode)
		}
		return nil, fmt.Errorf("assessment page has no document")
	}
	return doc, nil
}

func isAssessmentTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	if errors.As(err, &timeout) && timeout.Timeout() {
		return true
	}
	// AzureTLS v1.6.4 flattens request/body timeouts to these exact errors.
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		message := cause.Error()
		if message == "timeout" || message == "read body: timeout" {
			return true
		}
		// AzureTLS also stringifies dial, TLS handshake and automatic-pin
		// errors, losing net.Error. Only accept its known wrappers around
		// Go's exact I/O deadline suffix, never arbitrary "timeout" text.
		if strings.HasSuffix(message, ": i/o timeout") &&
			(strings.HasPrefix(message, "failed to dial: ") ||
				strings.HasPrefix(message, "failed to handshake: ") ||
				strings.HasPrefix(message, "failed to pin: failed to generate pins for ")) {
			return true
		}
	}
	return false
}

func assessmentPageFetchError(err error, status int) error {
	if status > 0 {
		return fmt.Errorf("failed to fetch assessment page: HTTP status %d", status)
	}
	if isAssessmentTimeout(err) {
		return fmt.Errorf("failed to fetch assessment page: timeout; category=%s", assessmentTransportFailureCategory(err))
	}
	return fmt.Errorf("failed to fetch assessment page: transport error (%T); category=%s", err, assessmentTransportFailureCategory(err))
}

// This is diagnostic only: it never decides whether a request can be retried.
// Stages require a known whole-error prefix. Stringified EOF requires an exact
// reason, not arbitrary URL/header text that happens to contain or end in EOF.
func assessmentTransportFailureCategory(err error) string {
	const (
		transport = iota
		dial
		handshake
		pin
		body
	)
	stage, eof := transport, errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		message := cause.Error()
		var detail string
		matched := true
		switch {
		case strings.HasPrefix(message, "failed to dial: "):
			stage, detail = dial, strings.TrimPrefix(message, "failed to dial: ")
		case strings.HasPrefix(message, "failed to handshake: "):
			stage, detail = handshake, strings.TrimPrefix(message, "failed to handshake: ")
		case strings.HasPrefix(message, "failed to pin: "):
			stage = pin
			if rest, ok := strings.CutPrefix(message, "failed to pin: failed to generate pins for "); ok {
				address, reason, found := strings.Cut(rest, ": ")
				host, port, splitErr := net.SplitHostPort(address)
				number, portErr := strconv.Atoi(port)
				if found && splitErr == nil && host != "" && !strings.ContainsAny(host, "/?#@\\ \t\r\n") &&
					portErr == nil && number > 0 && number <= 65535 {
					detail = reason
				}
			}
		case strings.HasPrefix(message, "read body: "):
			stage, detail = body, strings.TrimPrefix(message, "read body: ")
		default:
			matched = false
		}
		if matched {
			eof = eof || detail == "EOF" || detail == "unexpected EOF"
			break
		}
	}
	reason := 0
	if eof {
		reason = 1
	}
	if isAssessmentTimeout(err) {
		reason = 2
	}
	return [5][3]string{
		{"transport_other", "transport_eof", "transport_timeout"},
		{"dial_other", "dial_eof", "dial_timeout"},
		{"handshake_other", "handshake_eof", "handshake_timeout"},
		{"pin_other", "pin_eof", "pin_timeout"},
		{"body_other", "body_eof", "body_timeout"},
	}[stage][reason]
}

func normalizeAssessmentText(text string) string {
	return strings.Join(strings.Fields(assessmentLabels.Replace(text)), " ")
}

// Account totals govern counted-download admission. Generic NexusPHP parsing
// tolerates absent counters, but assessment admission requires both counters to
// be present and unambiguous, including when either legitimately reports zero.
func parseAssessmentAccountTraffic(doc *goquery.Selection, infoText, uploadSelector, downloadSelector string) (int64, int64, error) {
	infoText = strings.Join(strings.Fields(infoText), " ")
	read := func(selector string, label *regexp.Regexp) (int64, error) {
		var text string
		if selector != "" {
			baseSelector := strings.TrimSuffix(strings.TrimSuffix(selector, "@text"), "@after")
			if doc.Find(baseSelector).Length() != 1 {
				return 0, fmt.Errorf("account counter selector is missing or ambiguous")
			}
			text = strings.TrimSpace(util.DomSelectorText(doc, selector))
		} else {
			matches := label.FindAllStringIndex(infoText, -1)
			if len(matches) != 1 {
				return 0, fmt.Errorf("account counter label is missing or ambiguous")
			}
			remainder := strings.TrimSpace(infoText[matches[0][1]:])
			match := assessmentAccountTrafficPrefixRE.FindStringSubmatch(remainder)
			if match == nil {
				// A bare zero also unambiguously reports zero bytes. Nonzero
				// counters require units to avoid accepting a truncated value.
				tail, zero := strings.CutPrefix(remainder, "0")
				tail = strings.TrimSpace(tail)
				uploadLabel, downloadLabel := assessmentAccountUploadRE.FindStringIndex(tail), assessmentAccountDownloadRE.FindStringIndex(tail)
				if zero && (tail == "" || uploadLabel != nil && uploadLabel[0] == 0 || downloadLabel != nil && downloadLabel[0] == 0) {
					text = "0"
				} else {
					return 0, fmt.Errorf("account counter has invalid traffic")
				}
			} else {
				text = match[1]
			}
		}
		if text == "0" {
			return 0, nil
		}
		match := assessmentAccountTrafficRE.FindStringSubmatch(text)
		if match == nil {
			return 0, fmt.Errorf("account counter has invalid traffic")
		}
		value, err := strconv.ParseFloat(strings.ReplaceAll(match[1], ",", ""), 64)
		unitPower := map[byte]int{'b': 0, 'k': 10, 'm': 20, 'g': 30, 't': 40, 'p': 50}[strings.ToLower(match[2])[0]]
		value = math.Ldexp(value, unitPower)
		// Conversion to int64 can saturate instead of returning a parse error.
		// 2^63 is also float64(MaxInt64), so use a strict upper bound.
		if err != nil || math.IsInf(value, 0) || value < 0 || value >= math.Exp2(63) {
			return 0, fmt.Errorf("account counter has invalid traffic")
		}
		return int64(value), nil
	}
	uploaded, err := read(uploadSelector, assessmentAccountUploadRE)
	if err != nil {
		return 0, 0, fmt.Errorf("assessment account upload unavailable: %w", err)
	}
	downloaded, err := read(downloadSelector, assessmentAccountDownloadRE)
	if err != nil {
		return 0, 0, fmt.Errorf("assessment account download unavailable: %w", err)
	}
	return uploaded, downloaded, nil
}

func parseAssessment(doc *goquery.Document, location *time.Location, updatedAt int64) (*site.Assessment, error) {
	if doc == nil {
		return nil, fmt.Errorf("assessment page has no document")
	}
	var blocks []string
	doc.Find("a").Each(func(_ int, selection *goquery.Selection) {
		text := normalizeAssessmentText(selection.Text())
		if assessmentNameRE.MatchString(text) {
			blocks = append(blocks, text)
		}
	})
	if len(blocks) != 1 {
		return nil, fmt.Errorf("expected one assessment banner, found %d", len(blocks))
	}
	text := blocks[0]
	nameMatch := assessmentNameRE.FindStringSubmatch(text)
	name := strings.TrimSpace(nameMatch[1])
	if name == "" {
		return nil, fmt.Errorf("assessment banner has no name")
	}
	timeMatch := assessmentTimeRE.FindStringSubmatch(text)
	if timeMatch == nil {
		return nil, fmt.Errorf("assessment banner has no valid time range")
	}
	if location == nil {
		var err error
		location, err = time.LoadLocation("Asia/Shanghai")
		if err != nil {
			return nil, fmt.Errorf("failed to load assessment timezone: %w", err)
		}
	}
	startsAt, err := time.ParseInLocation("2006-01-02 15:04:05", timeMatch[1], location)
	if err != nil {
		return nil, fmt.Errorf("assessment start time is invalid: %w", err)
	}
	endsAt, err := time.ParseInLocation("2006-01-02 15:04:05", timeMatch[2], location)
	if err != nil {
		return nil, fmt.Errorf("assessment end time is invalid: %w", err)
	}
	if !endsAt.After(startsAt) {
		return nil, fmt.Errorf("assessment end time must follow its start time")
	}
	matches := assessmentMetricRE.FindAllStringSubmatch(text, -1)
	if len(matches) != 4 || len(assessmentIndexRE.FindAllStringIndex(text, -1)) != 4 {
		return nil, fmt.Errorf("assessment banner must contain all four requirements")
	}
	assessment := &site.Assessment{Name: name, StartsAt: startsAt.Unix(), EndsAt: endsAt.Unix(), UpdatedAt: updatedAt}
	seen := make(map[string]bool, 4)
	reportedPassed := true
	for _, match := range matches {
		label, requiredText, currentText := match[1], match[2], match[3]
		reportedPassed = reportedPassed && match[4] == "通过"
		if seen[label] {
			return nil, fmt.Errorf("assessment banner repeats a requirement")
		}
		seen[label] = true
		switch label {
		case "上传增量", "下载增量":
			required, err := parseAssessmentTraffic(requiredText)
			if err != nil || required <= 0 {
				return nil, fmt.Errorf("assessment %s requirement is invalid", label)
			}
			current, err := parseAssessmentTraffic(currentText)
			if err != nil {
				return nil, fmt.Errorf("assessment %s progress is invalid", label)
			}
			if label == "上传增量" {
				assessment.UploadedRequired, assessment.Uploaded = required, current
			} else {
				assessment.DownloadedRequired, assessment.Downloaded = required, current
			}
		case "平均做种时间":
			required, err := parseAssessmentHours(requiredText)
			if err != nil || required <= 0 {
				return nil, fmt.Errorf("assessment seed time requirement is invalid")
			}
			current, err := parseAssessmentHours(currentText)
			if err != nil {
				return nil, fmt.Errorf("assessment seed time progress is invalid")
			}
			assessment.SeedHoursRequired, assessment.SeedHours = required, current
		case "魔力增量":
			required, err := parseAssessmentNumber(requiredText)
			if err != nil || required <= 0 {
				return nil, fmt.Errorf("assessment bonus requirement is invalid")
			}
			current, err := parseAssessmentNumber(currentText)
			if err != nil {
				return nil, fmt.Errorf("assessment bonus progress is invalid")
			}
			assessment.BonusRequired, assessment.Bonus = required, current
		}
	}
	assessment.Requirements = []site.AssessmentRequirement{
		{Key: site.AssessmentRequirementUpload, Required: float64(assessment.UploadedRequired), Current: float64(assessment.Uploaded)},
		{Key: site.AssessmentRequirementDownload, Required: float64(assessment.DownloadedRequired), Current: float64(assessment.Downloaded)},
		{Key: site.AssessmentRequirementSeedHours, Required: assessment.SeedHoursRequired, Current: assessment.SeedHours},
		{Key: site.AssessmentRequirementBonus, Required: assessment.BonusRequired, Current: assessment.Bonus},
	}
	assessment.ReportedPassed = &reportedPassed
	return assessment, nil
}

func parseAssessmentTraffic(text string) (int64, error) {
	value, err := util.RAMInBytes(strings.ReplaceAll(strings.Join(strings.Fields(text), ""), ",", ""))
	if err != nil || value < 0 {
		return 0, fmt.Errorf("invalid assessment traffic")
	}
	return value, nil
}

func parseAssessmentNumber(text string) (float64, error) {
	text = strings.TrimSpace(text)
	if !assessmentNumberRE.MatchString(text) {
		return 0, fmt.Errorf("invalid assessment number")
	}
	return strconv.ParseFloat(strings.ReplaceAll(text, ",", ""), 64)
}

func parseAssessmentHours(text string) (float64, error) {
	match := assessmentHoursRE.FindStringSubmatch(strings.TrimSpace(text))
	if match == nil {
		return 0, fmt.Errorf("invalid assessment hours")
	}
	return parseAssessmentNumber(match[1])
}

func parseAssessmentBonusPerHour(doc *goquery.Document) (float64, error) {
	if doc == nil {
		return 0, fmt.Errorf("bonus page has no document")
	}
	matches := assessmentBonusRE.FindAllStringSubmatch(normalizeAssessmentText(doc.Find("body").Text()), -1)
	if len(matches) != 1 {
		return 0, fmt.Errorf("expected one hourly bonus value, found %d", len(matches))
	}
	return parseAssessmentNumber(matches[0][1])
}

func parseAssessmentHnR(doc *goquery.Document, updatedAt int64) (*site.AssessmentHnR, error) {
	if doc == nil {
		return nil, fmt.Errorf("H&R page has no document")
	}
	var matches [][]string
	invalid := false
	// NexusPHP's header links the three status values to myhr.php. Restrict
	// parsing to that link so unrelated text and claim counters cannot match.
	doc.Find(`a[href="myhr.php"], a[href="/myhr.php"], a[href="./myhr.php"]`).Each(func(_ int, selection *goquery.Selection) {
		text := normalizeAssessmentText(selection.Text())
		if match := assessmentHnRRE.FindStringSubmatch(text); match != nil {
			matches = append(matches, match)
		} else if strings.Contains(text, "/") {
			invalid = true
		}
	})
	if invalid {
		return nil, fmt.Errorf("unrecognized H&R counters")
	}
	if len(matches) != 1 {
		return nil, fmt.Errorf("expected one H&R counter, found %d", len(matches))
	}
	counts := make([]int, 3)
	for index, text := range matches[0][1:] {
		count, err := strconv.Atoi(text)
		if err != nil {
			return nil, fmt.Errorf("invalid H&R counter")
		}
		counts[index] = count
	}
	if counts[2] <= 0 {
		return nil, fmt.Errorf("invalid H&R limit")
	}
	return &site.AssessmentHnR{Inspecting: counts[0], Unreached: counts[1], Limit: counts[2], UpdatedAt: updatedAt}, nil
}
