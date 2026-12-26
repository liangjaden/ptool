package nexusphp

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strings"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"golang.org/x/net/html/charset"
)

var completionTranslations = strings.NewReplacer("系統", "系统", "通過", "通过", "發信人", "发信人", "發送者", "发送者", "來自", "来自")
var completionID = regexp.MustCompile(`^[1-9][0-9]{0,11}$`)

func completionText(s string) string {
	return normalizeAssessmentText(completionTranslations.Replace(s))
}

func completionURL(raw string, base *url.URL) (*url.URL, bool) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, false
	}
	u = base.ResolveReference(u)
	return u, u.Scheme == base.Scheme && u.Host == base.Host && u.User == nil &&
		u.Opaque == "" && u.RawPath == "" && !u.ForceQuery && u.Fragment == ""
}

func completionOwner(doc *goquery.Document, base *url.URL) string {
	if doc == nil || doc.Find("#info_block").Length() != 1 || doc.Find(`input[type="password"], form[action*="takelogin"]`).Length() != 0 {
		return ""
	}
	ids := map[string]bool{}
	doc.Find("#info_block a[href]").Each(func(_ int, a *goquery.Selection) {
		u, ok := completionURL(a.AttrOr("href", ""), base)
		if !ok || u.Path != "/userdetails.php" {
			return
		}
		q, err := url.ParseQuery(u.RawQuery)
		ubitsHash := base.Hostname() == "ubits.club" && len(q) == 2 && len(q["hash"]) == 1 && q.Get("hash") != ""
		if err == nil && (len(q) == 1 || ubitsHash) && len(q["id"]) == 1 && completionID.MatchString(q.Get("id")) {
			ids[q.Get("id")] = true
		}
	})
	if len(ids) == 1 {
		for id := range ids {
			return id
		}
	}
	return ""
}

// A malformed or new active exam always takes precedence over historical mail.
func hasAssessmentMarkup(doc *goquery.Document) bool {
	if doc == nil {
		return true
	}
	// A changed banner container must not let an older receipt override a new
	// assessment merely because the numeric parser no longer recognizes it.
	body := normalizeAssessmentText(doc.Find("body").Text())
	if strings.Contains(body, "考核时间") || strings.Contains(body, "考核指标") {
		return true
	}
	found := false
	doc.Find("a").Each(func(_ int, a *goquery.Selection) {
		text := normalizeAssessmentText(a.Text())
		if assessmentNameRE.MatchString(text) || strings.Contains(text, "考核时间") || strings.Contains(text, "考核指标") {
			found = true
		}
	})
	return found
}

func (np *Site) assessmentFromPage(doc *goquery.Document, now int64) (*site.Assessment, error) {
	a, err := parseAssessmentForSite(doc, np.Location, np.assessmentSiteKind(), now)
	if err != nil && hasAssessmentMarkup(doc) {
		return nil, err
	}
	base, urlErr := url.Parse(np.SiteConfig.Url)
	if urlErr != nil {
		return nil, fmt.Errorf("assessment origin unavailable")
	}
	owner := completionOwner(doc, base)
	if owner == "" {
		if err != nil {
			return nil, fmt.Errorf("authenticated assessment observation unavailable")
		}
		// A numeric snapshot can still be shown if an adapter cannot establish
		// account identity; it can never graduate without a delayed recheck.
		copy := *a
		return &copy, nil
	}
	observation := site.AssessmentObservation{Current: a, BannerAbsent: err != nil, ObservedAt: now}
	return site.TrackAssessment(config.ConfigDir, np.Name+"\x00"+base.String()+"\x00"+owner, observation, func() (int64, error) {
		pass, err := np.completedAssessmentFromMail(doc, now)
		if err != nil {
			return 0, err
		}
		return pass.FinalizedAt, nil
	})
}

func parseAssessmentForSite(doc *goquery.Document, location *time.Location, kind string, now int64) (*site.Assessment, error) {
	switch kind {
	case "ubits":
		return parseUBitsAssessment(doc, location, now)
	case "hdhome":
		return parseHDHomeAssessment(doc, location, now)
	default:
		return parseAssessment(doc, location, now)
	}
}

func (np *Site) assessmentFromPageForSite(doc *goquery.Document, now int64) (*site.Assessment, error) {
	return np.assessmentFromPage(doc, now)
}

// Follow only the actual authenticated inbox and its actual message link.
// Never send, delete, forward, redeem or guess a route from page text.
func (np *Site) completedAssessmentFromMail(index *goquery.Document, now int64) (*site.Assessment, error) {
	fail := func(phase string) (*site.Assessment, error) {
		return nil, fmt.Errorf("official completed assessment notification unavailable: %s", phase)
	}
	base, err := url.Parse(np.SiteConfig.Url)
	if err != nil {
		return fail("invalid_origin")
	}
	owner := completionOwner(index, base)
	if owner == "" {
		return fail("account_identity")
	}
	var inbox *url.URL
	index.Find("#info_block a[href]").Each(func(_ int, a *goquery.Selection) {
		u, ok := completionURL(a.AttrOr("href", ""), base)
		if ok && u.Path == "/messages.php" && u.RawQuery == "" {
			inbox = u
		}
	})
	if inbox == nil {
		return fail("inbox_link")
	}
	mail, err := np.getCompletionPage(inbox.String())
	if err != nil || completionOwner(mail, base) != owner {
		return fail("inbox_read_or_identity")
	}
	message, sentAt := completionMessage(mail, base, np.Location, now)
	if message == nil {
		return fail("system_message_or_date")
	}
	detail, err := np.getCompletionPage(message.String())
	if err != nil || completionOwner(detail, base) != owner {
		return fail("message_read_or_identity")
	}
	if !completionMessagePassed(detail) {
		return fail("pass_verdict")
	}
	passed := true
	return &site.Assessment{Name: "newcomer", FinalizedAt: sentAt, ReportedPassed: &passed, UpdatedAt: now}, nil
}

func completionMessage(mail *goquery.Document, base *url.URL, location *time.Location, now int64) (*url.URL, int64) {
	if location == nil {
		location, _ = time.LoadLocation("Asia/Shanghai")
	}
	var selected *url.URL
	var newest int64
	selectedPassed := false
	ambiguous := false
	invalidCandidate := false
	mail.Find("a[href]").Each(func(_ int, a *goquery.Selection) {
		label := completionText(a.Text())
		if len([]rune(label)) > 100 || !strings.Contains(label, "考核") {
			return
		}
		u, ok := completionURL(a.AttrOr("href", ""), base)
		if !ok || u.Path != "/messages.php" {
			return
		}
		q, err := url.ParseQuery(u.RawQuery)
		if err != nil || len(q) != 2 || len(q["action"]) != 1 || len(q["id"]) != 1 ||
			q.Get("action") != "viewmessage" || !completionID.MatchString(q.Get("id")) {
			return
		}
		row := a.Closest("tr")
		system := false
		row.ChildrenFiltered("td").Each(func(_ int, cell *goquery.Selection) {
			if completionText(cell.Text()) == "系统" && cell.Find("a[href]").Length() == 0 {
				system = true
			}
		})
		if !system {
			return
		}
		dates := map[int64]bool{}
		row.Find("[title]").Each(func(_ int, cell *goquery.Selection) {
			v := cell.AttrOr("title", "")
			parsed, err := time.ParseInLocation("2006-01-02 15:04:05", v, location)
			if err == nil && parsed.Format("2006-01-02 15:04:05") == v && parsed.Unix() > 0 && parsed.Unix() <= now {
				dates[parsed.Unix()] = true
			}
		})
		if len(dates) != 1 {
			invalidCandidate = true
			return
		}
		for at := range dates {
			if at > newest {
				selected, newest, ambiguous = u, at, false
				selectedPassed = strings.Contains(label, "考核") && strings.Contains(label, "通过") && !strings.Contains(label, "未通过") && !strings.Contains(label, "失败")
			} else if at == newest && selected != nil && selected.String() != u.String() {
				ambiguous = true
			}
		}
	})
	if ambiguous || invalidCandidate || !selectedPassed {
		return nil, 0
	}
	return selected, newest
}

func completionMessagePassed(doc *goquery.Document) bool {
	// Tighten against the observed official notification; unrelated text in
	// navigation, forum titles or a user's message must never establish a pass.
	text := completionText(doc.Find("body").Text())
	if strings.Contains(text, "未通过") || strings.Contains(text, "失败") {
		return false
	}
	return strings.Contains(text, "新手考核") && strings.Contains(text, "考核通过") &&
		strings.Contains(text, "恭喜") && strings.Contains(text, "完成")
}

// Inbox verification must not follow redirects or let a redirected request carry
// this account's explicit Cookie header to another origin.
func (np *Site) getCompletionPage(target string) (*goquery.Document, error) {
	return fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
		res, err := np.HttpClient.Do(&azuretls.Request{Method: "GET", Url: target, NoCookie: true, DisableRedirects: true, IgnoreBody: true,
			OrderedHeaders: util.GetHttpReqHeaders(np.GetDefaultHttpHeaders(), np.SiteConfig.Cookie, site.GetUa(np))})
		if err != nil || res == nil {
			return nil, res, err
		}
		defer res.CloseBody()
		if res.StatusCode != 200 {
			return nil, res, nil
		}
		raw, err := io.ReadAll(io.LimitReader(res.RawBody, 2*1024*1024+1))
		if err != nil {
			return nil, res, err
		}
		if len(raw) > 2*1024*1024 {
			return nil, res, fmt.Errorf("notification page exceeds size limit")
		}
		reader, err := charset.NewReader(bytes.NewReader(raw), res.Header.Get("content-type"))
		if err != nil {
			return nil, res, err
		}
		doc, err := goquery.NewDocumentFromReader(reader)
		return doc, res, err
	}, false, time.Sleep, np.closeAssessmentIdleConnections)
}
