package nexusphp

import (
	"errors"
	"fmt"
	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"golang.org/x/net/html"
	"regexp"
	"strings"
	"time"
)

type AudiencesProgress struct {
	Deadline             string  `json:"deadline_site_time"`
	UploadRemainingBytes int64   `json:"upload_remaining_bytes"`
	PointsRemaining      float64 `json:"seeding_points_remaining"`
}

func (np *Site) AudiencesProgress(uid string) (AudiencesProgress, error) {
	if !completionID.MatchString(uid) || np.SiteConfig.Url != "https://audiences.me/" {
		return AudiencesProgress{}, errors.New("invalid Audiences URL or UID")
	}
	doc, err := np.getAssessmentPage("userdetails.php?id=" + uid)
	if err != nil {
		return AudiencesProgress{}, errors.New("Audiences profile request failed")
	}
	return parseAudiences(doc, uid)
}

func parseAudiences(doc *goquery.Document, uid string) (AudiencesProgress, error) {
	var p AudiencesProgress
	bad := errors.New("unknown Audiences owner, deadline or newcomer notification")
	if !completionID.MatchString(uid) || doc.Find("input[type=password]").Length() > 0 {
		return p, bad
	}
	links := doc.Find("#nav_block .nowrap a[href*='userdetails.php']")
	if links.Length() != 1 {
		return p, bad
	}
	href := strings.TrimPrefix(links.AttrOr("href", ""), "https://audiences.me/")
	if strings.TrimPrefix(href, "/") != "userdetails.php?id="+uid {
		return p, bad
	}
	doc.Find("script,style").Remove()
	text := audiencesText(doc)
	dates := regexp.MustCompile(`考核信息\s*期限\s*([0-9-]+ [0-9]{2}:[0-9]{2})`).FindAllStringSubmatch(text, -1)
	if len(dates) != 1 || strings.Count(text, "离新人考核结束还有") != 1 {
		return p, bad
	}
	if _, err := time.Parse("2006-01-02 15:04", dates[0][1]); err != nil {
		return p, bad
	}
	m := regexp.MustCompile(`离新人考核结束还有.{1,45}?上传量[：: ]*(?:还需要\s*([0-9,.]+\s*[KMGT]i?B)|已通过)\s*做种积分[：: ]*(?:还需要\s*([0-9,.]+)|已通过)(?: |$)`).FindStringSubmatch(text)
	if m == nil {
		return p, bad
	}
	p.Deadline = dates[0][1]
	var err error
	if m[1] != "" {
		p.UploadRemainingBytes, err = parseAssessmentTraffic(m[1])
		if err != nil {
			return AudiencesProgress{}, bad
		}
	}
	if m[2] != "" {
		p.PointsRemaining, err = parseAssessmentNumber(m[2])
		if err != nil {
			return AudiencesProgress{}, bad
		}
	}
	return p, nil
}

func audiencesText(doc *goquery.Document) string {
	var b strings.Builder
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.TextNode {
			b.WriteString(n.Data)
			b.WriteByte(' ')
		}
		for child := n.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	for _, node := range doc.Find("body").Nodes {
		walk(node)
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

func (np *Site) AudiencesSnapshot() (*site.Assessment, *site.AssessmentHnR, *site.Status, error) {
	uid := np.SiteConfig.AssessmentUID
	if !completionID.MatchString(uid) || np.SiteConfig.Url != "https://audiences.me/" {
		return nil, nil, nil, errors.New("invalid Audiences assessment configuration")
	}
	doc, err := np.getAssessmentPage("userdetails.php?id=" + uid)
	if err != nil {
		return nil, nil, nil, errors.New("Audiences profile unavailable")
	}
	return audiencesSnapshot(doc, uid, util.Now())
}

func audiencesSnapshot(doc *goquery.Document, uid string, now int64) (*site.Assessment, *site.AssessmentHnR, *site.Status, error) {
	p, err := parseAudiences(doc, uid)
	if err != nil {
		return nil, nil, nil, err
	}
	bad := errors.New("incomplete Audiences assessment snapshot")
	text := audiencesText(doc)
	joined := regexp.MustCompile(`加入日期[：: ]+([0-9-]+ [0-9:]+)`).FindAllStringSubmatch(text, -1)
	up, down, trafficErr := parseAudiencesAccountTraffic(doc)
	if len(joined) != 1 || trafficErr != nil || p.UploadRemainingBytes > 68<<30 || p.PointsRemaining > 5555 {
		return nil, nil, nil, fmt.Errorf("%w (dates=%d traffic=%t)", bad, len(joined), trafficErr == nil)
	}
	tz := time.FixedZone("CST", 8*3600)
	start, e1 := time.ParseInLocation("2006-01-02 15:04:05", joined[0][1], tz)
	end, e2 := time.ParseInLocation("2006-01-02 15:04", p.Deadline, tz)
	// Audiences shows three counters, not the ban threshold. The site's
	// published download H&R threshold is ten. Require review for any open counter.
	link := doc.Find(`#nav_block a[href="myhr.php"]`)
	if link.Length() != 1 || strings.Join(strings.Fields(link.Text()), "") != "0/0/0" {
		return nil, nil, nil, errors.New("Audiences H&R requires review")
	}
	h := &site.AssessmentHnR{Limit: 10, UpdatedAt: now}
	if e1 != nil || e2 != nil || !end.After(start) {
		return nil, nil, nil, fmt.Errorf("%w (date=%t deadline=%t traffic=%t)", bad, e1 != nil, e2 != nil, trafficErr != nil)
	}
	passed := false
	a := &site.Assessment{Name: "Audiences 新人考核", StartsAt: start.Unix(), EndsAt: end.Unix(), UpdatedAt: now, UploadedRequired: 68 << 30, Uploaded: (68 << 30) - p.UploadRemainingBytes, BonusRequired: 5555, Bonus: 5555 - p.PointsRemaining, ReportedPassed: &passed}
	a.Requirements = []site.AssessmentRequirement{{Key: site.AssessmentRequirementUpload, Required: float64(a.UploadedRequired), Current: float64(a.Uploaded)}, {Key: site.AssessmentRequirementBonus, Required: a.BonusRequired, Current: a.Bonus}}
	return a, h, &site.Status{UserUploaded: up, UserDownloaded: down}, nil
}

// parseAudiencesAccountTraffic reads the account-wide counters from the
// profile page. The listing page has several similarly named counters, so the
// generic NexusPHP info-block parser can become ambiguous even while the
// profile page remains authoritative.
func parseAudiencesAccountTraffic(doc *goquery.Document) (int64, int64, error) {
	if doc == nil {
		return 0, 0, errors.New("Audiences profile has no document")
	}
	text := audiencesText(doc)
	traffic := regexp.MustCompile(`传输与时间\s*上传量\s*([0-9,.]+\s*[KMGT]i?B)\s*下载量\s*([0-9,.]+\s*[KMGT]i?B)`).FindAllStringSubmatch(text, -1)
	if len(traffic) != 1 {
		return 0, 0, errors.New("Audiences account traffic counters are missing or ambiguous")
	}
	up, err := parseAssessmentTraffic(traffic[0][1])
	if err != nil {
		return 0, 0, fmt.Errorf("Audiences upload counter is invalid: %w", err)
	}
	down, err := parseAssessmentTraffic(traffic[0][2])
	if err != nil {
		return 0, 0, fmt.Errorf("Audiences download counter is invalid: %w", err)
	}
	return up, down, nil
}
