package nexusphp

import (
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/site"
)

const audiencesOfficialPage = "torrents.php?hometeam=1&team19=1&team21=1&team20=1&team22=1&team23=1&team24=1&incldead=1&spstate=2"

func (np *Site) audiencesCandidates(pages int) ([]*site.Torrent, error) {
	if pages < 1 || pages > 10 || np.SiteConfig.Url != "https://audiences.me/" {
		return nil, errors.New("invalid Audiences scan")
	}
	// Bound the initial probe to one page, including the final promotion recheck.
	doc, err := np.getAssessmentPage(audiencesOfficialPage)
	if err != nil {
		return nil, err
	}
	return parseAudiencesCandidates(doc, np.SiteConfig.AssessmentUID)
}

var audiencesExpiry = regexp.MustCompile(`剩余时间[：:]\s*<b><span title="([0-9-]+ [0-9:]+)">`)
var audiencesBlocked = regexp.MustCompile(`(?i)H\s*&\s*R|零魔|付费|收费|中性|黑种|hit.and.run`)

func parseAudiencesCandidates(doc *goquery.Document, uid string) ([]*site.Torrent, error) {
	owner := doc.Find("#nav_block .nowrap a[href*='userdetails.php']")
	rows := doc.Find("td.torrents-box")
	if !completionID.MatchString(uid) || owner.Length() != 1 || owner.AttrOr("href", "") != "userdetails.php?id="+uid || rows.Length() == 0 {
		return nil, errors.New("unverified Audiences list")
	}
	tz := time.FixedZone("CST", 8*3600)
	var out []*site.Torrent
	seen := map[string]bool{}
	rows.Each(func(_ int, box *goquery.Selection) {
		row := box.Parent()
		if row.Find("td.torrents-box").Length() != 1 || row.Find(".torrent-progress-cell[title='未下载']").Length() != 1 || box.Find(".tags.tgf[title='官方资源']").Length() != 1 || strings.TrimSpace(box.Find(".tags.tgf").Text()) != "官方" {
			return
		}
		link := box.Find("a.torrent-title-link")
		u, e := url.Parse(link.AttrOr("href", ""))
		if e != nil || link.Length() != 1 || u.IsAbs() || u.Host != "" || u.Path != "details.php" {
			return
		}
		id := u.Query().Get("id")
		if !completionID.MatchString(id) || len(u.Query()["id"]) != 1 {
			return
		}
		if seen[id] {
			seen[id+"!"] = true
			return
		}
		seen[id] = true
		free := box.Find("img.pro_free[alt=Free]")
		if free.Length() != 1 || box.Find("img[class*='pro_']").Length() != 1 {
			return
		}
		blocked := audiencesBlocked.MatchString(row.Text())
		row.Find("[title], [alt], [class]").Each(func(_ int, n *goquery.Selection) {
			if audiencesBlocked.MatchString(n.AttrOr("title", "")+n.AttrOr("alt", "")) || n.HasClass("hr") || n.HasClass("thr") || n.HasClass("paid") {
				blocked = true
			}
		})
		if blocked {
			return
		}
		m := audiencesExpiry.FindAllStringSubmatch(free.AttrOr("onmouseover", ""), -1)
		if len(m) != 1 {
			return
		}
		end, e1 := time.ParseInLocation("2006-01-02 15:04:05", m[0][1], tz)
		added, e2 := time.ParseInLocation("2006-01-02 15:04:05", row.Find(".torrent-time-cell span").AttrOr("title", ""), tz)
		size, e3 := parseAssessmentTraffic(row.Find(".torrent-size-cell").Text())
		seeds, e4 := strconv.ParseInt(strings.TrimSpace(row.Find(".torrent-seeders-cell").Text()), 10, 64)
		leeches, e5 := strconv.ParseInt(strings.TrimSpace(row.Find(".torrent-leechers-cell").Text()), 10, 64)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil || seeds < 1 || leeches < 0 || size <= 0 || !end.After(added) {
			return
		}
		out = append(out, &site.Torrent{Id: id, Name: strings.TrimSpace(link.Text()), Time: added.Unix(), Size: size, Seeders: seeds, Leechers: leeches, UploadMultiplier: 1, DownloadMultiplier: 0, DiscountEndTime: end.Unix(), Tags: []string{"audiences-official"}})
	})
	for _, t := range out {
		if seen[t.Id+"!"] {
			return nil, errors.New("duplicate Audiences candidate")
		}
	}
	return out, nil
}
