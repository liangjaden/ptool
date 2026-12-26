package nexusphp

import (
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"

	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

func (np *Site) getQingwaProgressPage(path string) (*goquery.Document, string, error) {
	if !site.QingwaRetentionEnabled(np.SiteConfig) {
		return nil, "", fmt.Errorf("Qingwa progression is unsupported")
	}
	doc, res, err := util.GetUrlDocWithAzuretls(np.SiteConfig.ParseSiteUrl(path, false), np.HttpClient, np.SiteConfig.Cookie, site.GetUa(np), np.HttpHeaders)
	if err != nil || res == nil || res.StatusCode != 200 || doc == nil {
		return nil, "", fmt.Errorf("Qingwa progression page is unavailable")
	}
	_, account, err := qingwaOwnProfile(doc, np.SiteConfig.Url)
	if err != nil {
		return nil, "", fmt.Errorf("Qingwa progression page requires a valid authenticated account")
	}
	return doc, account, nil
}

func (np *Site) GetQingwaProgressSnapshot() (*site.QingwaProgressSnapshot, error) {
	account, err := np.GetQingwaRetentionSnapshot()
	if err != nil {
		return nil, err
	}
	bonus, fingerprint, err := np.getQingwaProgressPage("mybonus.php")
	if err != nil {
		return nil, err
	}
	if fingerprint != account.AccountFingerprint {
		return nil, fmt.Errorf("Qingwa account changed while reading points rate")
	}
	s := &site.QingwaProgressSnapshot{QingwaRetentionSnapshot: account}
	if err = parseQingwaPointsRate(bonus, s); err != nil {
		return nil, err
	}
	return s, nil
}

func parseQingwaPointsRate(doc *goquery.Document, s *site.QingwaProgressSnapshot) error {
	var found []*goquery.Selection
	doc.Find("table").Each(func(_ int, table *goquery.Selection) {
		rows := table.ChildrenFiltered("tbody").ChildrenFiltered("tr")
		if rows.Length() != 2 {
			return
		}
		cells := rows.First().ChildrenFiltered("td,th")
		if cells.Length() < 3 {
			return
		}
		if strings.Contains(cells.Text(), "有效保种体积") && strings.Contains(cells.Text(), "做种积分") {
			found = append(found, rows)
		}
	})
	if len(found) != 1 {
		return fmt.Errorf("Qingwa reward table is missing or ambiguous")
	}
	head, values := found[0].First().ChildrenFiltered("td,th"), found[0].Last().ChildrenFiltered("td,th")
	if head.Length() != values.Length() {
		return fmt.Errorf("Qingwa reward columns changed")
	}
	fields := map[string]string{}
	head.Each(func(i int, c *goquery.Selection) {
		key := strings.Join(strings.Fields(c.Text()), "")
		if _, duplicate := fields[key]; duplicate {
			fields[key] = ""
		} else {
			fields[key] = strings.TrimSpace(values.Eq(i).Text())
		}
	})
	number := func(key string) (float64, error) {
		v := fields[key]
		if !qingwaNumber.MatchString(v) {
			return 0, fmt.Errorf("Qingwa reward counter is invalid")
		}
		f, e := strconv.ParseFloat(strings.ReplaceAll(v, ",", ""), 64)
		if e != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
			return 0, fmt.Errorf("Qingwa reward counter is invalid")
		}
		return f, nil
	}
	var err error
	if s.PointsPerHour, err = number("做种积分"); err != nil {
		return err
	}
	if s.BonusFactor, err = number("B值"); err != nil || s.BonusFactor <= 0 || s.BonusFactor > 2.5 {
		return fmt.Errorf("Qingwa B factor is invalid")
	}
	if s.EffectiveSeedBytes, err = util.RAMInBytes(fields["有效保种体积"]); err != nil || s.EffectiveSeedBytes < 0 {
		return fmt.Errorf("Qingwa effective seed volume is invalid")
	}
	if s.RollingUpload, err = util.RAMInBytes(fields["U"]); err != nil || s.RollingUpload < 0 {
		return fmt.Errorf("Qingwa rolling upload is invalid")
	}
	if s.RollingDownload, err = util.RAMInBytes(fields["D"]); err != nil || s.RollingDownload < 0 {
		return fmt.Errorf("Qingwa rolling download is invalid")
	}
	expected := float64(s.EffectiveSeedBytes) / (1 << 30) * 0.03 * s.BonusFactor
	if math.Abs(expected-s.PointsPerHour) > max(0.1, expected*0.01) {
		return fmt.Errorf("Qingwa points rate disagrees with its verified volume/B formula")
	}
	return nil
}

// Oldest mature resources and the site's compressed CSWEB catalog provide
// both charged and free candidates under the existing one-GiB size ceiling.
// Advance the bounded cursor each scheduled cycle; never crawl the full site.
func (np *Site) GetQingwaProgressCandidates(page int) ([]*site.QingwaProgressCandidate, error) {
	if page < 0 || page > 10000 {
		return nil, fmt.Errorf("invalid Qingwa discovery cursor")
	}
	var out []*site.QingwaProgressCandidate
	for _, path := range []string{
		"torrents.php?incldead=1&sort=4&type=asc&page=" + strconv.Itoa(page),
		"torrents.php?incldead=1&search=CSWEB&search_area=0&sort=5&type=asc&page=" + strconv.Itoa(page),
	} {
		rows, err := np.qingwaProgressRows(path)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func (np *Site) qingwaProgressRows(path string) ([]*site.QingwaProgressCandidate, error) {
	u, err := url.Parse(path)
	if err != nil || u.IsAbs() || u.Host != "" || u.Path != "torrents.php" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid Qingwa catalog source")
	}
	doc, account, err := np.getQingwaProgressPage(path)
	if err != nil {
		return nil, err
	}
	observed := util.Now()
	rows, err := np.parseTorrentsFromDoc(doc, observed)
	if err != nil {
		return nil, fmt.Errorf("Qingwa candidate catalog cannot be parsed: %w", err)
	}
	if doc.Find("table.torrents").Length() < 1 {
		// Search pages can legitimately return no listing table. Treat the
		// bounded page as empty and let the next source/cursor continue.
		return []*site.QingwaProgressCandidate{}, nil
	}
	zero := map[string]bool{}
	downloads := map[string]float64{}
	uploads := map[string]float64{}
	doc.Find("table.torrents tr").Each(func(_ int, row *goquery.Selection) {
		noPoints := row.Find(`span:contains("零魔"),[title*="零魔"],.pro_neutral,[title*="中性"]`).Length() > 0
		multiplier := float64(1)
		up := float64(1)
		row.Find("[alt],[title]").Each(func(_ int, badge *goquery.Selection) {
			for _, attribute := range []string{"alt", "title"} {
				switch strings.ToLower(strings.TrimSpace(badge.AttrOr(attribute, ""))) {
				case "50%", "50%下载", "50%下載", "halfdown":
					multiplier = min(multiplier, 0.5)
				case "30%", "30%下载", "30%下載", "thirtypercent":
					multiplier = min(multiplier, 0.3)
				case "2x 50%", "2x50%":
					multiplier = min(multiplier, 0.5)
					up = 2
				case "2x", "2x上传", "2x上傳", "2x free", "2xfree":
					up = 2
				}
			}
		})
		row.Find(`a[href*="details.php?"]`).Each(func(_ int, a *goquery.Selection) {
			u, e := url.Parse(a.AttrOr("href", ""))
			if e == nil && qingwaNumericID.MatchString(u.Query().Get("id")) {
				id := u.Query().Get("id")
				zero[id] = zero[id] || noPoints
				if previous, ok := downloads[id]; !ok || multiplier < previous {
					downloads[id] = multiplier
				}
				uploads[id] = max(uploads[id], up)
			}
		})
	})
	var out []*site.QingwaProgressCandidate
	for _, row := range rows {
		if !qingwaNumericID.MatchString(row.ID()) {
			// Theme summary rows and nested recommendation blocks can be
			// returned by the generic NexusPHP parser. They are not candidates.
			continue
		}
		if row.DownloadMultiplier != 0 {
			if multiplier, ok := downloads[row.ID()]; ok {
				row.DownloadMultiplier = multiplier
			}
		}
		row.UploadMultiplier = max(row.UploadMultiplier, uploads[row.ID()])
		out = append(out, &site.QingwaProgressCandidate{Torrent: row, AccountFingerprint: account, ListingPath: path, ObservedAt: observed, ZeroPoints: zero[row.ID()] || row.Seeders > 50 && (row.Snatched == 0 || float64(row.Seeders)/float64(row.Snatched) >= 3)})
	}
	return out, nil
}

func (np *Site) RefreshQingwaProgressCandidate(c *site.QingwaProgressCandidate) (*site.QingwaProgressCandidate, error) {
	if c == nil || c.Torrent == nil {
		return nil, fmt.Errorf("missing Qingwa candidate")
	}
	rows, err := np.qingwaProgressRows(c.ListingPath)
	if err != nil {
		return nil, err
	}
	var found []*site.QingwaProgressCandidate
	for _, row := range rows {
		if row.Torrent.ID() == c.Torrent.ID() {
			found = append(found, row)
		}
	}
	if len(found) == 0 && c.Torrent.Name != "" && len(c.Torrent.Name) <= 512 {
		query := url.Values{"incldead": {"1"}, "search": {c.Torrent.Name}, "search_area": {"0"}}
		searched, searchErr := np.qingwaProgressRows("torrents.php?" + query.Encode())
		if searchErr != nil {
			return nil, searchErr
		}
		for _, row := range searched {
			if row.Torrent.ID() == c.Torrent.ID() {
				found = append(found, row)
			}
		}
	}
	if len(found) != 1 {
		return nil, fmt.Errorf("Qingwa candidate moved or changed during verification")
	}
	if found[0].AccountFingerprint != c.AccountFingerprint {
		return nil, fmt.Errorf("Qingwa candidate account changed")
	}
	return found[0], nil
}
