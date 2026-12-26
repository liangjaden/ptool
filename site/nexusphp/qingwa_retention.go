package nexusphp

import (
	"crypto/sha256"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

var qingwaNumericID = regexp.MustCompile(`^[1-9][0-9]{0,15}$`)
var qingwaNumber = regexp.MustCompile(`^(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?$`)
var qingwaTraffic = regexp.MustCompile(`(?i)^([0-9]+(?:\.[0-9]+)?)\s*([KMGTPE]?i?B)$`)
var qingwaJoinDate = regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}`)

// Fresh account-wide counters include traffic reported by other clients.
// No generic cached Status or spendable 蝌蚪 balance substitutes for evidence.
func (np *Site) GetQingwaRetentionSnapshot() (*site.QingwaRetentionSnapshot, error) {
	if !site.QingwaRetentionEnabled(np.SiteConfig) {
		return nil, fmt.Errorf("Qingwa retention is unsupported for this site")
	}
	started := util.Now()
	get := func(path string) (*goquery.Document, error) {
		doc, res, err := util.GetUrlDocWithAzuretls(np.SiteConfig.ParseSiteUrl(path, false), np.HttpClient,
			np.SiteConfig.Cookie, site.GetUa(np), np.HttpHeaders)
		if err != nil || doc == nil || res == nil || res.StatusCode != 200 {
			return nil, fmt.Errorf("Qingwa retention account page is unavailable")
		}
		return doc, nil
	}
	header, err := get("index.php")
	if err != nil {
		return nil, err
	}
	profilePath, fingerprint, err := qingwaOwnProfile(header, np.SiteConfig.Url)
	if err != nil {
		return nil, err
	}
	profile, err := get(profilePath)
	if err != nil {
		return nil, err
	}
	_, profileFingerprint, err := qingwaOwnProfile(profile, np.SiteConfig.Url)
	if err != nil || profileFingerprint != fingerprint {
		return nil, fmt.Errorf("Qingwa authenticated account changed during observation")
	}
	return parseQingwaRetentionProfile(profile, fingerprint, np.Location, started)
}

func qingwaOwnProfile(doc *goquery.Document, origin string) (string, string, error) {
	base, err := url.Parse(origin)
	if err != nil || base.Host == "" || base.User != nil || doc.Find("#info_block").Length() != 1 {
		return "", "", fmt.Errorf("Qingwa own account header is unavailable")
	}
	paths := map[string]bool{}
	invalid := false
	doc.Find(`#info_block a[href*="userdetails.php"]`).Each(func(_ int, a *goquery.Selection) {
		u, e := url.Parse(a.AttrOr("href", ""))
		if e != nil {
			invalid = true
			return
		}
		u = base.ResolveReference(u)
		q := u.Query()
		if !strings.EqualFold(u.Host, base.Host) || u.Scheme != base.Scheme || u.User != nil ||
			u.Path != "/userdetails.php" || u.Fragment != "" || len(q) != 1 || len(q["id"]) != 1 || !qingwaNumericID.MatchString(q.Get("id")) {
			invalid = true
			return
		}
		paths["userdetails.php?id="+q.Get("id")] = true
	})
	if invalid || len(paths) != 1 {
		return "", "", fmt.Errorf("Qingwa own profile identity is unavailable or ambiguous")
	}
	for path := range paths {
		digest := sha256.Sum256([]byte(strings.ToLower(base.Scheme+"://"+base.Host) + "/" + path))
		return path, fmt.Sprintf("%x", digest), nil
	}
	panic("unreachable")
}

func qingwaProfileCell(doc *goquery.Document, labels ...string) (*goquery.Selection, error) {
	var found []*goquery.Selection
	doc.Find("tr").Each(func(_ int, row *goquery.Selection) {
		cells := row.ChildrenFiltered("td,th")
		if cells.Length() != 2 {
			return
		}
		label := strings.TrimSuffix(strings.TrimSpace(cells.First().Text()), ":")
		label = strings.TrimSuffix(label, "：")
		for _, expected := range labels {
			if label == expected {
				found = append(found, cells.Eq(1))
				break
			}
		}
	})
	if len(found) != 1 {
		return nil, fmt.Errorf("Qingwa profile eligibility field is missing or ambiguous")
	}
	return found[0], nil
}

// NexusPHP labels GB/TB use binary units. Include a full display quantum on
// both sides, covering rounding/truncation at strict rank/ratio boundaries.
func qingwaTrafficBounds(text string) (int64, int64, error) {
	m := qingwaTraffic.FindStringSubmatch(strings.TrimSpace(text))
	if m == nil {
		return 0, 0, fmt.Errorf("invalid Qingwa traffic counter")
	}
	v, err := strconv.ParseFloat(m[1], 64)
	unit := strings.ToUpper(strings.ReplaceAll(strings.ToUpper(m[2]), "I", ""))
	power := strings.Index("BKMGTPE", unit[:1]) * 10
	digits := 0
	if _, fraction, ok := strings.Cut(m[1], "."); ok {
		digits = len(fraction)
	}
	quantum := math.Pow10(-digits)
	if unit == "B" && digits == 0 {
		quantum = 0
	}
	low, high := math.Ldexp(max(float64(0), v-quantum), power), math.Ldexp(v+quantum, power)
	if err != nil || math.IsInf(high, 0) || high >= math.Exp2(63) {
		return 0, 0, fmt.Errorf("Qingwa traffic counter exceeds supported limits")
	}
	return int64(math.Floor(low)), int64(math.Ceil(high)), nil
}

func parseQingwaRetentionProfile(doc *goquery.Document, fingerprint string, location *time.Location, now int64) (*site.QingwaRetentionSnapshot, error) {
	s := &site.QingwaRetentionSnapshot{AccountFingerprint: fingerprint, ObservedAt: now}
	if doc.Find("#info_block").Length() != 1 {
		return nil, fmt.Errorf("Qingwa traffic header is unavailable")
	}
	header := strings.Join(strings.Fields(doc.Find("#info_block").Text()), " ")
	for _, counter := range []struct {
		label     *regexp.Regexp
		low, high *int64
	}{
		{assessmentAccountUploadRE, &s.UploadedLower, &s.UploadedUpper},
		{assessmentAccountDownloadRE, &s.DownloadedLower, &s.DownloadedUpper},
	} {
		labels := counter.label.FindAllStringIndex(header, -1)
		if len(labels) != 1 {
			return nil, fmt.Errorf("Qingwa traffic counter is missing or ambiguous")
		}
		value := assessmentAccountTrafficPrefixRE.FindStringSubmatch(strings.TrimSpace(header[labels[0][1]:]))
		if value == nil {
			return nil, fmt.Errorf("Qingwa traffic counter is invalid")
		}
		var err error
		*counter.low, *counter.high, err = qingwaTrafficBounds(value[1])
		if err != nil {
			return nil, err
		}
	}
	points, err := qingwaProfileCell(doc, "做种积分", "做種積分", "这是你的做种积分，多多做种，多多积分！")
	if err != nil {
		return nil, err
	}
	pointText := strings.TrimSpace(points.Text())
	// Only the known update-time suffix is allowed after the complete number.
	if n, suffix, ok := strings.Cut(pointText, "("); ok && strings.HasPrefix(strings.TrimSpace(suffix), "更新时间:") && strings.HasSuffix(suffix, ")") {
		pointText = strings.TrimSpace(n)
	}
	if !qingwaNumber.MatchString(pointText) {
		return nil, fmt.Errorf("Qingwa cumulative seeding points are invalid")
	}
	s.SeedingPoints, err = strconv.ParseFloat(strings.ReplaceAll(pointText, ",", ""), 64)
	if err != nil || math.IsInf(s.SeedingPoints, 0) {
		return nil, fmt.Errorf("Qingwa cumulative seeding points are invalid")
	}
	joined, err := qingwaProfileCell(doc, "加入日期", "注册日期", "註冊日期")
	if err != nil {
		return nil, err
	}
	joinedText := strings.Join(strings.Fields(joined.Text()), " ")
	if exact := joined.Find("[title]"); exact.Length() == 1 {
		joinedText = exact.AttrOr("title", joinedText)
	}
	date := qingwaJoinDate.FindString(joinedText)
	if location == nil {
		location = time.FixedZone("CST", 8*3600)
	}
	joinTime, err := time.ParseInLocation("2006-01-02 15:04:05", date, location)
	if err != nil || joinTime.Unix() <= 0 || joinTime.Unix() > now {
		return nil, fmt.Errorf("Qingwa join date is invalid")
	}
	s.JoinedAt = joinTime.Unix()
	rank, err := qingwaProfileCell(doc, "等级", "等級", "Class")
	if err != nil {
		return nil, err
	}
	rankText := strings.TrimSpace(rank.Text())
	if images := rank.Find("img"); images.Length() > 0 {
		if images.Length() != 1 {
			return nil, fmt.Errorf("Qingwa account rank image is ambiguous")
		}
		// NexusPHP rank icons can expose the class through alt instead of
		// title. An empty title must not hide a valid alt label.
		rankText = strings.TrimSpace(images.AttrOr("title", ""))
		if rankText == "" {
			rankText = strings.TrimSpace(images.AttrOr("alt", ""))
		}
	}
	ranks := map[string]int{"Peasant": 0, "青蛙卵": 0, "User": 1, "蝌蚪": 1, "Power User": 2, "幼蛙": 2, "Elite User": 3, "成蛙": 3,
		"Crazy User": 4, "妙蛙种子": 4, "Insane User": 5, "妙蛙草": 5, "Veteran User": 6, "妙蛙花": 6,
		"Extreme User": 7, "mega妙蛙花": 7, "Ultimate User": 8, "极巨化妙蛙花": 8}
	var ok bool
	s.Rank, ok = ranks[rankText]
	if !ok {
		return nil, fmt.Errorf("Qingwa ordinary account rank is unavailable; special ranks require separate policy")
	}
	return s, nil
}
