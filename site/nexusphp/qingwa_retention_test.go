package nexusphp

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const qingwaTestAccountHeader = `<div id="info_block"><a class="User_Name" href="userdetails.php?id=123">self</a> 蝌蚪: 960,946.9 分享率: 5.000 上传量: 20.000 TB 下载量: 4.001 TB</div>`
const qingwaTestAccountProfile = `<html><body>` + qingwaTestAccountHeader + `<table>
<tr><td class="rowhead">加入日期</td><td>2025-01-01 12:00:00 (1年前)</td></tr>
<tr><td class="rowhead">等级</td><td><img title="Veteran User" src="rank.gif"></td></tr>
<tr><td class="rowhead">做种积分</td><td>640,001.2</td></tr>
</table></body></html>`

func qingwaDoc(t *testing.T, text string) *goquery.Document {
	t.Helper()
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestQingwaRetentionProfileUsesCumulativePointsAndBoundedTraffic(t *testing.T) {
	now := time.Date(2026, 11, 24, 18, 0, 0, 0, time.UTC).Unix()
	s, err := parseQingwaRetentionProfile(qingwaDoc(t, qingwaTestAccountProfile), strings.Repeat("a", 64), nil, now)
	if err != nil || s.Rank != 6 || s.SeedingPoints != 640001.2 || s.DownloadedLower > 4<<40 || s.DownloadedUpper <= s.DownloadedLower ||
		s.UploadedLower >= 20<<40 || s.UploadedUpper <= 20<<40 {
		t.Fatalf("snapshot=%+v err=%v", s, err)
	}
	for _, text := range []string{"-1 GB", "1e3 GB", "NaN TB", "2 TB extra", "999999 EB"} {
		if _, _, err := qingwaTrafficBounds(text); err == nil {
			t.Fatalf("invalid traffic %q accepted", text)
		}
	}
}

// The 2026-11-24 browser recheck showed cumulative points with NBSP padding
// and an update timestamp, independently of the spendable 蝌蚪 balance.
func TestQingwaRetentionProfileParsesRecheckedAccountFields(t *testing.T) {
	const page = `<html><body><div id="info_block">
<a class="User_Name" href="userdetails.php?id=123">self</a>
蝌蚪: 960,946.9 分享率: 32.067 上传量: 5.401 TB 下载量: 172.47 GB
</div><table>
<tr><td class="rowhead">加入日期</td><td>2025-09-23 22:49:49 (<span>1年2月前</span>, 60周)</td></tr>
<tr><td class="rowhead">等级</td><td><img alt="User" title="" src="rank.gif"></td></tr>
<tr><td class="rowhead">蝌蚪</td><td>960,946.9</td></tr>
<tr><td class="rowhead">做种积分</td><td>284,695.8&nbsp;&nbsp; (更新时间: 2026-11-24 17:42:14)</td></tr>
</table></body></html>`
	location := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 11, 24, 18, 34, 45, 0, location).Unix()
	snapshot, err := parseQingwaRetentionProfile(qingwaDoc(t, page), strings.Repeat("a", 64), location, now)
	if err != nil {
		t.Fatal(err)
	}
	wantJoined := time.Date(2025, 9, 23, 22, 49, 49, 0, location).Unix()
	if snapshot.SeedingPoints != 284695.8 || snapshot.Rank != 1 || snapshot.JoinedAt != wantJoined {
		t.Fatalf("rechecked account fields were parsed incorrectly: %+v", snapshot)
	}
	decision, err := site.EvaluateQingwaRetention(snapshot, site.QingwaRetentionState{}, 0, now)
	if err != nil || decision.State.Retained || decision.DaysRemaining != 0 || decision.PointsRemaining < 355304.1 || decision.PointsRemaining > 355304.3 {
		t.Fatalf("rechecked account has incorrect retention progress: %+v, err=%v", decision, err)
	}
}

func TestQingwaRetentionRankImageLabels(t *testing.T) {
	for _, tc := range []struct {
		name, image string
		valid       bool
	}{
		{"title", `<img title="Veteran User">`, true},
		{"alt", `<img alt="Veteran User">`, true},
		{"blank title", `<img title=" " alt="Veteran User">`, true},
		{"unknown title", `<img title="unknown" alt="Veteran User">`, false},
		{"two images", `<img title="Veteran User"><img title="User">`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := strings.Replace(qingwaTestAccountProfile, `<img title="Veteran User" src="rank.gif">`, tc.image, 1)
			snapshot, err := parseQingwaRetentionProfile(qingwaDoc(t, page), strings.Repeat("a", 64), nil, time.Date(2026, 11, 24, 18, 0, 0, 0, time.UTC).Unix())
			if (err == nil) != tc.valid || tc.valid && snapshot.Rank != 6 {
				t.Fatalf("rank=%+v, err=%v", snapshot, err)
			}
		})
	}
}

func TestQingwaRetentionProfileRejectsMissingAndAmbiguousFields(t *testing.T) {
	now := time.Date(2026, 11, 24, 18, 0, 0, 0, time.UTC).Unix()
	for _, name := range []string{"missing points", "duplicate points", "bad points", "missing date", "future date", "special rank", "truncated profile", "duplicate upload"} {
		t.Run(name, func(t *testing.T) {
			page := qingwaTestAccountProfile
			switch name {
			case "missing points":
				page = strings.Replace(page, "做种积分", "钱包余额", 1)
			case "duplicate points":
				page = strings.Replace(page, "</table>", `<tr><td>做种积分</td><td>640001</td></tr></table>`, 1)
			case "bad points":
				page = strings.Replace(page, "640,001.2", "640001junk", 1)
			case "missing date":
				page = strings.Replace(page, "加入日期", "其他", 1)
			case "future date":
				page = strings.Replace(page, "2025-01-01", "2027-01-01", 1)
			case "special rank":
				page = strings.Replace(page, "Veteran User", "VIP", 1)
			case "truncated profile":
				page = `<html><body>` + qingwaTestAccountHeader + `<h1>self</h1></body></html>`
			case "duplicate upload":
				page = strings.Replace(page, "分享率:", "上传量: 20 TB 分享率:", 1)
			}
			if _, err := parseQingwaRetentionProfile(qingwaDoc(t, page), strings.Repeat("a", 64), nil, now); err == nil {
				t.Fatal("partial profile was accepted")
			}
		})
	}
}

func TestQingwaOwnProfileIsOriginBoundAndPrivate(t *testing.T) {
	for _, name := range []string{"valid", "absolute", "foreign", "duplicate id", "two accounts", "wrong path"} {
		t.Run(name, func(t *testing.T) {
			header := qingwaTestAccountHeader
			switch name {
			case "absolute":
				header = strings.Replace(header, `href="userdetails.php`, `href="https://www.qingwapt.com/userdetails.php`, 1)
			case "foreign":
				header = strings.Replace(header, `href="userdetails.php`, `href="https://foreign.invalid/userdetails.php`, 1)
			case "duplicate id":
				header = strings.Replace(header, "id=123", "id=123&amp;id=456", 1)
			case "two accounts":
				header = strings.Replace(header, "</div>", `<a href="userdetails.php?id=456">other</a></div>`, 1)
			case "wrong path":
				header = strings.Replace(header, "userdetails.php", "other.php", 1)
			}
			path, account, err := qingwaOwnProfile(qingwaDoc(t, header), "https://www.qingwapt.com/")
			valid := name == "valid" || name == "absolute"
			if (err == nil) != valid || valid && (path != "userdetails.php?id=123" || len(account) != 64 || strings.Contains(account, "userdetails")) {
				t.Fatal(path, account, err)
			}
		})
	}
}

func TestQingwaSnapshotIsFreshAndRejectsAccountSwitch(t *testing.T) {
	for _, change := range []bool{false, true} {
		t.Run(fmt.Sprint(change), func(t *testing.T) {
			var calls []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls = append(calls, r.URL.Path)
				page := qingwaTestAccountHeader
				if r.URL.Path == "/userdetails.php" {
					page = qingwaTestAccountProfile
					if change {
						page = strings.ReplaceAll(page, "id=123", "id=456")
					}
				}
				io.WriteString(w, page)
			}))
			defer server.Close()
			instance, err := NewSite("custom-name", &config.SiteConfigStruct{Type: "qingwa", Url: server.URL + "/"}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			provider := instance.(site.QingwaRetentionSource)
			_, err = provider.GetQingwaRetentionSnapshot()
			if (err != nil) != change {
				t.Fatal(err)
			}
			if !change {
				if _, err = provider.GetQingwaRetentionSnapshot(); err != nil {
					t.Fatal(err)
				}
				if len(calls) != 4 {
					t.Fatal("account evidence was cached", calls)
				}
			}
		})
	}
}
