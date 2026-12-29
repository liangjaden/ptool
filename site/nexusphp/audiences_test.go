package nexusphp

import (
	"github.com/PuerkitoBio/goquery"
	"strings"
	"testing"
)

func TestAudiencesNotification(t *testing.T) {
	const fixture = `<div id="nav_block"><span class="nowrap"><a href="userdetails.php?id=123">user</a></span><a class="site-userbar__notify-item" href="userdetails.php?id=123">通知</a></div><div>爆米花 777 做种积分 0 考核信息 期限 2027-01-21 22:42 上传量 68GB</div><div>离新人考核结束还有 29天 <b>上传量</b>还需要 68.00 GB <b>做种积分</b>还需要 5555</div>`
	for _, tc := range []struct {
		from, to string
		ok       bool
	}{
		{"777", "888", true}, {"还需要 68.00 GB", "已通过", true}, {"id=123", "id=234", false}, {"还需要 5555", "", false}, {"考核信息", "", false}, {"离新人", "离新人考核结束还有 离新人", false},
	} {
		doc, err := goquery.NewDocumentFromReader(strings.NewReader(strings.Replace(fixture, tc.from, tc.to, 1)))
		if err != nil {
			t.Fatal(err)
		}
		p, err := parseAudiences(doc, "123")
		if (err == nil) != tc.ok || tc.ok && (p.PointsRemaining != 5555 || p.Deadline != "2027-01-21 22:42" || tc.to != "已通过" && p.UploadRemainingBytes != 68<<30) {
			t.Errorf("%+v: %+v %v", tc, p, err)
		}
	}
}

func TestAudiencesAssessmentSnapshot(t *testing.T) {
	const profile = `<div id="nav_block"><span class="nowrap"><a href="userdetails.php?id=123">user</a></span><a href="myhr.php">0/0/0</a></div>
 加入日期：2026-12-22 22:42:41 传输与时间 上传量 1 GB 下载量 0 KB 爆米花 3000 考核信息 期限 2027-01-21 22:42 离新人考核结束还有 29天 上传量 还需要 67 GB 做种积分 还需要 5555`
	a, h, s, e := audiencesSnapshot(newSiteAssessmentDoc(t, profile), "123", 1800000000)
	if e != nil || !a.Valid() || a.Complete() || h.Limit != 10 || s.UserUploaded != 1<<30 || a.Uploaded != 1<<30 || a.Bonus != 0 {
		t.Fatal(a, h, s, e)
	}
	if _, _, _, e := audiencesSnapshot(newSiteAssessmentDoc(t, strings.Replace(profile, "0/0/0", "0/0/1", 1)), "123", 1800000000); e == nil {
		t.Fatal("nonzero counters need review")
	}
}

func TestAudiencesAccountTrafficProfileFallback(t *testing.T) {
	profile := `<div id="nav_block"><a href="userdetails.php?id=123">user</a></div>
传输与时间 上传量 1.25 TiB 下载量 2.5 GiB`
	doc := newSiteAssessmentDoc(t, profile)
	up, down, err := parseAudiencesAccountTraffic(doc)
	if err != nil || up != int64(1.25*float64(1<<40)) || down != int64(2.5*float64(1<<30)) {
		t.Fatalf("profile traffic fallback failed: up=%d down=%d err=%v", up, down, err)
	}
}

func TestAudiencesCandidates(t *testing.T) {
	const page = `<div id="nav_block"><span class="nowrap"><a href="userdetails.php?id=123">name</a></span></div>
 <table><tr><td class="torrents-box"><a class="torrent-title-link" href="details.php?id=19&amp;hit=1">title</a>
 <img class="pro_free" alt="Free" onmouseover="剩余时间：&lt;b&gt;&lt;span title=&quot;2026-12-24 12:00:00&quot;&gt;">
 <span class="tags tgf" title="官方资源">官方</span></td>
 <td class="torrent-progress-cell" title="未下载"></td><td class="torrent-time-cell"><span title="2026-12-22 12:00:00"></span></td>
 <td class="torrent-size-cell">5.77 GB</td><td class="torrent-seeders-cell">1</td><td class="torrent-leechers-cell">42</td></tr></table>`
	for _, change := range [][2]string{{"title</a>", "title</a>"}, {"官方资源", "普通"}, {"未下载", "已下载"}, {"剩余时间", "未知"}, {"pro_free", "pro_half"}, {"title</a>", "H&amp;R</a>"}, {"title</a>", "零魔</a>"}} {
		rows, err := parseAudiencesCandidates(newSiteAssessmentDoc(t, strings.Replace(page, change[0], change[1], 1)), "123")
		if err != nil || (len(rows) == 1) != (change[0] == change[1]) {
			t.Fatal(change, rows, err)
		}
	}
}
