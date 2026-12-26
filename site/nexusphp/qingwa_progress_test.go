package nexusphp

import (
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const qingwaBonusTable = `<html><body>` + qingwaTestAccountHeader + `<h1>每小时获得的合计蝌蚪</h1><table><tbody>
<tr><td>有效保种体积</td><td>U</td><td>D</td><td>B 值</td><td>做种积分</td><td>合计</td></tr>
<tr><td>1.379 TB</td><td>3.626 GB</td><td>0.000 GB</td><td>0.995</td><td>42.141</td><td>140.684</td></tr>
</tbody></table></body></html>`

func TestQingwaPointsRateSeparatesCumulativePointsFromMagic(t *testing.T) {
	s := &site.QingwaProgressSnapshot{}
	if err := parseQingwaPointsRate(qingwaDoc(t, qingwaBonusTable), s); err != nil {
		t.Fatal(err)
	}
	if s.PointsPerHour != 42.141 || s.BonusFactor != 0.995 || s.EffectiveSeedBytes <= 1<<40 || s.RollingDownload != 0 {
		t.Fatal(s)
	}
	for _, name := range []string{"missing", "duplicate", "magic substituted", "invalid B", "columns changed"} {
		t.Run(name, func(t *testing.T) {
			page := qingwaBonusTable
			switch name {
			case "missing":
				page = strings.Replace(page, "做种积分", "其他", 1)
			case "duplicate":
				page = strings.Replace(page, "</body>", qingwaBonusTable+"</body>", 1)
			case "magic substituted":
				page = strings.Replace(page, "42.141", "140.684", 1)
			case "invalid B":
				page = strings.Replace(page, "0.995", "NaN", 1)
			case "columns changed":
				page = strings.Replace(page, "<td>B 值</td>", "", 1)
			}
			if err := parseQingwaPointsRate(qingwaDoc(t, page), &site.QingwaProgressSnapshot{}); err == nil {
				t.Fatal("invalid points evidence accepted")
			}
		})
	}
}

func qingwaProgressListing(badge string) string {
	return `<html><body>` + qingwaTestAccountHeader + `<table class="torrents"><tbody><tr><td>标题</td><td>时间</td><td>大小</td><td>种子</td><td>下载</td><td>完成</td></tr><tr><td><a href="details.php?id=42">test mature resource</a><a href="download.php?id=42">DL</a>` + badge + `</td><td><span title="2025-01-01 00:00:00">old</span></td><td>900 MB</td><td>3</td><td>1</td><td>20</td></tr></tbody></table></body></html>`
}

func TestQingwaCatalogAndRefreshVerifyPromotionsZeroPointsAndIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, badge string
		down, up    float64
		zero        bool
	}{
		{"ordinary", "", 1, 1, false}, {"half", `<span alt="50%">50%</span>`, 0.5, 1, false}, {"thirty", `<span alt="30%">30%</span>`, 0.3, 1, false},
		{"double half", `<span alt="2X 50%">2X 50%</span>`, 0.5, 2, false}, {"free", `<span alt="Free">Free</span>`, 0, 1, false},
		{"zero", `<span title="做种数/完成数≥3且做种数&gt;50的种子">零魔</span>`, 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badge := tc.badge
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, qingwaProgressListing(badge)) }))
			defer server.Close()
			instance, err := NewSite("frog", &config.SiteConfigStruct{Type: "qingwa", Url: server.URL + "/"}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			np := instance.(*Site)
			rows, err := np.GetQingwaProgressCandidates(0)
			if err != nil || len(rows) != 2 {
				t.Fatalf("rows=%d err=%v", len(rows), err)
			}
			row := rows[0]
			if math.Abs(row.Torrent.DownloadMultiplier-tc.down) > 0.00001 || row.Torrent.UploadMultiplier != tc.up || row.ZeroPoints != tc.zero {
				t.Fatalf("row=%+v", row)
			}
			badge = `<img alt="H&R">`
			fresh, err := np.RefreshQingwaProgressCandidate(row)
			if err != nil || !fresh.Torrent.HasHnR {
				t.Fatal(fresh, err)
			}
		})
	}
}

func TestQingwaProgressSnapshotRejectsDifferentBonusAccount(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := qingwaTestAccountHeader
		if r.URL.Path == "/userdetails.php" {
			page = qingwaTestAccountProfile
		}
		if r.URL.Path == "/mybonus.php" {
			page = strings.ReplaceAll(qingwaBonusTable, "id=123", "id=456")
		}
		io.WriteString(w, page)
	}))
	defer server.Close()
	instance, err := NewSite("frog", &config.SiteConfigStruct{Type: "qingwa", Url: server.URL + "/"}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = instance.(*Site).GetQingwaProgressSnapshot(); err == nil {
		t.Fatal("mixed account snapshot accepted")
	}
}
