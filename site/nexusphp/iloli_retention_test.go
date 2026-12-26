package nexusphp

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	tls "github.com/Noooste/utls"
	"github.com/PuerkitoBio/goquery"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

const iloliTestHeader = `<div id="info_block"><a href="userdetails.php?uuid=own-test-uuid">self</a> 分享率: 31.296 上传量: 10.646 TB 下载量: 348.34 GB 魔力值 [使用]: 479,605.8</div>`
const iloliTestBonus = `<html><body>` + iloliTestHeader + `
<p>用你的魔力值（当前479,605.8）换东东！</p>
<table><tbody><tr><th>种类</th><th>数量</th><th>容量</th><th>A</th><th>基础</th><th>倍率</th><th>魔力</th><th>合计</th></tr>
<tr><td>精选种子奖励/做种积分</td><td>120</td><td>157.79 GB</td><td>140.782</td><td>27.130</td><td>1</td><td>27.130</td><td rowspan="4">36.637</td></tr>
<tr><td>勋章加成</td><td>120</td><td>157.79 GB</td><td>140.782</td><td>27.130</td><td>0.178</td><td>4.829</td></tr>
<tr><td>非精选种子加成</td><td>56</td><td>101.70 GB</td><td>71.786</td><td>15.593</td><td>0.300</td><td>4.678</td></tr>
</tbody></table><ul><li>D 为参数。 D = 203。</li><li>E 为参数。 E = 51.5。</li></ul>
<h2>非精选种子</h2><ul><li>D = 203。</li><li>E = 51.5。</li></ul></body></html>`
const iloliTestProfile = `<html><body>` + iloliTestHeader + `<table><tbody>
<tr><td>这是你的做种积分，多多做种，多多积分！</td><td>373,839.2 (更新时间:2026-10-22 20:01:00)</td></tr>
<tr><td>加入日期</td><td>2025-07-15 15:38:56 (1年3月前,66.3周)</td></tr>
<tr><td>等级</td><td><img title="高级魔法少女" src="rank.gif"></td></tr>
</tbody></table></body></html>`

func iloliDoc(t *testing.T, html string) *goquery.Document {
	t.Helper()
	d, err := goquery.NewDocumentFromReader(strings.NewReader(html))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestIloliRetentionSnapshotSeparatesWalletPointsAndRates(t *testing.T) {
	now := time.Date(2026, 10, 22, 22, 0, 0, 0, time.FixedZone("CST", 8*3600)).Unix()
	s, err := parseIloliRetentionSnapshot(iloliDoc(t, iloliTestBonus), iloliDoc(t, iloliTestProfile), nil, now)
	if err != nil {
		t.Fatal(err)
	}
	wantJoined := time.Date(2025, 7, 15, 15, 38, 56, 0, time.FixedZone("CST", 8*3600)).Unix()
	if s.ObservedAt != now || s.JoinedAt != wantJoined || s.Rank != "高级魔法少女" || s.Wallet != 479605.8 ||
		s.SeedingPoints != 373839.2 || s.PointsPerHour != 27.130 || s.MagicPerHour != 36.637 ||
		s.FeaturedCount != 120 || s.FeaturedA != 140.782 || s.FormulaD != 203 || s.FormulaE != 51.5 ||
		s.FeaturedSizeBytes != int64(math.Trunc(157.79*(1<<30))) || s.UploadedBytes != int64(math.Trunc(10.646*(1<<40))) || s.DownloadedBytes != int64(math.Trunc(348.34*(1<<30))) {
		t.Fatalf("unexpected snapshot: %+v", s)
	}
}

func TestIloliRetentionSnapshotRejectsMissingAmbiguousAndMalformedData(t *testing.T) {
	now := time.Date(2026, 10, 22, 22, 0, 0, 0, time.UTC).Unix()
	for _, tc := range []struct{ name, bonus, profile string }{
		{"missing points", iloliTestBonus, strings.Replace(iloliTestProfile, "这是你的做种积分，多多做种，多多积分！", "其他", 1)},
		{"duplicate points", iloliTestBonus, strings.Replace(iloliTestProfile, "</tbody>", `<tr><td>这是你的做种积分，多多做种，多多积分！</td><td>373,839.2</td></tr></tbody>`, 1)},
		{"negative points", iloliTestBonus, strings.Replace(iloliTestProfile, "373,839.2", "-1", 1)},
		{"truncated points", iloliTestBonus, strings.Replace(iloliTestProfile, "373,839.2", "373,839.2invalid", 1)},
		{"negative wallet", strings.Replace(iloliTestBonus, "当前479,605.8", "当前-1", 1), iloliTestProfile},
		{"missing wallet", strings.ReplaceAll(strings.ReplaceAll(iloliTestBonus, "魔力值", "其他"), "换东东", "其他"), iloliTestProfile},
		{"duplicate wallet", strings.Replace(iloliTestBonus, "</body>", "<p>用你的魔力值（当前1）换东东！</p></body>", 1), iloliTestProfile},
		{"missing featured", strings.Replace(iloliTestBonus, "精选种子奖励/做种积分", "其他", 1), iloliTestProfile},
		{"fractional count", strings.Replace(iloliTestBonus, "<td>120</td>", "<td>120.5</td>", 1), iloliTestProfile},
		{"negative rate", strings.Replace(iloliTestBonus, "<td>27.130</td>", "<td>-1</td>", 1), iloliTestProfile},
		{"wrong formula", strings.ReplaceAll(iloliTestBonus, "D = 203", "D = 204"), iloliTestProfile},
		{"conflicting formula", strings.Replace(iloliTestBonus, "D = 203", "D = 204", 1), iloliTestProfile},
		{"missing formula", strings.ReplaceAll(iloliTestBonus, "E = 51.5", "other"), iloliTestProfile},
		{"invalid join date", iloliTestBonus, strings.Replace(iloliTestProfile, "2025-07-15", "2025-02-30", 1)},
		{"future join date", iloliTestBonus, strings.Replace(iloliTestProfile, "2025-07-15", "2099-07-15", 1)},
		{"duplicate rank", iloliTestBonus, strings.Replace(iloliTestProfile, "</tbody>", `<tr><td>等级</td><td><img title="other"></td></tr></tbody>`, 1)},
		{"missing upload", strings.Replace(iloliTestBonus, "上传量", "other", 1), iloliTestProfile},
		{"duplicate download", strings.Replace(iloliTestBonus, "下载量: 348.34 GB", "下载量: 348.34 GB 下载量: 1 GB", 1), iloliTestProfile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if s, err := parseIloliRetentionSnapshot(iloliDoc(t, tc.bonus), iloliDoc(t, tc.profile), nil, now); err == nil || s != nil {
				t.Fatalf("invalid snapshot accepted: %+v, err=%v", s, err)
			}
		})
	}
}

func TestIloliOwnProfileLinkCannotSelectAnotherHostOrAmbiguousAccount(t *testing.T) {
	for _, tc := range []struct {
		name, links string
		valid       bool
	}{
		{"own", `<a href="userdetails.php?uuid=self">self</a>`, true},
		{"same account repeated", `<a href="userdetails.php?uuid=self">self</a><a href="/userdetails.php?uuid=self">self again</a>`, true},
		{"absolute same origin", `<a href="https://mua.xloli.cc/userdetails.php?uuid=self">self</a>`, true},
		{"foreign origin", `<a href="https://other.invalid/userdetails.php?uuid=self">other</a>`, false},
		{"scheme downgrade", `<a href="http://mua.xloli.cc/userdetails.php?uuid=self">self</a>`, false},
		{"two accounts", `<a href="userdetails.php?uuid=self">self</a><a href="userdetails.php?uuid=other">other</a>`, false},
		{"duplicate uuid values", `<a href="userdetails.php?uuid=self&amp;uuid=other">self</a>`, false},
		{"missing uuid", `<a href="userdetails.php?id=1">self</a>`, false},
		{"unsafe uuid", `<a href="userdetails.php?uuid=self%2Fother">self</a>`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := iloliDoc(t, `<div id="info_block">`+tc.links+`</div><a href="userdetails.php?uuid=unrelated">outside header</a>`)
			path, err := iloliOwnProfilePath(doc, "https://mua.xloli.cc/")
			if (err == nil) != tc.valid || tc.valid && path != "userdetails.php?uuid=self" {
				t.Fatalf("path=%q err=%v", path, err)
			}
		})
	}
}

func TestIloliRewardFormulaAndPostJoinMarginal(t *testing.T) {
	got, err := IloliPointsPerHour(140.782, 51.5, 203)
	if err != nil || math.Abs(got-27.130) > 0.001 {
		t.Fatalf("formula disagrees with page: %v err=%v", got, err)
	}
	for _, age := range []struct{ weeks, want float64 }{{0, .5}, {.5, .75}, {1, 1}, {100, 1}} {
		g, err := IloliSeedAgeFactor(age.weeks)
		if err != nil || g != age.want {
			t.Fatalf("age factor %v: %v err=%v", age.weeks, g, err)
		}
	}
	for _, size := range []float64{1, 26.99, 27, 100, 827.99, 828, 1000} {
		f, err := IloliSeedSizeFactor(size)
		want := size
		if size >= 828 {
			want = .5 * size
		} else if size >= 27 {
			want = size * (1.481 - .146*math.Log(size))
		}
		if err != nil || math.Abs(f-want) > 1e-10 {
			t.Fatalf("size factor %v: %v err=%v", size, f, err)
		}
	}
	marginal, err := IloliCandidateMarginal(1, 10, 1, 1, 140.782, 51.5, 203)
	h, _ := IloliSeederFactor(2)
	after, _ := IloliPointsPerHour(140.782+h, 51.5, 203)
	if err != nil || math.Abs(marginal-(after-got)) > 1e-10 {
		t.Fatalf("postjoin seeder estimate incorrect: %v err=%v", marginal, err)
	}
	moreSeeders, _ := IloliCandidateMarginal(1, 10, 5, 1, 140.782, 51.5, 203)
	largerPool, _ := IloliCandidateMarginal(1, 10, 1, 1, 1000, 51.5, 203)
	if moreSeeders >= marginal || largerPool >= marginal || moreSeeders <= 0 || largerPool <= 0 {
		t.Fatal("reward estimates must reflect scarcity and logarithmic diminishing returns")
	}
	for _, input := range []struct {
		size, age       float64
		seeders         int64
		weight, a, e, d float64
	}{
		{-1, 1, 1, 1, 0, 51.5, 203}, {1, -1, 1, 1, 0, 51.5, 203}, {1, 1, -1, 1, 0, 51.5, 203}, {1, 1, 0, 1, 0, 51.5, 203},
		{1, 1, math.MaxInt64, 1, 0, 51.5, 203}, {1, 1, 1, 0, 0, 51.5, 203}, {1, 1, 1, 2, 0, 51.5, 203},
		{1, 1, 1, 1, -1, 51.5, 203}, {1, 1, 1, 1, 0, 0, 203}, {1, 1, 1, 1, 0, 51.5, 0}, {math.NaN(), 1, 1, 1, 0, 51.5, 203},
		{1, math.Inf(1), 1, 1, 0, 51.5, 203}, {1, 1, 1, 1, math.NaN(), 51.5, 203},
	} {
		if _, err := IloliCandidateMarginal(input.size, input.age, input.seeders, input.weight, input.a, input.e, input.d); err == nil {
			t.Fatalf("invalid input accepted: %+v", input)
		}
	}
	if _, err := EstimateIloliMarginal(&IloliRetentionSnapshot{ObservedAt: 100}, &site.Torrent{Size: 1 << 30, Time: 101, Seeders: 1}); err == nil {
		t.Fatal("future torrent age accepted")
	}
	if _, err := IloliPointsPerHour(math.MaxFloat64, math.MaxFloat64, math.SmallestNonzeroFloat64); err == nil {
		t.Fatal("formula overflow accepted")
	}
}

func TestIloliDuplicateCandidateComparisonIncludesAdmissionState(t *testing.T) {
	original := site.Torrent{Id: "ilolicon.1", Size: 1 << 30, Time: 100, Seeders: 1, UploadMultiplier: 1}
	for _, mutate := range []func(*site.Torrent){
		func(t *site.Torrent) { t.Size++ }, func(t *site.Torrent) { t.Time++ },
		func(t *site.Torrent) { t.Seeders++ }, func(t *site.Torrent) { t.UploadMultiplier = 2 },
		func(t *site.Torrent) { t.IsActive = true }, func(t *site.Torrent) { t.IsCurrentActive = true },
		func(t *site.Torrent) { t.ActivityState = "seeding" },
		func(t *site.Torrent) { t.HasHnR = true }, func(t *site.Torrent) { t.Neutral = true },
		func(t *site.Torrent) { t.Paid = true }, func(t *site.Torrent) { t.Bought = true },
		func(t *site.Torrent) { t.DownloadMultiplier = 1 },
		func(t *site.Torrent) { t.InfoHash = "changed" }, func(t *site.Torrent) { t.IsSizeAccurate = true },
	} {
		changed := original
		mutate(&changed)
		if iloliSameCandidate(&original, &changed) {
			t.Fatalf("changed admission state considered identical: %+v", changed)
		}
	}
}

func TestIloliDuplicateDeadlineToleranceIsPositiveBoundedAndSymmetric(t *testing.T) {
	for _, tc := range []struct {
		name  string
		a, b  int64
		valid bool
	}{
		{"equal positive", 1000, 1000, true}, {"119 seconds", 1000, 1119, true},
		{"120 seconds", 1000, 1120, true}, {"121 seconds", 1000, 1121, false},
		{"same unlimited", 0, 0, true}, {"same negative", -1, -1, true},
		{"finite to unlimited", 1000, 0, false}, {"finite to negative", 1000, -1, false},
		{"zero to negative", 0, -1, false}, {"negative changed", -1, -2, false},
		{"largest int64", math.MaxInt64 - 120, math.MaxInt64, true},
		{"largest int64 exceeded", math.MaxInt64 - 121, math.MaxInt64, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, pair := range [][2]int64{{tc.a, tc.b}, {tc.b, tc.a}} {
				a := site.Torrent{Id: "ilolicon.1", DiscountEndTime: pair[0]}
				b := a
				b.DiscountEndTime = pair[1]
				if got := iloliSameCandidate(&a, &b); got != tc.valid {
					t.Fatalf("deadline comparison %d/%d=%v want=%v", pair[0], pair[1], got, tc.valid)
				}
			}
		})
	}
}

func iloliTestSite(t *testing.T, handler http.HandlerFunc) *Site {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(2 * time.Second)
	t.Cleanup(session.Close)
	return &Site{Name: "ilolicon", SiteConfig: &config.SiteConfigStruct{Name: "ilolicon", Url: server.URL + "/", Cookie: "test-session=own", UserAgent: "iloli-unit-test"}, HttpClient: session}
}

func TestIloliSnapshotRequestsOnlyOwnProfileAndRejectsFailure(t *testing.T) {
	for _, mode := range []string{"valid", "foreign-link", "different-account", "login", "failure"} {
		t.Run(mode, func(t *testing.T) {
			var paths []string
			si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				paths = append(paths, r.URL.RequestURI())
				if r.Header.Get("Cookie") != "test-session=own" {
					t.Error("configured authentication was not preserved")
				}
				if r.URL.Path == "/mybonus.php" {
					page := iloliTestBonus
					if mode == "foreign-link" {
						page = strings.Replace(page, "userdetails.php?uuid=own-test-uuid", "https://foreign.invalid/userdetails.php?uuid=other", 1)
					}
					if mode == "failure" {
						w.WriteHeader(503)
					}
					if mode == "login" {
						page = `<input type="password">`
					}
					io.WriteString(w, page)
				} else if r.URL.Path == "/userdetails.php" {
					page := iloliTestProfile
					if mode == "different-account" {
						page = strings.Replace(page, "uuid=own-test-uuid", "uuid=other", 1)
					}
					io.WriteString(w, page)
				} else {
					t.Errorf("unexpected request path %s", r.URL.Path)
					w.WriteHeader(404)
				}
			})
			s, err := si.GetIloliRetentionSnapshot()
			if (err == nil) != (mode == "valid") || mode != "valid" && s != nil {
				t.Fatalf("mode=%s snapshot=%+v err=%v", mode, s, err)
			}
			want := []string{"/mybonus.php"}
			if mode == "failure" {
				want = append(want, "/mybonus.php", "/mybonus.php")
			}
			if mode == "valid" || mode == "different-account" {
				want = append(want, "/userdetails.php?uuid=own-test-uuid")
			}
			if !reflect.DeepEqual(paths, want) {
				t.Fatalf("requests=%v, want %v", paths, want)
			}
		})
	}
}

func TestIloliAdapterIsOptInAndBounded(t *testing.T) {
	for _, cfg := range []*config.SiteConfigStruct{{Type: "ilolicon"}, {Name: "ilolicon"}, {Url: "https://mua.xloli.cc/"}} {
		if !(&Site{SiteConfig: cfg}).supportsIloliRetention() {
			t.Fatalf("Iloli identity rejected: %+v", cfg)
		}
	}
	for _, cfg := range []*config.SiteConfigStruct{{Type: "nexusphp"}, {Url: "https://mua.xloli.cc.example.invalid/"}, {Url: "https://other.invalid/"}} {
		si := &Site{SiteConfig: cfg}
		if _, err := si.GetIloliRetentionSnapshot(); err == nil {
			t.Fatal("unrelated snapshot allowed")
		}
		if _, err := si.GetIloliRetentionCandidates(1); err == nil {
			t.Fatal("unrelated candidates allowed")
		}
	}
	for _, pages := range []int{-1, 0, 11} {
		if _, err := (&Site{Name: "ilolicon", SiteConfig: &config.SiteConfigStruct{}}).GetIloliRetentionCandidates(pages); err == nil {
			t.Fatal(fmt.Sprintf("unbounded page count %d accepted", pages))
		}
	}
}

func iloliCandidateRow(id, category, badges string) string {
	return fmt.Sprintf(`<tr><td><a href="?cat=%s"><img alt="动画 (Animation)"></a></td><td><table><tr><td class="embedded"><a href="details.php?id=%s&amp;hit=1">example animation</a><a href="download.php?id=%s">DL</a><img alt="Free"><br>%s</td></tr></table></td><td><span title="2025-09-01 01:00:00">old</span></td><td>1 GiB</td><td>1</td><td>0</td></tr>`, category, id, id, badges)
}

func iloliCandidatePage(rows string) string {
	return `<html><body><table class="torrents"><tbody><tr><td>类型</td><td>标题</td><td>时间</td><td>大小</td><td>种子</td><td>下载</td></tr>` + rows + `</tbody></table></body></html>`
}

func TestIloliCandidateRowsRequireActualCategoryAndFeaturedEvidence(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, tc := range []struct {
		name, category, badges string
		valid                  bool
	}{
		{"featured anime", "405", featured, true},
		{"wrong category pinned", "401", featured, false},
		{"missing category", "", featured, false},
		{"no featured badge", "405", "", false},
		{"plain unverified word", "405", `<span>精选</span>`, false},
		{"forged unverified title", "405", `<span title="unrelated">精选</span>`, false},
		{"episodic", "405", featured + `<span title="分集">分集</span>`, false},
		{"zero points", "405", featured + `<span title="零魔">零魔</span>`, false},
		{"loli", "405", featured + `<span title="LOLI">LOLI</span>`, false},
		{"adult", "405", featured + `<span title="R18">R18</span>`, false},
		{"adult icon", "405", featured + `<img alt="成人">`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verified := iloliVerifiedFeaturedRows(iloliDoc(t, iloliCandidatePage(iloliCandidateRow("1", tc.category, tc.badges))))
			if verified["1"] != tc.valid {
				t.Fatalf("row accepted=%v want=%v", verified["1"], tc.valid)
			}
		})
	}
	for _, rows := range []string{
		iloliCandidateRow("1", "405", featured) + iloliCandidateRow("1", "401", featured),
		iloliCandidateRow("1", "401", featured) + iloliCandidateRow("1", "405", featured),
	} {
		if iloliVerifiedFeaturedRows(iloliDoc(t, iloliCandidatePage(rows)))["1"] {
			t.Fatal("conflicting pinned row accepted")
		}
	}
}

func TestIloliCandidatePagingUsesBoundedFilteredPagesAndVerifiesPinnedRows(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, failPage := range []string{"", "1"} {
		t.Run("fail="+failPage, func(t *testing.T) {
			var pages []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/torrents.php" {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				for key, want := range map[string]string{"cat405": "1", "tag_id": "25,-21,-17,-11", "spstate": "2", "incldead": "1", "seeders_begin": "1", "seeders_end": "5", "sort": "7", "type": "asc"} {
					if r.URL.Query().Get(key) != want {
						t.Errorf("query %s=%q want%q", key, r.URL.Query().Get(key), want)
					}
				}
				page := r.URL.Query().Get("page")
				pages = append(pages, page)
				if page == failPage {
					w.WriteHeader(503)
					return
				}
				rows := ""
				if page == "0" {
					rows = iloliCandidateRow("11", "405", featured) + iloliCandidateRow("99", "419", featured)
				}
				if page == "1" {
					rows = iloliCandidateRow("11", "405", featured) + iloliCandidateRow("12", "405", featured) + iloliCandidateRow("98", "405", featured+`<span title="零魔">零魔</span>`)
				}
				io.WriteString(w, iloliCandidatePage(rows))
			}))
			t.Cleanup(server.Close)
			instance, err := NewSite("ilolicon", &config.SiteConfigStruct{Type: "ilolicon", Url: server.URL + "/", UserAgent: "iloli-test"}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			si := instance.(*Site)
			// Production clients share sessions by transport settings. Tests own
			// an isolated session so earlier cleanup cannot close this fixture.
			si.HttpClient = azuretls.NewSession()
			si.HttpClient.SetTimeout(2 * time.Second)
			t.Cleanup(si.HttpClient.Close)
			torrents, err := si.GetIloliRetentionCandidates(5)
			if failPage != "" {
				if err == nil || torrents != nil {
					t.Fatalf("failed scan returned partial candidates: %+v err=%v", torrents, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(pages, []string{"0", "1", "2"}) {
				t.Fatalf("pages=%v", pages)
			}
			ids := []string{}
			for _, torrent := range torrents {
				ids = append(ids, torrent.Id)
				if !strings.Contains(strings.Join(torrent.Tags, " "), "精选") {
					t.Fatal("verified featured evidence was lost")
				}
			}
			if !reflect.DeepEqual(ids, []string{"ilolicon.11", "ilolicon.12"}) {
				t.Fatalf("candidate IDs=%v", ids)
			}
		})
	}
}

func TestIloliCandidatePagingRejectsConflictingDuplicateSnapshots(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, conflict := range []string{"size", "seeders", "category", "free"} {
		t.Run(conflict, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				row := iloliCandidateRow("11", "405", featured)
				if r.URL.Query().Get("page") == "1" {
					switch conflict {
					case "size":
						row = strings.Replace(row, "1 GiB", "2 GiB", 1)
					case "seeders":
						row = strings.Replace(row, "<td>1</td>", "<td>2</td>", 1)
					case "category":
						row = iloliCandidateRow("11", "419", featured)
					case "free":
						row = strings.Replace(row, `<img alt="Free">`, "", 1)
					}
				}
				io.WriteString(w, iloliCandidatePage(row))
			}))
			t.Cleanup(server.Close)
			instance, err := NewSite("ilolicon", &config.SiteConfigStruct{Type: "ilolicon", Url: server.URL + "/", UserAgent: "iloli-test"}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			si := instance.(*Site)
			si.HttpClient = azuretls.NewSession()
			si.HttpClient.SetTimeout(2 * time.Second)
			t.Cleanup(si.HttpClient.Close)
			candidates, err := si.GetIloliRetentionCandidates(2)
			if err == nil || candidates != nil {
				t.Fatalf("conflicting snapshots accepted: %+v err=%v", candidates, err)
			}
		})
	}
}

func TestIloliCandidatePagingMergesCountdownDriftWithEarliestDeadline(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	for _, tc := range []struct {
		name        string
		pages       [][]string
		valid       bool
		failurePage int
	}{
		{"later second page", [][]string{{"2天0小时"}, {"2天1分钟"}}, true, 0},
		{"earlier second page", [][]string{{"2天1分钟"}, {"2天0小时"}}, true, 0},
		{"same page duplicate", [][]string{{"2天1分钟", "2天0小时"}}, true, 0},
		{"beyond tolerance", [][]string{{"2天0小时"}, {"2天3分钟"}}, false, 1},
		{"finite to unknown", [][]string{{"2天0小时"}, {""}}, false, 1},
		{"unknown to finite", [][]string{{""}, {"2天0小时"}}, false, 1},
		{"descending chain exceeds group tolerance", [][]string{{"2天3分钟"}, {"2天1分钟30秒"}, {"2天0小时"}}, false, 2},
		{"ascending chain exceeds group tolerance", [][]string{{"2天0小时"}, {"2天1分钟30秒"}, {"2天3分钟"}}, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				page := calls
				calls++
				if r.URL.Query().Get("page") != fmt.Sprint(page) || page >= len(tc.pages) {
					t.Error("unexpected candidate page")
					w.WriteHeader(400)
					return
				}
				var rows string
				for _, remaining := range tc.pages[page] {
					badges := featured
					if remaining != "" {
						badges += `<span>免费剩余时间 ` + remaining + `</span>`
					}
					rows += iloliCandidateRow("11", "405", badges)
				}
				io.WriteString(w, iloliCandidatePage(rows))
			}))
			t.Cleanup(server.Close)
			instance, err := NewSite("ilolicon", &config.SiteConfigStruct{Type: "ilolicon", Url: server.URL + "/", UserAgent: "iloli-test"}, &config.ConfigStruct{})
			if err != nil {
				t.Fatal(err)
			}
			si := instance.(*Site)
			si.HttpClient = azuretls.NewSession()
			si.HttpClient.SetTimeout(2 * time.Second)
			t.Cleanup(si.HttpClient.Close)
			before := time.Now().Unix()
			candidates, err := si.GetIloliRetentionCandidates(len(tc.pages))
			after := time.Now().Unix()
			if (err == nil) != tc.valid {
				t.Fatalf("unexpected candidate result: rows=%d err=%v", len(candidates), err)
			}
			if tc.valid {
				if len(candidates) != 1 || candidates[0].DiscountEndTime < before+2*86400 || candidates[0].DiscountEndTime > after+2*86400 {
					t.Fatalf("earliest deadline not retained: candidates=%+v", candidates)
				}
			} else {
				if candidates != nil || !strings.Contains(IloliRetentionSafeError(err), fmt.Sprintf("phase=candidate_deduplicate page=%d", tc.failurePage)) || errors.Unwrap(err) != nil {
					t.Fatalf("unsafe or wrong duplicate failure: %q", IloliRetentionSafeError(err))
				}
			}
		})
	}
}

func TestIloliCandidateFailuresExposeOnlyTrustedFixedPhaseAndPage(t *testing.T) {
	for _, tc := range []struct {
		name, response, category, phase string
		status                          int
		parser                          bool
	}{
		{"fetch", "secret-upstream-body", "http_status", "candidate_fetch", 403, true},
		{"login", `<input type="password" value="secret">`, "login_required", "candidate_fetch", 200, true},
		{"missing parser", iloliCandidatePage(""), "parser_unavailable", "candidate_parse", 200, false},
		{"parse failure", `<div>secret-upstream-body</div>`, "listing_parse", "candidate_parse", 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.response)
			})
			if tc.parser {
				si.torrentsParserOption = &TorrentsParserOption{siteurl: si.SiteConfig.Url, selectorTorrentsList: SELECTOR_TORRENTS_LIST_DEFAULT}
			}
			rows, err := si.GetIloliRetentionCandidates(2)
			description := IloliRetentionSafeError(err)
			if err == nil || rows != nil || calls != 1 || !strings.Contains(description, "phase="+tc.phase+" page=0") || !strings.Contains(description, "category="+tc.category) || strings.Contains(description, "secret") || strings.Contains(description, "http://") || errors.Unwrap(err) != nil {
				t.Fatalf("unsafe candidate failure: rows=%d calls=%d description=%q", len(rows), calls, description)
			}
		})
	}
	for _, tc := range []struct {
		instance        *Site
		pages           int
		phase, category string
	}{
		{&Site{}, 1, "candidate_identity", "unsupported_site"},
		{&Site{Name: "ilolicon", SiteConfig: &config.SiteConfigStruct{}}, 0, "candidate_request", "invalid_page_bound"},
	} {
		rows, err := tc.instance.GetIloliRetentionCandidates(tc.pages)
		description := IloliRetentionSafeError(err)
		if err == nil || rows != nil || !strings.Contains(description, "phase="+tc.phase) || !strings.Contains(description, "category="+tc.category) || strings.Contains(description, " page=") || errors.Unwrap(err) != nil {
			t.Fatalf("unsafe candidate request failure: %q", description)
		}
	}
}

func TestIloliSafeErrorTrustsOnlyDirectAdapterErrors(t *testing.T) {
	_, trusted := (&Site{}).GetIloliRetentionSnapshot()
	if description := IloliRetentionSafeError(trusted); !strings.Contains(description, "phase=site_identity") || strings.Contains(description, "secret") {
		t.Fatalf("trusted diagnostic unavailable: %q", description)
	}
	for _, untrusted := range []error{
		nil, errors.New("https://secret.invalid/?passkey=secret Cookie=session=secret"),
		fmt.Errorf("provider wrapper with secret: %w", trusted),
		fmt.Errorf("Iloli evidence phase=bonus_fetch HTTP=403 category=http_status: secret"),
		(*iloliRetentionEvidenceError)(nil),
	} {
		if description := IloliRetentionSafeError(untrusted); description != "" {
			t.Fatalf("untrusted error was described: %q", description)
		}
	}
	// A future accidental raw parser error must also be reduced to a fixed text.
	safe := iloliEvidenceFailure("snapshot_parse", errors.New("GET https://secret.invalid/?passkey=secret Cookie=session=secret"))
	if got := IloliRetentionSafeError(safe); got != "Iloli evidence phase=snapshot_parse HTTP=0 category=evidence_invalid: account parser rejected evidence" {
		t.Fatalf("unexpected diagnostic: %q", got)
	}
	if errors.Unwrap(safe) != nil {
		t.Fatal("safe evidence error retained an underlying cause")
	}
	typ := reflect.TypeOf(iloliRetentionEvidenceError{})
	for i := 0; i < typ.NumField(); i++ {
		if typ.Field(i).IsExported() {
			t.Fatal("evidence error field is exported")
		}
	}
}

func TestIloliSafeErrorSeparatesFetchIdentityAndParserFailuresWithoutRawData(t *testing.T) {
	for _, tc := range []struct {
		name, bonus, profile, phase, category, detail string
		bonusStatus, profileStatus                    int
	}{
		{"bonus status", "secret-response-body", iloliTestProfile, "bonus_fetch", "http_status", "page could not be read", 403, 200},
		{"profile status", iloliTestBonus, "secret-response-body", "profile_fetch", "http_status", "page could not be read", 200, 503},
		{"login", `<input type="password" value="secret-form">`, iloliTestProfile, "bonus_fetch", "login_required", "page contains a login form", 200, 200},
		{"account identity", strings.Replace(iloliTestBonus, "uuid=own-test-uuid", "uuid=secret%2Faccount", 1), iloliTestProfile, "account_identity", "evidence_invalid", "Iloli own profile link is unavailable or ambiguous", 200, 200},
		{"profile identity", iloliTestBonus, strings.Replace(iloliTestProfile, "uuid=own-test-uuid", "uuid=secret-other", 1), "profile_identity", "evidence_invalid", "Iloli profile account identity is unavailable or changed", 200, 200},
		{"profile parse", iloliTestBonus, strings.Replace(iloliTestProfile, "373,839.2", "secret-profile-counter", 1), "snapshot_parse", "evidence_invalid", "Iloli cumulative seeding points are invalid", 200, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/mybonus.php" {
					w.WriteHeader(tc.bonusStatus)
					io.WriteString(w, tc.bonus)
				} else {
					w.WriteHeader(tc.profileStatus)
					io.WriteString(w, tc.profile)
				}
			})
			snapshot, err := si.GetIloliRetentionSnapshot()
			if err == nil || snapshot != nil {
				t.Fatal("invalid evidence accepted")
			}
			description := IloliRetentionSafeError(err)
			if !strings.Contains(description, "phase="+tc.phase) || !strings.Contains(description, "category="+tc.category) || !strings.Contains(description, tc.detail) {
				t.Fatalf("wrong diagnostic: %q", description)
			}
			if strings.Contains(description, "secret") || strings.Contains(description, "http://") || strings.Contains(description, "uuid=") || strings.Contains(description, "test-session") {
				t.Fatalf("raw upstream data leaked: %q", description)
			}
			if tc.category == "http_status" {
				status := tc.bonusStatus
				if tc.phase == "profile_fetch" {
					status = tc.profileStatus
				}
				if !strings.Contains(description, fmt.Sprintf("HTTP=%d", status)) {
					t.Fatalf("status missing: %q", description)
				}
			}
			if errors.Unwrap(err) != nil {
				t.Fatal("raw cause retained")
			}
		})
	}
}

func TestIloliSafeTransportErrorDoesNotRetainRawURLOrCookie(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Fatal("closed server should not receive a request") }))
	server.Close()
	session := azuretls.NewSession()
	session.SetTimeout(time.Second)
	t.Cleanup(session.Close)
	si := &Site{Name: "ilolicon", HttpClient: session, SiteConfig: &config.SiteConfigStruct{Url: server.URL + "/secret-path/", Cookie: "secret-session=secret", UserAgent: "iloli-test"}}
	_, err := si.GetIloliRetentionSnapshot()
	description := IloliRetentionSafeError(err)
	if !strings.Contains(description, "phase=bonus_fetch HTTP=0 category=") || strings.Contains(description, server.URL) || strings.Contains(description, "secret") {
		t.Fatalf("unsafe transport diagnostic: %q", description)
	}
	if errors.Unwrap(err) != nil {
		t.Fatal("transport cause retained")
	}
}

func TestIloliPilotUsesIsolatedVerifiedHTTP1DespiteWarmDefaultHTTP2(t *testing.T) {
	protocols := map[string][]int{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocols[r.URL.Path] = append(protocols[r.URL.Path], r.ProtoMajor)
		if r.URL.Path != "/warm" && (r.Header.Get("Cookie") != "test-session=own" ||
			r.Header.Get("User-Agent") != "iloli-unit-test" || r.Header.Get("X-Iloli-Test") != "preserved") {
			t.Error("configured authentication and headers were not preserved")
		}
		switch r.URL.Path {
		case "/warm":
			io.WriteString(w, "warm")
		case "/mybonus.php":
			io.WriteString(w, iloliTestBonus)
		case "/userdetails.php":
			io.WriteString(w, iloliTestProfile)
		case "/torrents.php":
			io.WriteString(w, iloliCandidatePage(""))
		case "/download.php":
			w.Header().Set("Content-Type", "application/x-bittorrent")
			io.WriteString(w, "d4:infod4:name4:testee")
		default:
			t.Error("unexpected request")
			w.WriteHeader(404)
		}
	}))
	server.EnableHTTP2 = true
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(2 * time.Second)
	if err := site.InitIloliRetentionTransport(session); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	session.Transport.TLSClientConfig = &tls.Config{RootCAs: roots}
	var alpns []*tls.ALPNExtension
	session.GetClientHelloSpec = func() *tls.ClientHelloSpec {
		spec := azuretls.GetBrowserClientHelloFunc(azuretls.Chrome)()
		for _, extension := range spec.Extensions {
			if v, ok := extension.(*tls.ALPNExtension); ok {
				alpns = append(alpns, v)
			}
		}
		return spec
	}
	transport, h2transport := session.Transport, session.HTTP2Transport
	t.Cleanup(func() { session.Transport.CloseIdleConnections(); session.Close() })
	si := &Site{Name: "ilolicon", HttpClient: session,
		SiteConfig:           &config.SiteConfigStruct{Url: server.URL + "/", Cookie: "test-session=own", UserAgent: "iloli-unit-test"},
		HttpHeaders:          [][]string{{"X-Iloli-Test", "preserved"}},
		torrentsParserOption: &TorrentsParserOption{siteurl: server.URL + "/", npletdown: true},
	}
	if _, err := session.Get(server.URL + "/warm"); err != nil {
		t.Fatal(err)
	}
	if _, err := si.GetIloliRetentionSnapshot(); err != nil {
		t.Fatal(err)
	}
	if _, err := si.GetIloliRetentionCandidates(1); err != nil {
		t.Fatal(err)
	}
	if _, err := si.GetIloliRetentionMetadata("42"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := si.DownloadTorrentById("42"); err != nil {
		t.Fatal(err)
	}
	want := map[string][]int{"/warm": {2}, "/mybonus.php": {1}, "/userdetails.php": {1}, "/torrents.php": {1}, "/download.php": {1, 2}}
	if !reflect.DeepEqual(protocols, want) {
		t.Fatalf("protocols=%v want=%v", protocols, want)
	}
	if session.Transport != transport || session.HTTP2Transport != h2transport {
		t.Fatal("pilot changed ordinary session or its ClientHello")
	}
	for _, alpn := range alpns {
		if !reflect.DeepEqual(alpn.AlpnProtocols, []string{"h2", "http/1.1"}) {
			t.Fatal("pilot mutated source ClientHello ALPN")
		}
	}
}

func TestIloliMetadataUsesGeneratedURLAndRejectsUnsupportedEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, template, mime, body, wantQuery, category string
		status, wantCalls                               int
		mutate                                          func(*config.SiteConfigStruct)
	}{
		{name: "default", mime: "application/x-bittorrent", body: "metadata", wantQuery: "https=1&&id=42&letdown=1", status: 200, wantCalls: 1},
		{name: "configured", template: "download.php?torrent={id}", mime: "application/octet-stream; charset=binary", body: "metadata", wantQuery: "torrent=42", status: 200, wantCalls: 1},
		{name: "foreign", template: "https://foreign.invalid/download.php?id={id}", category: "invalid_origin"},
		{name: "fragment", template: "download.php?id={id}#secret", category: "invalid_origin"},
		{name: "dynamic cuhash", category: "unsupported_authentication", mutate: func(c *config.SiteConfigStruct) { c.UseCuhash = true }},
		{name: "dynamic passkey", category: "unsupported_authentication", mutate: func(c *config.SiteConfigStruct) { c.UsePasskey = true }},
		{name: "dynamic digit", category: "unsupported_authentication", mutate: func(c *config.SiteConfigStruct) { c.UseDigitHash = true }},
		{name: "login html", mime: "text/html", body: `<input type="password" value="secret">`, status: 200, wantCalls: 1, category: "content_type"},
		{name: "missing mime", body: "metadata", status: 200, wantCalls: 1, category: "content_type"},
		{name: "empty", mime: "application/x-bittorrent", status: 200, wantCalls: 1, category: "empty_body"},
		{name: "auth", mime: "application/x-bittorrent", status: 403, wantCalls: 1, category: "http_status"},
		{name: "rate limited", status: 429, wantCalls: 1, category: "http_status"},
		{name: "gateway", status: 503, wantCalls: 3, category: "http_status"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.URL.Path != "/download.php" || tc.wantQuery != "" && r.URL.RawQuery != tc.wantQuery || r.Header.Get("Cookie") != "test-session=own" {
					t.Error("generated URL or configured authentication changed")
				}
				if tc.mime != "" {
					w.Header().Set("Content-Type", tc.mime)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			si.SiteConfig.TorrentDownloadUrl = tc.template
			if tc.mutate != nil {
				tc.mutate(si.SiteConfig)
			}
			body, err := si.GetIloliRetentionMetadata("42")
			if (err == nil) != (tc.category == "") || tc.category == "" && string(body) != tc.body || tc.category != "" && body != nil {
				t.Fatalf("body bytes=%d err=%v", len(body), err)
			}
			if err != nil {
				description := IloliRetentionSafeError(err)
				if !strings.Contains(description, "category="+tc.category) || strings.Contains(description, "secret") || strings.Contains(description, "http://") || errors.Unwrap(err) != nil {
					t.Fatalf("unsafe or wrong diagnostic: %q", description)
				}
			}
			if calls != tc.wantCalls {
				t.Fatalf("calls=%d want=%d", calls, tc.wantCalls)
			}
		})
	}
}

func TestIloliRequestsRejectRedirectBeforeSendingCredentialsElsewhere(t *testing.T) {
	foreignCalls := 0
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreignCalls++
		t.Error("foreign server received a request")
	}))
	t.Cleanup(foreign.Close)
	for _, metadata := range []bool{false, true} {
		calls := 0
		si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
			http.Redirect(w, r, foreign.URL+"/login.php?secret=secret", http.StatusFound)
		})
		var err error
		if metadata {
			_, err = si.GetIloliRetentionMetadata("42")
		} else {
			_, err = si.GetIloliRetentionSnapshot()
		}
		if err == nil || !strings.Contains(IloliRetentionSafeError(err), "category=unexpected_redirect") || calls != 1 || foreignCalls != 0 {
			t.Fatalf("redirect handling: calls=%d foreign=%d err=%v", calls, foreignCalls, err)
		}
	}
}

func TestIloliMetadataRejectsInvalidIDsBeforeNetwork(t *testing.T) {
	si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) { t.Error("invalid ID reached network") })
	for _, id := range []string{"", "ilolicon.42", "42&secret=1", "https://foreign.invalid/42", " 42", "1234567890123", "-1"} {
		if body, err := si.GetIloliRetentionMetadata(id); err == nil || body != nil || !strings.Contains(IloliRetentionSafeError(err), "category=invalid_id") {
			t.Fatalf("invalid ID was accepted: bytes=%d err=%v", len(body), err)
		}
	}
}

func TestIloliRetryIsBoundedAndOnlyTrustedTransientGETFailures(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		retry bool
	}{
		{"timeout", errors.New("timeout"), true},
		{"body timeout", errors.New("read body: timeout"), true},
		{"eof", io.EOF, true},
		{"body eof", errors.New("read body: unexpected EOF"), true},
		{"handshake eof", errors.New("failed to handshake: EOF"), true},
		{"temporary dial", &net.OpError{Op: "dial", Err: &net.DNSError{IsTemporary: true}}, true},
		{"certificate", errors.New("failed to handshake: x509: unknown authority"), false},
		{"fake timeout", errors.New("secret timeout in URL"), false},
		{"fake eof", errors.New("https://secret.invalid/EOF"), false},
		{"cancelled", errors.New("context canceled"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isIloliTransientReadError(tc.err); got != tc.retry {
				t.Fatalf("retry=%v want=%v", got, tc.retry)
			}
		})
	}
	for _, retry := range []bool{false, true} {
		calls := 0
		var delays []time.Duration
		_, err := fetchIloliRetentionWithRetry(context.Background(), func() (*azuretls.Response, error) {
			calls++
			return nil, &iloliRetentionEvidenceError{category: "transport_timeout", retryable: retry}
		}, func(_ context.Context, delay time.Duration) error { delays = append(delays, delay); return nil })
		want := 1
		if retry {
			want = 3
		}
		if err == nil || calls != want || retry && !reflect.DeepEqual(delays, []time.Duration{500 * time.Millisecond, time.Second}) || !retry && len(delays) != 0 {
			t.Fatalf("calls=%d delays=%v err=%v", calls, delays, err)
		}
	}
	calls := 0
	response := &azuretls.Response{StatusCode: 200}
	got, err := fetchIloliRetentionWithRetry(context.Background(), func() (*azuretls.Response, error) {
		calls++
		if calls == 1 {
			return nil, &iloliRetentionEvidenceError{retryable: true}
		}
		return response, nil
	}, func(context.Context, time.Duration) error { return nil })
	if err != nil || got != response || calls != 2 {
		t.Fatal("successful retry did not stop immediately")
	}
}

func TestIloliMetadataNeverReturnsPartialBodyAndRetriesFreshConnections(t *testing.T) {
	var calls int
	connections := map[string]bool{}
	si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		connections[r.RemoteAddr] = true
		w.Header().Set("Content-Type", "application/x-bittorrent")
		w.Header().Set("Content-Length", "1000")
		io.WriteString(w, "partial-secret-metadata")
	})
	body, err := si.GetIloliRetentionMetadata("42")
	if body != nil || err == nil || calls != 3 || len(connections) != 3 {
		t.Fatalf("partial read handling: bytes=%d calls=%d connections=%d err=%v", len(body), calls, len(connections), err)
	}
	if description := IloliRetentionSafeError(err); !strings.Contains(description, "_eof:") || strings.Contains(description, "secret") || errors.Unwrap(err) != nil {
		t.Fatalf("unsafe partial-body diagnostic: %q", description)
	}
}

func TestIloliPilotRejectsUntrustedTLSWithoutRetry(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("untrusted TLS reached HTTP handler") }))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)
	session := azuretls.NewSession()
	session.SetTimeout(time.Second)
	t.Cleanup(session.Close)
	dials := 0
	session.ModifyDialer = func(*net.Dialer) error { dials++; return nil }
	si := &Site{Name: "ilolicon", HttpClient: session, SiteConfig: &config.SiteConfigStruct{Url: server.URL + "/"}}
	body, err := si.GetIloliRetentionMetadata("42")
	if err == nil || body != nil || dials != 1 {
		t.Fatalf("TLS validation: bytes=%d dials=%d err=%v", len(body), dials, err)
	}
	if got := IloliRetentionSafeError(err); !strings.Contains(got, "category=handshake_other") || errors.Unwrap(err) != nil {
		t.Fatalf("unsafe TLS diagnostic: %q", got)
	}
}

func TestIloliFastValidationUsesSeparateBoundedCandidateQuery(t *testing.T) {
	const featured = `<span title="精选种子，有做种积分。">精选</span>`
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		for key, want := range map[string]string{"cat405": "1", "tag_id": "25,-21,-17,-11", "spstate": "2", "seeders_begin": "3", "seeders_end": "20", "sort": "5", "type": "asc", "page": "0"} {
			if r.URL.Query().Get(key) != want {
				t.Errorf("query %s=%q want %q", key, r.URL.Query().Get(key), want)
			}
		}
		io.WriteString(w, iloliCandidatePage(iloliCandidateRow("11", "405", featured)+iloliCandidateRow("12", "419", featured)))
	}))
	defer server.Close()
	instance, err := NewSite("ilolicon", &config.SiteConfigStruct{Type: "ilolicon", Url: server.URL + "/", UserAgent: "iloli-test"}, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	si := instance.(*Site)
	si.HttpClient = azuretls.NewSession()
	si.HttpClient.SetTimeout(2 * time.Second)
	defer si.HttpClient.Close()
	rows, err := si.GetIloliRetentionValidationCandidates(1)
	if err != nil || len(rows) != 1 || rows[0].Id != "ilolicon.11" || requests != 1 {
		t.Fatalf("fast query escaped bounds: rows=%v count=%d err=%v", rows, requests, err)
	}
}
