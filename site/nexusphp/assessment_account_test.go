package nexusphp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/PuerkitoBio/goquery"

	"github.com/sagan/ptool/config"
)

func TestAssessmentAccountTrafficRequiresCompleteUniqueCounters(t *testing.T) {
	for _, test := range []struct {
		name, text           string
		uploaded, downloaded int64
		valid                bool
	}{
		{"ordinary totals", "上传量: 240 GiB 下载量: 200 GiB", 240 << 30, 200 << 30, true},
		{"traditional labels and explicit zero", "上傳量：0.00 KB 下載量：0 B", 0, 0, true},
		{"English labels and bare zeros", "Uploaded: 0 Downloaded: 0", 0, 0, true},
		{"grouped totals", "Uploaded: 1,024.5 GiB Down: 1,000 MiB", (1024 << 30) + (1 << 29), 1000 << 20, true},
		{"missing upload", "下载量: 200 GiB", 0, 0, false},
		{"missing download", "上传量: 240 GiB", 0, 0, false},
		{"duplicate upload", "上传量: 240 GiB 上传量: 240 GiB 下载量: 200 GiB", 0, 0, false},
		{"duplicate download", "上传量: 240 GiB 下载量: 200 GiB Down: 1 GiB", 0, 0, false},
		{"negative upload", "上传量: -1 GiB 下载量: 200 GiB", 0, 0, false},
		{"negative download", "上传量: 240 GiB 下载量: -1 GiB", 0, 0, false},
		{"malformed upload", "上传量: 1,,024 GiB 下载量: 200 GiB", 0, 0, false},
		{"malformed download", "上传量: 240 GiB 下载量: 20.0.0 GiB", 0, 0, false},
		{"unknown upload unit", "上传量: 240 bananas 下载量: 200 GiB", 0, 0, false},
		{"unknown download unit", "上传量: 240 GiB 下载量: 200 GBgarbage", 0, 0, false},
		{"zero with invalid unit", "上传量: 240 GiB 下载量: 0 bananas", 0, 0, false},
		{"overflow", "上传量: 240 GiB 下载量: 999999999999999999999 PiB", 0, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc, err := goquery.NewDocumentFromReader(strings.NewReader("<html><body></body></html>"))
			if err != nil {
				t.Fatal(err)
			}
			up, down, err := parseAssessmentAccountTraffic(doc.Find("html"), test.text, "", "")
			if !test.valid {
				if err == nil || up != 0 || down != 0 {
					t.Fatalf("invalid account totals accepted: up=%d down=%d err=%v", up, down, err)
				}
				return
			}
			if err != nil || up != test.uploaded || down != test.downloaded {
				t.Fatalf("up=%d down=%d err=%v", up, down, err)
			}
		})
	}
}

func TestAssessmentAccountSelectorsRequireOneValidValue(t *testing.T) {
	for _, test := range []struct {
		name, html string
		valid      bool
	}{
		{"valid zero", `<span class="up">0</span><span class="down">0.00 KiB</span>`, true},
		{"missing upload", `<span class="down">200 GiB</span>`, false},
		{"missing download", `<span class="up">240 GiB</span>`, false},
		{"duplicate upload", `<span class="up">240 GiB</span><span class="up">240 GiB</span><span class="down">200 GiB</span>`, false},
		{"duplicate download", `<span class="up">240 GiB</span><span class="down">200 GiB</span><span class="down">200 GiB</span>`, false},
		{"negative upload", `<span class="up">-1</span><span class="down">200 GiB</span>`, false},
		{"malformed download", `<span class="up">240 GiB</span><span class="down">unknown</span>`, false},
		{"trailing download value", `<span class="up">240 GiB</span><span class="down">200 GiB 300 GiB</span>`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc, err := goquery.NewDocumentFromReader(strings.NewReader("<html><body>" + test.html + "</body></html>"))
			if err != nil {
				t.Fatal(err)
			}
			up, down, err := parseAssessmentAccountTraffic(doc.Find("html"), "", ".up", ".down")
			if (err == nil) != test.valid || !test.valid && (up != 0 || down != 0) {
				t.Fatalf("up=%d down=%d valid=%t err=%v", up, down, test.valid, err)
			}
		})
	}
}

func TestAssessmentAccountParseFailureCannotBeCachedAsZero(t *testing.T) {
	for _, assessmentOnly := range []bool{true, false} {
		t.Run(map[bool]string{true: "assessment", false: "ordinary"}[assessmentOnly], func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				io.WriteString(w, `<html><body><div id="info_block">上传量: 240 GiB`)
				if calls > 1 {
					io.WriteString(w, ` 下载量: 200 GiB`)
				}
				io.WriteString(w, `</div></body></html>`)
			}))
			defer server.Close()
			session := azuretls.NewSession()
			session.SetTimeout(time.Second)
			defer session.Close()
			si := &Site{Name: "account-test", HttpClient: session, SiteConfig: &config.SiteConfigStruct{Url: server.URL + "/", AssessmentOnly: assessmentOnly}, torrentsParserOption: &TorrentsParserOption{}}
			status, err := si.GetStatus()
			if !assessmentOnly {
				if err != nil || status == nil || status.UserUploaded != 240<<30 || status.UserDownloaded != 0 {
					t.Fatalf("ordinary behavior changed: status=%+v err=%v", status, err)
				}
				return
			}
			if err == nil || status != nil || si.datatime != 0 {
				t.Fatalf("missing download became cached traffic: status=%+v time=%d err=%v", status, si.datatime, err)
			}
			status, err = si.GetStatus()
			if err != nil || status == nil || status.UserDownloaded != 200<<30 || calls != 2 {
				t.Fatalf("valid second snapshot did not recover: status=%+v calls=%d err=%v", status, calls, err)
			}
		})
	}
}
