package nexusphp

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

func TestNicePTRecordedAbsenceDoesNotRequireMailbox(t *testing.T) {
	previousDir := config.ConfigDir
	config.ConfigDir = t.TempDir()
	t.Cleanup(func() { config.ConfigDir = previousDir })
	np := &Site{Name: "nicept", Location: time.UTC, SiteConfig: &config.SiteConfigStruct{Url: "https://nicept.invalid/"}}
	parse := func(contents string) *goquery.Document {
		doc, err := goquery.NewDocumentFromReader(strings.NewReader(completionTestPage("42", contents)))
		if err != nil {
			t.Fatal(err)
		}
		return doc
	}
	initial := parse(`<a>` + assessmentSimplifiedFixture + `</a>`)
	a, err := parseAssessment(initial, time.UTC, 1)
	if err != nil {
		t.Fatal(err)
	}
	end := a.EndsAt
	if _, err = np.assessmentFromPage(initial, end-60); err != nil {
		t.Fatal(err)
	}
	absent := parse("")
	before, err := np.assessmentFromPage(absent, end+86400-1)
	if err != nil || before.ReadyForBrush(end+86400-1) {
		t.Fatalf("early review passed: %v", err)
	}
	// There is no HTTP client: a mailbox query would panic. Recorded account
	// history plus authenticated absence is independently sufficient after24h.
	after, err := np.assessmentFromPage(absent, end+86400)
	if err != nil || !after.ReadyForBrush(end+86400) || after.CompletionSource != "banner-removed-after-24h" {
		t.Fatalf("generic absence path failed: %+v %v", after, err)
	}
}

func completionTestPage(owner, contents string) string {
	return `<html><body><div id="info_block"><a href="userdetails.php?id=` + owner + `">owner</a><a href="messages.php">inbox</a></div>` + contents + `</body></html>`
}

func TestOfficialCompletionNotificationFallback(t *testing.T) {
	for _, name := range []string{"pass", "traditional", "user message", "failed", "unrelated body", "future", "different inbox owner", "different message owner", "new active exam", "malformed active exam", "malformed active div", "foreign link", "mutating link", "missing mail", "redirected inbox", "redirected message", "newer failure", "conflicting messages"} {
		t.Run(name, func(t *testing.T) {
			now := time.Now().UTC()
			date := now.Add(-25 * time.Hour).Format("2006-01-02 15:04:05")
			sender, message := "系统", "恭喜！您已完成新手考核。"
			inboxOwner, messageOwner := "42", "42"
			inboxLink := "messages.php?action=viewmessage&amp;id=7"
			indexExtra := `<a href="myhr.php">0/0/20</a>`
			switch name {
			case "traditional":
				sender, message = "系統", "恭喜！您已完成新手考核。"
			case "user message":
				sender = `<a href="userdetails.php?id=88">系统</a>`
			case "failed":
				message = "新手考核未通过。"
			case "unrelated body":
				message = "恭喜您上传成功。"
			case "future":
				date = now.Add(time.Hour).Format("2006-01-02 15:04:05")
			case "different inbox owner":
				inboxOwner = "43"
			case "different message owner":
				messageOwner = "43"
			case "new active exam":
				indexExtra += `<a href="messages.php">` + assessmentTraditionalFixture + `</a>`
			case "malformed active exam":
				indexExtra += `<a>考核时间：unknown</a>`
			case "malformed active div":
				indexExtra += `<div>考核指标：unknown</div>`
			case "foreign link":
				inboxLink = "https://foreign.invalid/messages.php?action=viewmessage&amp;id=7"
			case "mutating link":
				inboxLink = "messages.php?action=delete&amp;id=7"
			}
			requests := []string{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Errorf("non-GET request: %s", r.Method)
				}
				requests = append(requests, r.URL.RequestURI())
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				switch r.URL.RequestURI() {
				case "/index.php":
					io.WriteString(w, completionTestPage("42", indexExtra))
				case "/messages.php":
					if name == "redirected inbox" {
						http.Redirect(w, r, "/outside", http.StatusFound)
						return
					}
					rows := ""
					if name != "missing mail" {
						rows = fmt.Sprintf(`<table><tr><td></td><td><a href="%s">考核通過</a></td><td>%s</td><td><span title="%s">ago</span></td><td>1KB</td></tr></table>`, inboxLink, sender, date)
					}
					if name == "newer failure" || name == "conflicting messages" {
						subject, extraDate := "考核未通过", now.Add(-time.Minute).Format("2006-01-02 15:04:05")
						if name == "conflicting messages" {
							subject, extraDate = "考核通过", date
						}
						rows += fmt.Sprintf(`<table><tr><td><a href="messages.php?action=viewmessage&amp;id=8">%s</a></td><td>系统</td><td><span title="%s">ago</span></td></tr></table>`, subject, extraDate)
					}
					io.WriteString(w, completionTestPage(inboxOwner, rows))
				case "/messages.php?action=viewmessage&id=7":
					if name == "redirected message" {
						http.Redirect(w, r, "/outside", http.StatusFound)
						return
					}
					io.WriteString(w, completionTestPage(messageOwner, `<h1>新手考核通過</h1><table><tr><td class="text">`+message+`</td></tr></table>`))
				default:
					t.Errorf("unexpected route: %s", r.URL.RequestURI())
					w.WriteHeader(404)
				}
			}))
			defer server.Close()
			session := azuretls.NewSession()
			session.SetTimeout(time.Second * 2)
			defer session.Close()
			si := &Site{Name: "nicept", HttpClient: session, Location: time.UTC, SiteConfig: &config.SiteConfigStruct{Type: "nicept", Url: server.URL + "/", AssessmentEnabled: true}}
			a, h, err := si.GetAssessmentState()
			want := name == "pass" || name == "traditional"
			if want {
				if err != nil || a == nil || !a.ReadyForBrush(now.Unix()) || a.FinalizedAt <= 0 || h == nil {
					t.Fatalf("official receipt not recognized: %v", err)
				}
				if _, _, ok := a.Requirement(site.AssessmentRequirementBonus); ok {
					t.Fatal("notification invented bonus counters")
				}
			} else if name == "new active exam" {
				if err != nil || a == nil || a.FinalizedAt != 0 || a.ReadyForBrush(now.Unix()) || len(requests) != 1 {
					t.Fatalf("historical mail overrode active exam: a=%v err=%v requests=%v", a, err, requests)
				}
			} else if err == nil || a != nil || h != nil {
				t.Fatalf("untrusted completion accepted: %v %v %v", a, h, err)
			}
			if (name == "malformed active exam" || name == "malformed active div") && len(requests) != 1 {
				t.Fatal("malformed active exam triggered history fallback")
			}
			for _, r := range requests {
				if strings.Contains(r, "delete") || strings.Contains(r, "foreign") {
					t.Fatal("followed untrusted or mutating route")
				}
			}
		})
	}
}
