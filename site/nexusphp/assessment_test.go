package nexusphp

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/PuerkitoBio/goquery"

	"github.com/sagan/ptool/site"
)

func TestAssessmentPageFetchErrorDoesNotExposeSecrets(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		cause  error
		want   string
	}{
		{"HTTP status", 429, errors.New("Cookie: session=secret-cookie"), "failed to fetch assessment page: HTTP status 429"},
		{"timeout", 0, context.DeadlineExceeded, "failed to fetch assessment page: timeout; category=transport_timeout"},
		{"transport type", 0, errors.New("Cookie: session=secret-cookie"), "failed to fetch assessment page: transport error (*url.Error); category=transport_other"},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := &url.Error{Op: "Get", URL: "https://secret-user:secret-password@example.invalid/index.php?passkey=secret-passkey", Err: test.cause}
			got := assessmentPageFetchError(original, test.status)
			if got.Error() != test.want {
				t.Fatalf("unexpected safe diagnostic: %q", got.Error())
			}
			if errors.Is(got, original) {
				t.Fatal("raw transport error must not remain in the error chain")
			}
		})
	}
}

func TestIsAssessmentTimeoutRecognizesOnlyKnownTimeouts(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"timeout interface", context.DeadlineExceeded, true},
		{"plain timeout", errors.New("timeout"), true},
		{"plain body timeout", errors.New("read body: timeout"), true},
		{"wrapped timeout", fmt.Errorf("read failed: %w", errors.New("timeout")), true},
		{"wrapped body timeout", fmt.Errorf("read failed: %w", errors.New("read body: timeout")), true},
		{"flattened dial deadline", errors.New("failed to dial: dial tcp 192.0.2.1:443: i/o timeout"), true},
		{"flattened DNS deadline", errors.New("failed to dial: dial tcp: lookup example.invalid: i/o timeout"), true},
		{"flattened handshake deadline", errors.New("failed to handshake: read tcp 127.0.0.1:1->127.0.0.1:2: i/o timeout"), true},
		{"flattened pin deadline", errors.New("failed to pin: failed to generate pins for example.invalid:443: dial tcp 192.0.2.1:443: i/o timeout"), true},
		{"unrecognized I/O deadline prefix", errors.New("unexpected error: i/o timeout"), false},
		{"unrecognized dial timeout", errors.New("failed to dial: unexpected timeout"), false},
		{"unrecognized handshake timeout suffix", errors.New("failed to handshake: i/o timeout while requesting"), false},
		{"dial refusal", errors.New("failed to dial: dial tcp 192.0.2.1:443: connect: connection refused"), false},
		{"unrecognized prefix", errors.New("unexpected timeout"), false},
		{"unrecognized suffix", errors.New("timeout while requesting"), false},
		{"unrecognized body suffix", errors.New("read body: timeout on URL"), false},
		{"URL query mentions timeout", &url.Error{Op: "Get", URL: "https://example.invalid/?timeout=secret-token", Err: errors.New("unexpected EOF")}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := isAssessmentTimeout(test.err); got != test.want {
				t.Fatalf("timeout classification=%v, want %v", got, test.want)
			}
		})
	}
}

func TestFetchAssessmentPageRetriesGatewayStatusThenRecovers(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			doc := assessmentTestDoc(t, "assessment page")
			calls := 0
			var sleeps []time.Duration
			got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
				calls++
				if calls == 1 {
					return doc, &azuretls.Response{StatusCode: status}, errors.New("secret gateway details")
				}
				return doc, &azuretls.Response{StatusCode: 200}, nil
			}, false, func(delay time.Duration) { sleeps = append(sleeps, delay) }, nil)
			if err != nil || got != doc || calls != 2 || !reflect.DeepEqual(sleeps, []time.Duration{500 * time.Millisecond}) {
				t.Fatalf("gateway recovery: err=%v, returnedDoc=%v, calls=%d, sleeps=%v", err, got == doc, calls, sleeps)
			}
		})
	}
}

func TestFetchAssessmentPageCapsGatewayRetriesAndSanitizesFinalError(t *testing.T) {
	doc := assessmentTestDoc(t, "gateway page")
	original := &url.Error{Op: "Get", URL: "https://secret-user:secret-password@example.invalid/index.php?passkey=secret-passkey", Err: errors.New("Cookie: session=secret-cookie")}
	calls := 0
	var sleeps []time.Duration
	got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
		calls++
		return doc, &azuretls.Response{StatusCode: 502, Url: original.URL}, original
	}, false, func(delay time.Duration) { sleeps = append(sleeps, delay) }, nil)
	if got != nil || err == nil || err.Error() != "failed to fetch assessment page: HTTP status 502" {
		t.Fatalf("expected sanitized final gateway failure, got doc=%v, err=%v", got != nil, err)
	}
	if calls != 3 || !reflect.DeepEqual(sleeps, []time.Duration{500 * time.Millisecond, time.Second}) {
		t.Fatalf("gateway retries must stop at three attempts: calls=%d, sleeps=%v", calls, sleeps)
	}
	if errors.Is(err, original) {
		t.Fatal("raw transport details must not remain in the final error chain")
	}
}

func TestFetchAssessmentPageRetriesTimeoutWithinThreeAttemptLimit(t *testing.T) {
	for _, test := range []struct {
		name     string
		statuses []int
		wantErr  bool
	}{
		{"timeout then success", []int{0, 200}, false},
		{"consecutive timeouts", []int{0, 0, 0}, true},
		{"two timeouts then success", []int{0, 0, 200}, false},
		{"gateway timeout success", []int{502, 0, 200}, false},
		{"timeout gateway timeout", []int{0, 502, 0}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := assessmentTestDoc(t, "assessment page")
			rawTimeout := &url.Error{Op: "Get", URL: "https://secret-user:secret-password@example.invalid/index.php?passkey=secret-passkey", Err: context.DeadlineExceeded}
			wrappedTimeout := fmt.Errorf("secret Cookie: session=secret-cookie: %w", rawTimeout)
			calls := 0
			var sleeps []time.Duration
			got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
				if calls >= len(test.statuses) {
					t.Fatal("fetch exceeded the allowed retry sequence")
				}
				status := test.statuses[calls]
				calls++
				if status == 0 {
					return nil, nil, wrappedTimeout
				}
				if status != 200 {
					return doc, &azuretls.Response{StatusCode: status}, errors.New("secret gateway details")
				}
				return doc, &azuretls.Response{StatusCode: 200}, nil
			}, false, func(delay time.Duration) { sleeps = append(sleeps, delay) }, nil)
			wantSleeps := []time.Duration{500 * time.Millisecond}
			if len(test.statuses) == 3 {
				wantSleeps = append(wantSleeps, time.Second)
			}
			if calls != len(test.statuses) || !reflect.DeepEqual(sleeps, wantSleeps) {
				t.Fatalf("retry bound or backoff mismatch: calls=%d, sleeps=%v", calls, sleeps)
			}
			if test.wantErr {
				if got != nil || err == nil || err.Error() != "failed to fetch assessment page: timeout; category=transport_timeout" {
					t.Fatalf("expected safe timeout failure, got doc=%v, err=%v", got != nil, err)
				}
				if errors.Is(err, rawTimeout) || errors.Is(err, wrappedTimeout) || strings.Contains(err.Error(), "secret") {
					t.Fatal("timeout failure exposed raw transport details")
				}
			} else if err != nil || got != doc {
				t.Fatalf("expected retry recovery, got doc=%v, err=%v", got == doc, err)
			}
		})
	}
}

func TestFetchAssessmentPageRetriesFlattenedTimeoutWithinThreeAttempts(t *testing.T) {
	for _, message := range []string{"timeout", "read body: timeout"} {
		for _, recover := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/recover=%v", message, recover), func(t *testing.T) {
				doc := assessmentTestDoc(t, "assessment page")
				rawTimeout := errors.New(message)
				category := "transport_timeout"
				if message == "read body: timeout" {
					category = "body_timeout"
				}
				wrappedTimeout := fmt.Errorf("read failed: %w", rawTimeout)
				unsafeTimeout := fmt.Errorf("Cookie: session=secret-cookie: %w", wrappedTimeout)
				calls := 0
				var sleeps []time.Duration
				got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
					calls++
					if calls > 3 {
						t.Fatal("flattened timeout exceeded three attempts")
					}
					if calls == 3 && recover {
						return doc, &azuretls.Response{StatusCode: 200}, nil
					}
					return nil, nil, unsafeTimeout
				}, false, func(delay time.Duration) { sleeps = append(sleeps, delay) }, nil)
				if calls != 3 || !reflect.DeepEqual(sleeps, []time.Duration{500 * time.Millisecond, time.Second}) {
					t.Fatalf("unexpected flattened timeout retries: calls=%d, sleeps=%v", calls, sleeps)
				}
				if recover {
					if err != nil || got != doc {
						t.Fatalf("flattened timeout should recover, doc=%v, err=%v", got == doc, err)
					}
				} else if got != nil || err == nil || err.Error() != "failed to fetch assessment page: timeout; category="+category {
					t.Fatalf("expected safe flattened timeout failure, doc=%v, err=%v", got != nil, err)
				} else if errors.Is(err, rawTimeout) || errors.Is(err, unsafeTimeout) {
					t.Fatal("raw flattened timeout details remained in the error chain")
				}
			})
		}
	}
}

func TestFetchAssessmentPageDoesNotRetryOtherFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		url    string
		cause  error
		want   string
	}{
		{"unauthorized", 401, "", errors.New("secret HTTP details"), "HTTP status 401"},
		{"forbidden", 403, "", errors.New("secret HTTP details"), "HTTP status 403"},
		{"rate limited", 429, "", errors.New("secret HTTP details"), "HTTP status 429"},
		{"parse error", 200, "", errors.New("secret parse details"), "HTTP status 200"},
		{"transport", 0, "", &url.Error{Op: "Get", URL: "https://example.invalid/?secret=token", Err: errors.New("secret transport details")}, "transport error (*url.Error)"},
		{"URL mentions timeout", 0, "", &url.Error{Op: "Get", URL: "https://example.invalid/?timeout=secret-token", Err: errors.New("unexpected EOF")}, "transport error (*url.Error)"},
		{"login page", 200, "https://example.invalid/login.php?secret=token", nil, "requires login"},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := assessmentTestDoc(t, "response page")
			calls := 0
			got, err := fetchAssessmentPageWithRetry(func() (*goquery.Document, *azuretls.Response, error) {
				calls++
				if test.status == 0 {
					return nil, nil, test.cause
				}
				return doc, &azuretls.Response{StatusCode: test.status, Url: test.url}, test.cause
			}, false, func(time.Duration) { t.Fatal("non-gateway failure must not back off or retry") }, nil)
			if got != nil || err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "secret") {
				t.Fatalf("expected sanitized %s failure, got doc=%v, err=%v", test.name, got != nil, err)
			}
			if calls != 1 {
				t.Fatalf("non-gateway failure made %d attempts, want one", calls)
			}
		})
	}
}

// The fixture contains only the site's assessment text, without account data.
const assessmentTraditionalFixture = `考核名稱：新手考核2025
考核時間：2026-10-21 17:14:05 ~ 2026-11-20 17:14:05
考核指標1：上傳增量, 要求：200 GB, 當前：0.00 KB, 結果：未通過！
考核指標2：下載增量, 要求：200 GB, 當前：0.00 KB, 結果：未通過！
考核指標3：平均做種時間, 要求：200 Hour, 當前：0.00 Hour, 結果：未通過！
考核指標4：魔力增量, 要求：30000 , 當前：0, 結果：未通過！`

const assessmentSimplifiedFixture = `考核名称：新手考核2025
考核时间：2026-10-21 17:14:05 ~ 2026-11-20 17:14:05
考核指标1：上传增量, 要求：200 GB, 当前：220.5 GiB, 结果：通过！
考核指标2：下载增量, 要求：200 GB, 当前：204800 MB, 结果：通过！
考核指标3：平均做种时间, 要求：200 Hour, 当前：200.25 Hour, 结果：通过！
考核指标4：魔力增量, 要求：30,000 , 当前：30,000.5, 结果：通过！`

func assessmentTestDoc(t *testing.T, text string) *goquery.Document {
	t.Helper()
	body := `<html><body><div>其他信息：通过！</div><a href="messages.php">` +
		strings.ReplaceAll(html.EscapeString(text), "\n", "<br>") + `</a></body></html>`
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestParseAssessmentTraditionalNotPassed(t *testing.T) {
	assessment, err := parseAssessment(assessmentTestDoc(t, assessmentTraditionalFixture), nil, 123)
	if err != nil {
		t.Fatal(err)
	}
	location, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	wantStart := time.Date(2026, 10, 21, 17, 14, 5, 0, location).Unix()
	wantEnd := time.Date(2026, 11, 20, 17, 14, 5, 0, location).Unix()
	if assessment.Name != "新手考核2025" || assessment.StartsAt != wantStart || assessment.EndsAt != wantEnd || assessment.UpdatedAt != 123 {
		t.Fatalf("unexpected assessment metadata: %+v", assessment)
	}
	if assessment.UploadedRequired != 200<<30 || assessment.DownloadedRequired != 200<<30 ||
		assessment.SeedHoursRequired != 200 || assessment.BonusRequired != 30000 {
		t.Fatalf("unexpected assessment requirements: %+v", assessment)
	}
	if assessment.Uploaded != 0 || assessment.Downloaded != 0 || assessment.SeedHours != 0 || assessment.Bonus != 0 {
		t.Fatalf("unexpected zero progress: %+v", assessment)
	}
	if assessment.Complete() {
		t.Fatal("未通過 must not be mistaken for 通過")
	}
}

func TestParseAssessmentLiveBannerMarkup(t *testing.T) {
	text := strings.ReplaceAll(html.EscapeString(assessmentTraditionalFixture), "\n", "<br>")
	text = strings.ReplaceAll(text, "未通過！", `<span style="color: red">未通過！</span>`)
	body := `<html><body><a href="messages.php" target="_blank"><font color="white">` + text + `</font></a></body></html>`
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	assessment, err := parseAssessment(doc, nil, 123)
	if err != nil || assessment == nil || assessment.Complete() {
		t.Fatalf("live banner markup should yield an incomplete assessment, got %+v, %v", assessment, err)
	}
}

func TestParseAssessmentSimplifiedComplete(t *testing.T) {
	assessment, err := parseAssessment(assessmentTestDoc(t, assessmentSimplifiedFixture), time.UTC, 456)
	if err != nil {
		t.Fatal(err)
	}
	if assessment.StartsAt != time.Date(2026, 10, 21, 17, 14, 5, 0, time.UTC).Unix() {
		t.Fatalf("configured site timezone ignored: %+v", assessment)
	}
	if assessment.Uploaded != (220<<30)+(1<<29) || assessment.Downloaded != 200<<30 ||
		assessment.SeedHours != 200.25 || assessment.Bonus != 30000.5 || !assessment.Complete() {
		t.Fatalf("unexpected complete assessment: %+v", assessment)
	}
}

func TestParseAssessmentZeroMB(t *testing.T) {
	fixture := strings.ReplaceAll(assessmentTraditionalFixture, "0.00 KB", "0 MB")
	assessment, err := parseAssessment(assessmentTestDoc(t, fixture), nil, 123)
	if err != nil {
		t.Fatal(err)
	}
	if assessment.Uploaded != 0 || assessment.Downloaded != 0 || assessment.Complete() {
		t.Fatalf("zero MB parsed incorrectly: %+v", assessment)
	}
}

func TestAssessmentCompleteUsesReportedNumbers(t *testing.T) {
	fixture := strings.ReplaceAll(assessmentSimplifiedFixture, "结果：通过", "结果：未通过")
	assessment, err := parseAssessment(assessmentTestDoc(t, fixture), nil, 123)
	if err != nil {
		t.Fatal(err)
	}
	if !assessment.Complete() {
		t.Fatal("completion must compare all four numeric progress values")
	}
}

func TestParseAssessmentRejectsIncompleteOrInvalidBanner(t *testing.T) {
	cases := map[string]string{
		"missing requirement": strings.Replace(assessmentTraditionalFixture,
			"考核指標4：魔力增量, 要求：30000 , 當前：0, 結果：未通過！", "", 1),
		"duplicate requirement":    strings.Replace(assessmentTraditionalFixture, "魔力增量", "上傳增量", 1),
		"invalid start date":       strings.Replace(assessmentTraditionalFixture, "2026-10-21", "2026-13-21", 1),
		"invalid end date":         strings.Replace(assessmentTraditionalFixture, "2026-11-20", "2026-02-30", 1),
		"reversed range":           strings.Replace(assessmentTraditionalFixture, "2026-11-20", "2026-10-20", 1),
		"zero requirement":         strings.Replace(assessmentTraditionalFixture, "要求：200 GB", "要求：0 MB", 1),
		"invalid byte unit":        strings.Replace(assessmentTraditionalFixture, "200 GB", "200 bananas", 1),
		"negative traffic":         strings.Replace(assessmentTraditionalFixture, "0.00 KB", "-1 KB", 1),
		"invalid hour unit":        strings.Replace(assessmentTraditionalFixture, "200 Hour", "200 Days", 1),
		"unknown result":           strings.Replace(assessmentTraditionalFixture, "未通過！", "待審核！", 1),
		"nonfinite bonus":          strings.Replace(assessmentTraditionalFixture, "當前：0, 結果", "當前：NaN, 結果", 1),
		"unrecognized requirement": assessmentTraditionalFixture + "\n考核指標5：其他, 要求：1, 當前：1, 結果：通過！",
	}
	for name, text := range cases {
		t.Run(name, func(t *testing.T) {
			assessment, err := parseAssessment(assessmentTestDoc(t, text), nil, 123)
			if err == nil || assessment != nil {
				t.Fatalf("invalid banner should fail closed, got %+v, %v", assessment, err)
			}
		})
	}
}

func TestParseAssessmentRequiresUniqueAnchor(t *testing.T) {
	for name, body := range map[string]string{
		"no banner":        "<html><body>没有考核信息</body></html>",
		"outside anchor":   "<html><body><div>" + assessmentTraditionalFixture + "</div></body></html>",
		"duplicate banner": "<html><body><a>" + assessmentTraditionalFixture + "</a><a>" + assessmentTraditionalFixture + "</a></body></html>",
	} {
		t.Run(name, func(t *testing.T) {
			doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			assessment, err := parseAssessment(doc, nil, 123)
			if err == nil || assessment != nil {
				t.Fatalf("missing or ambiguous banner should fail closed, got %+v, %v", assessment, err)
			}
		})
	}
}

func TestAssessmentCompleteRequiresEveryNumericTarget(t *testing.T) {
	var empty *site.Assessment
	if empty.Complete() || (&site.Assessment{}).Complete() {
		t.Fatal("an empty assessment is not complete")
	}
	assessment, err := parseAssessment(assessmentTestDoc(t, assessmentSimplifiedFixture), nil, 123)
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range []string{"uploaded", "downloaded", "seed hours", "bonus"} {
		t.Run(metric, func(t *testing.T) {
			partial := *assessment
			switch metric {
			case "uploaded":
				partial.Uploaded = partial.UploadedRequired - 1
			case "downloaded":
				partial.Downloaded = partial.DownloadedRequired - 1
			case "seed hours":
				partial.SeedHours = partial.SeedHoursRequired - 0.01
			case "bonus":
				partial.Bonus = partial.BonusRequired - 0.01
			}
			partial.Requirements = append([]site.AssessmentRequirement(nil), assessment.Requirements...)
			for i := range partial.Requirements {
				if map[string]string{"uploaded": site.AssessmentRequirementUpload, "downloaded": site.AssessmentRequirementDownload,
					"seed hours": site.AssessmentRequirementSeedHours, "bonus": site.AssessmentRequirementBonus}[metric] == partial.Requirements[i].Key {
					partial.Requirements[i].Current = partial.Requirements[i].Required - 0.01
				}
			}
			if partial.Complete() {
				t.Fatalf("assessment with incomplete %s must not pass", metric)
			}
		})
	}
}

func TestParseAssessmentBonusPerHour(t *testing.T) {
	for _, test := range []struct {
		name string
		text string
		want float64
	}{
		{"traditional", "你當前每小時能獲取51.25個魔力值 (A = 0)", 51.25},
		{"simplified", "你当前每小时能获取 1,234.5 个魔力值", 1234.5},
		{"zero", "你當前每小時能獲取0個魔力值", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseAssessmentBonusPerHour(assessmentTestDoc(t, test.text))
			if err != nil || got != test.want {
				t.Fatalf("got %v, %v; want %v", got, err, test.want)
			}
		})
	}
	for _, text := range []string{"没有当前时魔", "你当前每小时能获取-1个魔力值", "你当前每小时能获取NaN个魔力值"} {
		if _, err := parseAssessmentBonusPerHour(assessmentTestDoc(t, text)); err == nil {
			t.Fatalf("invalid bonus text was accepted: %q", text)
		}
	}
}

func TestParseAssessmentHnR(t *testing.T) {
	for _, test := range []struct {
		name      string
		link      string
		inspect   int
		unreached int
		limit     int
	}{
		{"live zero counts", `<a href="myhr.php">0/<font color="red">0</font>/20</a>`, 0, 0, 20},
		{"pending and failed", `<a href="myhr.php">7/<font color="red">2</font>/20</a>`, 7, 2, 20},
		{"spacing and root path", `<a href="/myhr.php"> 7 / <font color="red">2</font> / 20 </a>`, 7, 2, 20},
		{"limit reached", `<a href="./myhr.php">0/20/20</a>`, 0, 20, 20},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := `<html><body><span>H&amp;R: [` + test.link + `] 認領: [<a href="claim.php">0/1000</a>]</span>` +
				`<div>H&amp;R: [0/0/99]</div><a href="myhr.php">H&amp;R</a></body></html>`
			doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			got, err := parseAssessmentHnR(doc, 123)
			if err != nil || got == nil {
				t.Fatalf("failed to parse H&R counters: %+v, %v", got, err)
			}
			if got.Inspecting != test.inspect || got.Unreached != test.unreached || got.Limit != test.limit || got.UpdatedAt != 123 {
				t.Fatalf("unexpected H&R counters: %+v", got)
			}
		})
	}
}

func TestParseAssessmentHnRRejectsAmbiguousOrInvalidCounters(t *testing.T) {
	cases := map[string]string{
		"missing":       `<div>H&amp;R: [0/0/20]</div>`,
		"wrong link":    `<a href="claim.php">0/0/20</a>`,
		"duplicate":     `<a href="myhr.php">0/0/20</a><a href="myhr.php">0/0/20</a>`,
		"mixed formats": `<a href="myhr.php">0/0/20</a><a href="myhr.php">0/20</a>`,
		"partial":       `<a href="myhr.php">0/20</a>`,
		"negative":      `<a href="myhr.php">-1/0/20</a>`,
		"fractional":    `<a href="myhr.php">0/0.5/20</a>`,
		"zero limit":    `<a href="myhr.php">0/0/0</a>`,
		"extra counter": `<a href="myhr.php">0/0/20/100</a>`,
		"sections":      `<a href="myhr.php">综合: 0/0/20 特别: 0/0/20</a>`,
		"overflow":      `<a href="myhr.php">99999999999999999999999999/0/20</a>`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			got, err := parseAssessmentHnR(doc, 123)
			if err == nil || got != nil {
				t.Fatalf("invalid H&R counters should fail closed, got %+v, %v", got, err)
			}
		})
	}
	if got, err := parseAssessmentHnR(nil, 123); err == nil || got != nil {
		t.Fatalf("missing H&R document should fail closed, got %+v, %v", got, err)
	}
}
