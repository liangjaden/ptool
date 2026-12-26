package nexusphp

import (
	"strings"
	"testing"
	"time"

	"github.com/PuerkitoBio/goquery"
)

func newSiteAssessmentDoc(t *testing.T, body string) *goquery.Document {
	t.Helper()
	doc, err := goquery.NewDocumentFromReader(strings.NewReader("<html><body>" + body + "</body></html>"))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestUBitsAssessmentParsingUsesOfficialGoal(t *testing.T) {
	doc := newSiteAssessmentDoc(t, `<a>考核名称：2025新手入站考核 考核时间：2026-12-10 16:17:02 ~ 2027-01-09 16:17:02 考核指标1：上传增量, 要求：100 GB, 当前：0.00 KB, 结果：未通过！ 考核指标2：做种积分增量, 要求：3000, 当前：0, 结果：未通过！</a>`)
	a, err := parseUBitsAssessment(doc, time.FixedZone("CST", 8*3600), 100)
	if err != nil || a == nil || len(a.Requirements) != 2 || a.BonusRequired != 3000 || a.UploadedRequired != 100<<30 {
		t.Fatalf("assessment=%+v err=%v", a, err)
	}
}

func TestHDHomeAssessmentParsingUsesRemainingCounters(t *testing.T) {
	doc := newSiteAssessmentDoc(t, `离新人考核结束还有 29天23时 做种率：还需要 30.000 上传量：还需要 300.00 GB 下载量：还需要 100.00 GB 做种积分：还需要 12000`)
	a, err := parseHDHomeAssessment(doc, time.FixedZone("CST", 8*3600), 100*3600)
	if err != nil || a == nil || len(a.Requirements) != 4 || a.EndsAt <= a.StartsAt {
		t.Fatalf("assessment=%+v err=%v", a, err)
	}
	if a.Requirements[0].Required != 300*float64(1<<30) || a.Requirements[1].Required != 100*float64(1<<30) || a.Requirements[2].Required != 12000 {
		t.Fatalf("unexpected requirements: %+v", a.Requirements)
	}
}
