package nexusphp

import (
	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/site"
	"strings"
	"testing"
)

func TestHDPartialPass(t *testing.T) {
	d, _ := goquery.NewDocumentFromReader(strings.NewReader("做种积分：5350.3 离新人考核结束还有 22天5时 做种率： 还需要 13.786 上传量： 已通过 下载量： 还需要 65.89 GB 做种积分： 还需要 6649.7"))
	a, e := parseHDHomeAssessment(d, nil, 1800000000)
	if e != nil || !a.Valid() || a.Complete() {
		t.Fatal(a, e)
	}
	_, v, _ := a.Requirement(site.AssessmentRequirementBonus)
	if v < 5350 || v > 5351 {
		t.Fatal(v)
	}
}
