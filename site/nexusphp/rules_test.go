package nexusphp

import "testing"

func TestParseRankRules(t *testing.T) {
	rules := ParseRankRules("Power User 必须注册至少5周，并且下载至少200GB，分享率大于2.0，做种积分大于5万。")
	if len(rules) < 1 || rules[0].Weeks != 5 || rules[0].DownloadedBytes != 200*(1<<30) {
		t.Fatalf("unexpected rules: %+v", rules)
	}
}

func TestParseRankRulesCompactChineseUnits(t *testing.T) {
	rules := ParseRankRules("Elite User 必须注册至少8周，并且下载至少386G，分享率大于2.5，做种积分10万分。")
	if len(rules) != 1 || rules[0].Weeks != 8 || rules[0].DownloadedBytes != 386*(1<<30) || rules[0].SeedingPoints != 100000 {
		t.Fatalf("unexpected compact rule: %+v", rules)
	}
}
