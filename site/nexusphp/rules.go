package nexusphp

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/sagan/ptool/site"
)

// GetRuleSnapshot fetches the authenticated FAQ and returns the strongest
// numeric rank currently published by the site. It is read-only and never
// changes client tasks.
func (npclient *Site) GetRuleSnapshot() (site.RuleSnapshot, error) {
	doc, err := npclient.getAssessmentPage("faq.php")
	if err != nil {
		return site.RuleSnapshot{}, err
	}
	rules := ParseRankRules(doc.Find("body").Text())
	if len(rules) == 0 {
		return site.RuleSnapshot{}, fmt.Errorf("no numeric rank rules found")
	}
	best := rules[len(rules)-1]
	return rulesToSnapshot(npclient.GetName(), npclient.SiteConfig.Url+"faq.php", best), nil
}

// RankRule is the normalized rank requirement parsed from a NexusPHP FAQ.
type RankRule struct {
	Name             string
	Weeks            int64
	DownloadedBytes  int64
	Ratio            float64
	SeedingPoints    float64
	RetentionEligible bool
}

var rankRuleRE = regexp.MustCompile(`(?s)注册至少\s*([0-9]+)\s*周.*?下载至少\s*([0-9]+(?:\.[0-9]+)?)\s*(G|T)(?:B)?[，,。；;\s].*?分享率(?:大于|至少)?\s*([0-9]+(?:\.[0-9]+)?).*?做种积分(?:大于|达到)?\s*([0-9]+(?:\.[0-9]+)?)\s*(万|W)`)

// ParseRankRules extracts only complete numeric rank rows. Incomplete or
// administrative rows are ignored so they cannot affect scheduling.
func ParseRankRules(text string) []RankRule {
	text = strings.Join(strings.Fields(text), " ")
	matches := rankRuleRE.FindAllStringSubmatch(text, -1)
	result := make([]RankRule, 0, len(matches))
	for _, m := range matches {
		weeks, _ := strconv.ParseInt(m[1], 10, 64)
		download, _ := strconv.ParseFloat(m[2], 64)
		ratio, _ := strconv.ParseFloat(m[4], 64)
		points, _ := strconv.ParseFloat(m[5], 64)
		if strings.EqualFold(m[3], "T") { download *= 1024 }
		result = append(result, RankRule{Name: "rank", Weeks: weeks,
			DownloadedBytes: int64(download * (1 << 30)), Ratio: ratio,
			SeedingPoints: points * 10000, RetentionEligible: true})
	}
	return result
}

func rulesToSnapshot(siteName, source string, r RankRule) site.RuleSnapshot {
	return site.RuleSnapshot{Site: siteName, Source: source, RetentionRank: r.Name,
		// FAQ rank requirements describe a potential upgrade target. They do
		// not prove that the account is currently in newcomer assessment or
		// retention stage, so leave lifecycle priority at its maintenance
		// default. Dedicated assessment workers may override it with observed
		// account state.
		RetentionStage: site.LifecycleStage(5),
		DownloadRequired: r.DownloadedBytes, RatioRequired: r.Ratio,
		BonusRequired: r.SeedingPoints}
}
