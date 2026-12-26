package site

// BuiltinRule returns the last independently verified public account rule for
// a site. It is a fallback for planning and documentation only. Authenticated
// snapshots remain preferred whenever they are fresh.
func BuiltinRule(name string) (RuleSnapshot, bool) {
	var r RuleSnapshot
	switch name {
	case "hh":
		r = RuleSnapshot{Site: name, Source: "https://hhanclub.net/faq.php", RetentionRank: "Nexus Master", TimeRequired: 100 * 7 * 24 * 3600 * 1e9, DownloadRequired: 3 << 40, RatioRequired: 4.55, BonusRequired: 1500000}
	case "zmpt":
		r = RuleSnapshot{Site: name, Source: "https://zmpt.cc/faq.php", RetentionRank: "Nexus Master", TimeRequired: 100 * 7 * 24 * 3600 * 1e9, DownloadRequired: 3 << 40, RatioRequired: 4.55, BonusRequired: 1500000}
	case "ilolicon":
		r = RuleSnapshot{Site: name, Source: "https://mua.xloli.cc/faq.php", RetentionRank: "Nexus Master", TimeRequired: 100 * 7 * 24 * 3600 * 1e9, DownloadRequired: 3 << 40, RatioRequired: 4.55, BonusRequired: 3000000}
	case "ubits":
		r = RuleSnapshot{Site: name, Source: "https://ubits.club/faq.php", RetentionRank: "rank", DownloadRequired: 2 << 30, RatioRequired: 7, BonusRequired: 2000000}
	case "hdhome":
		r = RuleSnapshot{Site: name, Source: "https://hdhome.org/faq.php", RetentionRank: "rank", DownloadRequired: 10 << 30, RatioRequired: 10, BonusRequired: 1000000}
	case "qingwa":
		r = RuleSnapshot{Site: name, Source: QingwaRetentionRulesURL, RetentionRank: "妙蛙花", TimeRequired: 364 * 24 * 3600 * 1e9, DownloadRequired: 4096 << 30, RatioRequired: 5.9, BonusRequired: 640000}
	default:
		return RuleSnapshot{}, false
	}
	r.RetentionStage = 5
	return r, true
}
