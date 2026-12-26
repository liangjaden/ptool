package brush

import (
	"github.com/sagan/ptool/cmd/brush/strategy"
	"github.com/sagan/ptool/site"
)

// Explain a zero score without changing the strategy's admission decision.
func ratioCandidateRejection(row *site.Torrent, options *strategy.BrushSiteOptionStruct) string {
	switch {
	case row.IsActive:
		return "already_active"
	case row.Size < options.TorrentMinSizeLimit:
		return "below_size_limit"
	case row.Size > options.TorrentMaxSizeLimit:
		return "above_size_limit"
	case !options.AllowZeroSeeders && row.Seeders == 0:
		return "no_seeders"
	case row.Leechers <= 0:
		return "no_download_demand"
	case row.MatchFiltersOr(options.Excludes):
		return "excluded"
	case row.HasAnyTag(options.ExcludeTags):
		return "excluded_tag"
	default:
		return "zero_score_or_policy"
	}
}
