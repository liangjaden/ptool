package qbittorrent

import "github.com/sagan/ptool/client"

// Some qB responses omit is_seed on all but the first file. Only xseed
// may substitute explicit evidence from the complete piece map.
func (c *Client) XseedContents(hash string) ([]*client.TorrentContentFile, error) {
	return c.contentsForMode(hash, true)
}
func fileComplete(f apiTorrentContent, xseed, fallback bool) bool {
	if !xseed {
		return f.Is_seed != nil && *f.Is_seed
	}
	return f.Progress == 1 && f.Priority > 0 && ((f.Is_seed != nil && *f.Is_seed) || (f.Is_seed == nil && fallback))
}
func needsPieceEvidence(files []apiTorrentContent) bool {
	missing := false
	for _, f := range files {
		if !fileComplete(f, true, true) {
			return false
		}
		missing = missing || f.Is_seed == nil
	}
	return missing
}
func completePieces(files []apiTorrentContent, states []int) bool {
	if len(states) == 0 || !needsPieceEvidence(files) {
		return false
	}
	var last int64 = -1
	for _, f := range files {
		r := f.Piece_range
		if len(r) != 2 || r[0] < 0 || r[0] > last+1 || r[1] < r[0] || r[1] >= int64(len(states)) {
			return false
		}
		last = max(last, r[1])
	}
	if last != int64(len(states))-1 {
		return false
	}
	for _, s := range states {
		if s != 2 {
			return false
		}
	}
	return true
}
