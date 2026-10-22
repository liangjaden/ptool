package client

import "strings"

// Assessment torrents remain protected until explicitly released by the user.
// A site's H&R status must never be inferred from elapsed wall-clock time.
const AssessmentTag = "_assessment"
const AssessmentCategoryPrefix = "assessment-"

// AssessmentGraduatedBrushTag records a normal brush task admitted only after
// fresh site proof that every assessment requirement passed and its deadline
// elapsed. It never releases an existing assessment or H&R protection marker.
const AssessmentGraduatedBrushTag = "_post_assessment"

// IsBrushProtected applies across sites, including when space is reclaimed for
// a different site. Category and tags provide independent protection markers.
func (torrent *Torrent) IsBrushProtected() bool {
	if torrent == nil {
		return true
	}
	if strings.HasPrefix(torrent.Category, AssessmentCategoryPrefix) {
		return true
	}
	for _, tag := range torrent.Tags {
		switch tag {
		case "nodel", "_nodel", "_hr", AssessmentTag:
			return true
		}
	}
	return false
}

// DownloadSpaceAvailable reserves the remaining contents of all accepted
// torrents, including paused ones. Planned deletions are not free disk space.
func DownloadSpaceAvailable(status *Status, reserve int64) int64 {
	if status == nil || status.FreeSpaceOnDisk < 0 {
		return 0
	}
	return max(int64(0), status.FreeSpaceOnDisk-max(int64(0), status.UnfinishedSize)-max(int64(0), reserve))
}
