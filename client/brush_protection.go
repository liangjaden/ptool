package client

import "strings"

// Assessment torrents remain protected until explicitly released by the user.
// A site's H&R status must never be inferred from elapsed wall-clock time.
const AssessmentTag = "_assessment"
const AssessmentCategoryPrefix = "assessment-"

// RetentionTag marks the explicit, bounded long-term seeding pool. Keep the
// marker independent of nodel so another site's space reclamation cannot
// silently dismantle the pool if that convenience tag is removed.
const RetentionTag = "_retention"

// BrushHRPendingTag is discharged only by an explicit site H&R review, never
// by local seed time or a zero unread-notification counter.
const BrushHRPendingTag = "_hr_pending"
const RatioBrushTag = "_ratio_brush"
const QingwaRatioHoldTag = "_qingwa_ratio_hold"
const QingwaProgressTag = "_qingwa_progress"
const QingwaDeferredTag = "_qingwa_deferred"

// A separate category also isolates goal tasks from older brush executables.
const QingwaProgressCategory = "qingwa-progress"

// XseedPendingTag protects a new shared-file reference until a real hash check
// has completed. A source marker is scoped to one new hash and is retained if
// that new reference cannot yet be confirmed at the same content path.
const XseedPendingTag = "_xseed_pending"
const XseedSourcePendingPrefix = "_xseed_source_pending:"

// Purpose tags keep cross-module ownership explicit while categories remain
// compatible with existing qBittorrent schedules.
const SafeCrossSeedTag = "_safe_cross_seed"
const OfficialPointTag = "_official_point"
const DynamicOfficialTag = "_dynamic_official"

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
		if strings.HasPrefix(tag, XseedSourcePendingPrefix) {
			return true
		}
		switch tag {
		case "nodel", "_nodel", "_hr", BrushHRPendingTag, AssessmentTag, RetentionTag, XseedPendingTag, QingwaRatioHoldTag, QingwaProgressTag:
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
