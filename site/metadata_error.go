package site

import (
	"errors"
	"strings"
)

var (
	ErrMetadataLogin     = errors.New("login required")
	ErrMetadataLimit     = errors.New("too many requests")
	ErrTorrentGone       = errors.New("torrent not found")
	ErrTorrentPermission = errors.New("torrent permission denied")
)

// Only classify known HTTP 200 error pages. Never return response text,
// download links or the user's account data in an error.
func MetadataPageError(name, location string, body []byte) error {
	if len(body) > 128*1024 || (name != "mteam" && name != "qingwa") {
		return nil
	}
	s := strings.ToLower(string(body))
	if strings.Contains(strings.ToLower(location), "/login") || strings.Contains(s, "type=\"password\"") || strings.Contains(s, "type='password'") || strings.Contains(s, "请先登录") || strings.Contains(s, "請先登入") {
		return ErrMetadataLogin
	}
	if strings.Contains(s, "too many requests") || strings.Contains(s, "下载次数超过流控限制") || strings.Contains(s, "請求過於頻繁") {
		return ErrMetadataLimit
	}
	if name == "mteam" && len(body) <= 1024 && strings.Contains(s, "種子未找到") {
		return ErrTorrentGone
	}
	if name == "qingwa" && strings.Contains(s, "错误") && strings.Contains(s, "你没有该权限") {
		return ErrTorrentPermission
	}
	return nil
}
