package site

import "testing"

func TestScopedTorrentErrors(t *testing.T) {
	for _, tc := range []struct {
		name, location, body string
		want                 error
	}{
		{"mteam", "", "<p>種子未找到</p>", ErrTorrentGone},
		{"qingwa", "", "<h1>错误</h1>你没有该权限", ErrTorrentPermission},
		{"other", "", "错误 你没有该权限", nil},
		{"qingwa", "/login.php", "错误 你没有该权限", ErrMetadataLogin},
		{"mteam", "", "too many requests 種子未找到", ErrMetadataLimit},
		{"mteam", "", "unknown", nil},
	} {
		if got := MetadataPageError(tc.name, tc.location, []byte(tc.body)); got != tc.want {
			t.Errorf("%s got %v", tc.name, got)
		}
	}
}
