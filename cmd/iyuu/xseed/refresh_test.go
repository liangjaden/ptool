package xseed

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/sagan/ptool/cmd/iyuu"
	"gorm.io/gorm"
)

func TestRefreshSnapshot(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	conn, _ := db.DB()
	defer conn.Close()
	if err = db.AutoMigrate(&iyuu.Torrent{}, &iyuu.Site{}, &iyuu.Meta{}); err != nil {
		t.Fatal(err)
	}
	sites := []iyuu.Site{{Sid: 1}}
	hashes := make([]string, 301)
	for i := range hashes {
		hashes[i] = fmt.Sprint(i)
	}
	type result = map[string][]iyuu.IyuuTorrentInfoHash
	hits := func(batch []string) (result, error) {
		return result{batch[0]: {{Sid: 1, Torrent_id: 2, Info_hash: "target"}}}, nil
	}
	if err = refresh(db, sites, hashes[:1], "old", hits); err != nil {
		t.Fatal(err)
	}
	fail := errors.New("second batch")
	if err = refresh(db, sites, hashes, "new", func(batch []string) (result, error) {
		if len(batch) == iyuu.MAX_INTOHASH_NUMBER {
			return result{}, nil
		}
		return nil, fail
	}); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	var scope iyuu.Meta
	if err = db.First(&scope, "key = ?", "queryScope").Error; err != nil || scope.Value != "old" {
		t.Fatal(scope, err)
	}
	var n int64
	if err = db.Model(&iyuu.Torrent{}).Count(&n).Error; err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if err = refresh(db, sites, hashes, "new", func([]string) (result, error) { return result{}, nil }); err != nil {
		t.Fatal(err)
	}
	if err = db.Model(&iyuu.Torrent{}).Count(&n).Error; err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestTorrentID(t *testing.T) {
	for _, v := range []string{"42", `"42"`, "null", "-1", `"x"`} {
		var row iyuu.IyuuTorrentInfoHash
		err := json.Unmarshal([]byte(`{"sid":3,"torrent_id":`+v+`,"info_hash":"abc"}`), &row)
		if (err == nil) != (v == "42" || v == `"42"`) || err == nil && (row.Torrent_id != 42 || row.Sid != 3 || row.Info_hash != "abc") {
			t.Fatal(v, row, err)
		}
	}
}
