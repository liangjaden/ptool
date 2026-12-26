package iyuu

import (
	"fmt"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestBindingNormalizeBuildsStableKeyAndDefaultState(t *testing.T) {
	b := Binding{ClientName: " local ", SiteName: " Site ", LocalInfoHash: " ABCD "}
	if err := b.normalize(); err != nil {
		t.Fatal(err)
	}
	if b.ClientName != "local" || b.SiteName != "Site" || b.LocalInfoHash != "abcd" || b.State != BindingActive {
		t.Fatalf("unexpected normalized binding: %+v", b)
	}
	if b.Key != BindingKey("local", "Site", "abcd") {
		t.Fatalf("unexpected binding key %q", b.Key)
	}
}

func TestBindingNormalizeRejectsUnknownState(t *testing.T) {
	b := Binding{ClientName: "local", SiteName: "site", LocalInfoHash: "abcd", State: "unknown"}
	if err := b.normalize(); err == nil {
		t.Fatal("unknown binding state was accepted")
	}
}

func TestUpsertBindingRowsUsesBoundedBatches(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file::memory:?cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Binding{}); err != nil {
		t.Fatal(err)
	}
	rows := make([]Binding, 0, bindingInsertBatchSize*4+3)
	for i := 0; i < bindingInsertBatchSize*4+3; i++ {
		row := Binding{ClientName: "local", SiteName: "site", LocalInfoHash: fmt.Sprintf("%040x", i), State: BindingActive}
		if err := row.normalize(); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	if err := upsertBindingRows(db, rows); err != nil {
		t.Fatalf("bounded binding insert failed: %v", err)
	}
	var count int64
	if err := db.Model(&Binding{}).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != int64(len(rows)) {
		t.Fatalf("inserted %d bindings, want %d", count, len(rows))
	}
}
