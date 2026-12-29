package xseed

import (
	"testing"

	"github.com/sagan/ptool/client"
)

func TestInventoryBindingRowsIncludesPendingReviewInventory(t *testing.T) {
	rows := inventoryBindingRows("local", []*client.Torrent{
		{InfoHash: "ABC", Category: "_iyuu", Tags: []string{"_xseed", "site:audiences"},
			ContentPath: "/downloads/a", Size: 100, SizeTotal: 100, SizeCompleted: 100},
		{InfoHash: "DEF", Category: "_iyuu", Tags: []string{"_xseed", "_xseed_pending", "site:ubits"},
			ContentPath: "/downloads/b", Size: 100, SizeTotal: 100, SizeCompleted: 50},
		{InfoHash: "ignored", Category: "_brush", Tags: []string{"site:audiences"}},
	})
	if len(rows) != 2 {
		t.Fatalf("got %d binding rows, want 2: %+v", len(rows), rows)
	}
	if rows[0].ClientName != "local" || rows[0].SiteName != "audiences" || rows[0].State != "active" || rows[0].LocalInfoHash != "ABC" {
		t.Fatalf("unexpected active row: %+v", rows[0])
	}
	if rows[1].SiteName != "ubits" || rows[1].State != "pending" || rows[1].LocalInfoHash != "DEF" {
		t.Fatalf("unexpected pending row: %+v", rows[1])
	}
}
