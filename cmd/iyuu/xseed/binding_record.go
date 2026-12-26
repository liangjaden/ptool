package xseed

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/cmd/common"
	"github.com/sagan/ptool/cmd/iyuu"
)

func inventoryBindingRows(clientName string, torrents []*client.Torrent) []iyuu.Binding {
	rows := make([]iyuu.Binding, 0)
	for _, t := range torrents {
		if t == nil || t.InfoHash == "" || t.Category != "_iyuu" || !t.HasTag("_xseed") {
			continue
		}
		purpose := "safe-cross-seed"
		state := iyuu.BindingActive
		if t.HasTag(client.XseedPendingTag) || !t.IsFullComplete() || t.Downloaded != 0 {
			state = iyuu.BindingPending
		}
		assetKey := strings.TrimSpace(t.ContentPath)
		if assetKey == "" {
			assetKey = t.InfoHash
		}
		seenSites := map[string]bool{}
		for _, tag := range t.Tags {
			name, ok := strings.CutPrefix(tag, "site:")
			if !ok || name == "" || seenSites[name] || slices.Contains([]string{"_all", ""}, name) {
				continue
			}
			seenSites[name] = true
			rows = append(rows, iyuu.Binding{
				ClientName:    clientName,
				SiteName:      name,
				LocalInfoHash: t.InfoHash,
				AssetKey:      assetKey,
				Purpose:       purpose,
				State:         state,
				ObservedAt:    time.Now().Unix(),
			})
		}
	}
	return rows
}

func recordInventoryBindings(ctx context.Context, clientName string, torrents []*client.Torrent) error {
	return iyuu.UpsertBindings(ctx, inventoryBindingRows(clientName, torrents))
}

// recordVerifiedBinding persists a confirmed local IYUU binding. The qB task
// remains the source of truth for its live state. This record supplies the
// lifecycle data needed by later demand-driven detach/reclaim passes.
func recordVerifiedBinding(ctx context.Context, clientName, siteName string, result common.XseedResult, source *client.Torrent) error {
	if !result.Verified || result.Hash == "" || source == nil || source.InfoHash == "" {
		return fmt.Errorf("cannot record unverified IYUU binding")
	}
	assetKey := strings.TrimSpace(source.ContentPath)
	if assetKey == "" {
		assetKey = source.InfoHash
	}
	now := time.Now().Unix()
	return iyuu.UpsertBinding(ctx, iyuu.Binding{
		ClientName:     clientName,
		SiteName:       siteName,
		LocalInfoHash:  result.Hash,
		SourceInfoHash: source.InfoHash,
		AssetKey:       assetKey,
		Purpose:        "safe-cross-seed",
		State:          iyuu.BindingActive,
		VerifiedAt:     now,
		ObservedAt:     now,
	})
}

func recordExistingBinding(ctx context.Context, clientName, siteName string, existing, source *client.Torrent) error {
	if existing == nil || existing.InfoHash == "" || source == nil || source.InfoHash == "" {
		return fmt.Errorf("cannot record incomplete existing IYUU binding")
	}
	assetKey := strings.TrimSpace(existing.ContentPath)
	if assetKey == "" {
		assetKey = strings.TrimSpace(source.ContentPath)
	}
	if assetKey == "" {
		assetKey = source.InfoHash
	}
	now := time.Now().Unix()
	return iyuu.UpsertBinding(ctx, iyuu.Binding{
		ClientName:     clientName,
		SiteName:       siteName,
		LocalInfoHash:  existing.InfoHash,
		SourceInfoHash: source.InfoHash,
		AssetKey:       assetKey,
		Purpose:        "safe-cross-seed",
		State:          iyuu.BindingActive,
		VerifiedAt:     now,
		ObservedAt:     now,
	})
}
