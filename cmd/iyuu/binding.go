package iyuu

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sagan/ptool/config"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	BindingCandidate = "candidate"
	BindingPending   = "pending"
	BindingActive    = "active"
	BindingDrain     = "drain-requested"
	BindingDetached  = "detached"
	BindingPreserved = "file-preserved"
	BindingReclaimed = "reclaimed"
	// SQLite on production is built with a low host parameter limit. A binding
	// row has many columns, so keep inventory writes well below that limit and
	// let GORM commit each bounded batch inside its transaction. Eight rows
	// leave headroom for future columns below the 250-variable builds in use.
	bindingInsertBatchSize = 8
)

// Binding is the local lifecycle record for one IYUU site binding. The IYUU
// API cache answers which site torrent matches a source hash. This record
// answers whether the local binding is still useful, protected, detached, or
// temporarily suppressed from re-addition.
type Binding struct {
	Key            string `gorm:"primaryKey"`
	ClientName     string `gorm:"index"`
	SiteName       string `gorm:"index"`
	SiteSID        int64  `gorm:"index"`
	SiteTorrentID  int64
	LocalInfoHash  string `gorm:"index"`
	SourceInfoHash string `gorm:"index"`
	AssetKey       string `gorm:"index"`
	Purpose        string `gorm:"index"`
	State          string `gorm:"index"`
	HardObligation bool
	ValueScore     float64
	VerifiedAt     int64
	ObservedAt     int64
	DetachedAt     int64
	ReaddAfter     int64
	Reason         string
}

func BindingKey(clientName, siteName, localInfoHash string) string {
	return strings.Join([]string{clientName, siteName, strings.ToLower(localInfoHash)}, "\x00")
}

func (b *Binding) normalize() error {
	b.ClientName = strings.TrimSpace(b.ClientName)
	b.SiteName = strings.TrimSpace(b.SiteName)
	b.LocalInfoHash = strings.ToLower(strings.TrimSpace(b.LocalInfoHash))
	b.SourceInfoHash = strings.ToLower(strings.TrimSpace(b.SourceInfoHash))
	b.AssetKey = strings.TrimSpace(b.AssetKey)
	b.Purpose = strings.TrimSpace(b.Purpose)
	if b.ClientName == "" || b.SiteName == "" || b.LocalInfoHash == "" {
		return fmt.Errorf("binding requires client, site and local info hash")
	}
	if b.State == "" {
		b.State = BindingActive
	}
	switch b.State {
	case BindingCandidate, BindingPending, BindingActive, BindingDrain, BindingDetached, BindingPreserved, BindingReclaimed:
	default:
		return fmt.Errorf("invalid IYUU binding state %q", b.State)
	}
	b.Key = BindingKey(b.ClientName, b.SiteName, b.LocalInfoHash)
	return nil
}

// WithBindingDBLock serializes lifecycle writes and read-modify-write
// decisions across the Go and Python IYUU workers. It deliberately does not
// hold the lock during qBittorrent or site requests.
func WithBindingDBLock(ctx context.Context, action func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	lock, err := config.LockConfigDirFileContext(ctx, "iyuu-binding.lock", 100*time.Millisecond)
	if err != nil {
		return err
	}
	defer lock.Unlock()
	return action()
}

func UpsertBinding(ctx context.Context, binding Binding) error {
	if err := binding.normalize(); err != nil {
		return err
	}
	return WithBindingDBLock(ctx, func() error {
		return upsertBindingRows(Db(), []Binding{binding})
	})
}

func UpsertBindings(ctx context.Context, bindings []Binding) error {
	if len(bindings) == 0 {
		return nil
	}
	for i := range bindings {
		if err := bindings[i].normalize(); err != nil {
			return err
		}
	}
	return WithBindingDBLock(ctx, func() error {
		return upsertBindingRows(Db(), bindings)
	})
}

func upsertBindingRows(db *gorm.DB, bindings []Binding) error {
	if db == nil || len(bindings) == 0 {
		return nil
	}
	return db.Clauses(clause.OnConflict{UpdateAll: true}).CreateInBatches(&bindings, bindingInsertBatchSize).Error
}

func MarkBindingDrain(ctx context.Context, clientName, siteName, localInfoHash, reason string, now, readdAfter int64) error {
	key := BindingKey(clientName, siteName, localInfoHash)
	return WithBindingDBLock(ctx, func() error {
		var binding Binding
		if err := Db().Where("key = ?", key).First(&binding).Error; err != nil {
			return err
		}
		if binding.HardObligation {
			return fmt.Errorf("binding %s is a hard obligation", key)
		}
		binding.State = BindingDrain
		binding.ObservedAt = now
		binding.Reason = reason
		binding.ReaddAfter = readdAfter
		return Db().Save(&binding).Error
	})
}

func MarkBindingDetached(ctx context.Context, clientName, siteName, localInfoHash, state, reason string, now, readdAfter int64) error {
	if state != BindingDetached && state != BindingPreserved && state != BindingReclaimed {
		return fmt.Errorf("invalid detached binding state %q", state)
	}
	key := BindingKey(clientName, siteName, localInfoHash)
	return WithBindingDBLock(ctx, func() error {
		var binding Binding
		if err := Db().Where("key = ?", key).First(&binding).Error; err != nil {
			return err
		}
		if binding.HardObligation {
			return fmt.Errorf("binding %s is a hard obligation", key)
		}
		binding.State = state
		binding.DetachedAt = now
		binding.ObservedAt = now
		binding.ReaddAfter = readdAfter
		binding.Reason = reason
		return Db().Save(&binding).Error
	})
}

func ListBindings(ctx context.Context, clientName string, states ...string) ([]Binding, error) {
	if strings.TrimSpace(clientName) == "" {
		return nil, fmt.Errorf("missing IYUU client name")
	}
	var rows []Binding
	query := Db().Where("client_name = ?", clientName)
	if len(states) > 0 {
		query = query.Where("state IN ?", states)
	}
	if err := query.Order("value_score ASC, observed_at ASC, key ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	return rows, nil
}

func BindingSuppressed(clientName, siteName, localInfoHash string, now int64) (bool, error) {
	var binding Binding
	err := Db().Where("key = ?", BindingKey(clientName, siteName, localInfoHash)).First(&binding).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return (binding.State == BindingDetached || binding.State == BindingPreserved || binding.State == BindingReclaimed) &&
		binding.ReaddAfter > now, nil
}
