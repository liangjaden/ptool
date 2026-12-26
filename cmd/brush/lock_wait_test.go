package brush

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sagan/ptool/config"
)

func TestBrushClientLockWaitRetainsExclusion(t *testing.T) {
	previous := config.ConfigDir
	config.ConfigDir = t.TempDir()
	t.Cleanup(func() { config.ConfigDir = previous })
	holder, err := acquireBrushClientLock(context.Background(), "local", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Unlock()
	if other, err := acquireBrushClientLock(context.Background(), "local", 0); other != nil || !errors.Is(err, config.ErrLockBusy) {
		t.Fatalf("zero wait must retain the original nonblocking behavior: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if other, err := acquireBrushClientLock(ctx, "local", time.Second); other != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting must respect cancellation without taking a held lock: %v", err)
	}
	go func() { time.Sleep(30 * time.Millisecond); holder.Unlock() }()
	other, err := acquireBrushClientLock(context.Background(), "local", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Unlock()
	if third, err := acquireBrushClientLock(context.Background(), "local", 0); third != nil || !errors.Is(err, config.ErrLockBusy) {
		t.Fatalf("waiter did not retain exclusive ownership: %v", err)
	}
	if _, err := acquireBrushClientLock(context.Background(), "local", -time.Second); err == nil {
		t.Fatal("negative wait accepted")
	}
}
