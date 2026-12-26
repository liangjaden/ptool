package common

import (
	"context"
	"fmt"
	"time"

	"github.com/gofrs/flock"
	"github.com/sagan/ptool/client"
)

type phaseKey struct{}
type clientPhase struct {
	lock *flock.Flock
	ci   client.Client
}

// ClientPhases is scoped to a single serial command. The caller owns the
// original lock and defers its Unlock. Account/ledger locks remain held.
func ClientPhases(ctx context.Context, lock *flock.Flock, ci client.Client) context.Context {
	return context.WithValue(ctx, phaseKey{}, clientPhase{lock, ci})
}

// SiteRead only wraps remote reads. Callers must return on a lock error
// and refresh admission and target state before writing. Without a phase
// (e.g. an embedded caller) ownership stays with the caller.
func SiteRead(ctx context.Context, read func()) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	phase, ok := ctx.Value(phaseKey{}).(clientPhase)
	if !ok {
		read()
		return ctx.Err()
	}
	if !phase.lock.Locked() {
		return fmt.Errorf("client lock not held before site read")
	}
	if err := phase.lock.Unlock(); err != nil {
		return fmt.Errorf("release client for site read: %w", err)
	}
	read()
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	acquired, err := phase.lock.TryLockContext(wait, 50*time.Millisecond)
	if err != nil {
		return fmt.Errorf("reacquire client after site read: %w", err)
	}
	if !acquired {
		return fmt.Errorf("client unavailable after site read")
	}
	phase.ci.PurgeCache()
	return ctx.Err()
}

func HasClientPhases(ctx context.Context) bool {
	_, ok := ctx.Value(phaseKey{}).(clientPhase)
	return ok
}
