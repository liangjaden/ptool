package config

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gofrs/flock"
)

func lockTestConfigDir(t *testing.T) {
	t.Helper()
	previous := ConfigDir
	ConfigDir = t.TempDir()
	t.Cleanup(func() { ConfigDir = previous })
}

func lockTestAcquire(t *testing.T, name string) *flock.Flock {
	t.Helper()
	lock, err := LockConfigDirFile(name)
	if err != nil || lock == nil {
		t.Fatalf("initial lock failed: lock=%v, err=%v", lock, err)
	}
	t.Cleanup(func() { lock.Unlock() })
	return lock
}

type lockTestResult struct {
	lock *flock.Flock
	err  error
}

func TestLockConfigDirFileBusyReturnsImmediately(t *testing.T) {
	lockTestConfigDir(t)
	const name = "client-immediate.lock"
	lockTestAcquire(t, name)
	result := make(chan lockTestResult, 1)
	go func() {
		lock, err := LockConfigDirFile(name)
		result <- lockTestResult{lock, err}
	}()
	select {
	case got := <-result:
		if got.lock != nil {
			got.lock.Unlock()
			t.Fatal("second caller acquired an already held lock")
		}
		if !errors.Is(got.err, ErrLockBusy) {
			t.Fatalf("busy error must remain distinguishable: %v", got.err)
		}
		if strings.Contains(got.err.Error(), "%!") {
			t.Fatalf("busy error contains a nil wrapping formatting artifact: %v", got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("existing lock API must return immediately when busy")
	}
}

func TestLockConfigDirFileContextWaitsAndRetainsExclusiveOwnership(t *testing.T) {
	lockTestConfigDir(t)
	const name = "client-wait.lock"
	holder := lockTestAcquire(t, name)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	result := make(chan lockTestResult, 1)
	go func() {
		close(started)
		lock, err := LockConfigDirFileContext(ctx, name, 5*time.Millisecond)
		result <- lockTestResult{lock, err}
	}()
	<-started
	select {
	case got := <-result:
		if got.lock != nil {
			got.lock.Unlock()
		}
		t.Fatalf("waiting caller returned before the holder released: %+v", got)
	case <-time.After(40 * time.Millisecond):
	}
	if err := holder.Unlock(); err != nil {
		t.Fatal(err)
	}
	var got lockTestResult
	select {
	case got = <-result:
	case <-ctx.Done():
		t.Fatalf("waiter failed to acquire a released lock: %v", ctx.Err())
	}
	if got.err != nil || got.lock == nil {
		t.Fatalf("waiter failed after release: lock=%v, err=%v", got.lock, got.err)
	}
	t.Cleanup(func() { got.lock.Unlock() })
	if third, err := LockConfigDirFile(name); third != nil || !errors.Is(err, ErrLockBusy) {
		if third != nil {
			third.Unlock()
		}
		t.Fatalf("waiter must own the exclusive lock: lock=%v, err=%v", third, err)
	}
	if err := got.lock.Unlock(); err != nil {
		t.Fatal(err)
	}
	lockTestAcquire(t, name)
}

func TestLockConfigDirFileContextCancellation(t *testing.T) {
	lockTestConfigDir(t)
	const name = "client-cancel.lock"
	holder := lockTestAcquire(t, name)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	result := make(chan lockTestResult, 1)
	go func() {
		close(started)
		lock, err := LockConfigDirFileContext(ctx, name, time.Millisecond)
		result <- lockTestResult{lock, err}
	}()
	<-started
	select {
	case got := <-result:
		if got.lock != nil {
			got.lock.Unlock()
		}
		t.Fatalf("busy context caller must wait until cancellation: %+v", got)
	case <-time.After(30 * time.Millisecond):
	}
	cancel()
	select {
	case got := <-result:
		if got.lock != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("cancellation must stop waiting without taking ownership: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt lock waiting")
	}
	if err := holder.Unlock(); err != nil {
		t.Fatal(err)
	}
	lockTestAcquire(t, name)
}

func TestLockConfigDirFileContextAlreadyCanceled(t *testing.T) {
	lockTestConfigDir(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	lock, err := LockConfigDirFileContext(ctx, "client-already-canceled.lock", time.Millisecond)
	if lock != nil || !errors.Is(err, context.Canceled) {
		if lock != nil {
			lock.Unlock()
		}
		t.Fatalf("already canceled context must not acquire even an available lock: lock=%v, err=%v", lock, err)
	}
	lockTestAcquire(t, "client-already-canceled.lock")
}

func TestLockConfigDirFileContextDeadline(t *testing.T) {
	lockTestConfigDir(t)
	const name = "client-deadline.lock"
	lockTestAcquire(t, name)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	lock, err := LockConfigDirFileContext(ctx, name, time.Millisecond)
	if lock != nil || !errors.Is(err, context.DeadlineExceeded) {
		if lock != nil {
			lock.Unlock()
		}
		t.Fatalf("deadline must remain distinguishable from a filesystem failure: lock=%v, err=%v", lock, err)
	}
}

func TestLockConfigDirFileContextFilesystemErrorReturnsWithoutWaiting(t *testing.T) {
	lockTestConfigDir(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan lockTestResult, 1)
	go func() {
		lock, err := LockConfigDirFileContext(ctx, "missing/parent/client.lock", time.Millisecond)
		result <- lockTestResult{lock, err}
	}()
	select {
	case got := <-result:
		if got.lock != nil || !errors.Is(got.err, os.ErrNotExist) || errors.Is(got.err, ErrLockBusy) || ctx.Err() != nil {
			if got.lock != nil {
				got.lock.Unlock()
			}
			t.Fatalf("real filesystem error must not become busy or timeout: lock=%v, err=%v, context=%v", got.lock, got.err, ctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("filesystem errors must return immediately rather than retry until the deadline")
	}
}
