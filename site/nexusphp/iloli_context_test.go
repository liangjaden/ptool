package nexusphp

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
)

func TestIloliReadCancellationStopsRequestWithoutRetry(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	var requests atomic.Int32
	si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			close(started)
		}
		<-r.Context().Done()
		close(stopped)
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	si.SetContext(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := si.GetIloliRetentionSnapshot()
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("read did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !strings.Contains(IloliRetentionSafeError(err), "transport_canceled") || requests.Load() != 1 {
			t.Fatalf("canceled read retried or lost cancellation: requests=%d err=%v", requests.Load(), err)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not stop after command cancellation")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("server connection remained active after cancellation")
	}
}

func TestIloliCancellationInterruptsRetryBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waiting := make(chan struct{})
	done := make(chan error, 1)
	calls := 0
	go func() {
		_, err := fetchIloliRetentionWithRetry(ctx, func() (*azuretls.Response, error) {
			calls++
			return nil, &iloliRetentionEvidenceError{retryable: true}
		}, func(ctx context.Context, delay time.Duration) error {
			close(waiting)
			return waitIloliRetry(ctx, delay)
		})
		done <- err
	}()
	<-waiting
	cancel()
	select {
	case err := <-done:
		if calls != 1 || !strings.Contains(IloliRetentionSafeError(err), "transport_canceled") {
			t.Fatalf("backoff launched another request: calls=%d err=%v", calls, err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("retry backoff ignored cancellation")
	}
}
