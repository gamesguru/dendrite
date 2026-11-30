package sync

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestAcquireV4ConnectionCancelsAndWaitsForPreviousRequest(t *testing.T) {
	rp := &RequestPool{v4Connections: &sync.Map{}}
	firstCtx, releaseFirst, _, err := rp.acquireV4Connection(context.Background(), "user|device|conn", "req-1", "hash-1")
	if err != nil {
		t.Fatal(err)
	}
	secondAcquired := make(chan struct{})
	var releaseSecond func()
	go func() {
		_, release, _, acquireErr := rp.acquireV4Connection(context.Background(), "user|device|conn", "req-1", "hash-1")
		if acquireErr == nil {
			releaseSecond = release
			close(secondAcquired)
		}
	}()
	select {
	case <-firstCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("new request did not cancel the older request")
	}
	select {
	case <-secondAcquired:
		t.Fatal("new request acquired the connection before the older request stopped")
	case <-time.After(20 * time.Millisecond):
	}
	releaseFirst()
	select {
	case <-secondAcquired:
	case <-time.After(time.Second):
		t.Fatal("new request did not acquire the connection after the older request stopped")
	}
	releaseSecond()
}

func TestAcquireV4ConnectionCanceledCallerLeavesHolderRunning(t *testing.T) {
	rp := &RequestPool{v4Connections: &sync.Map{}}
	holderCtx, release, _, err := rp.acquireV4Connection(context.Background(), "user|device|conn", "req-1", "hash-1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(nil)
	if _, _, _, err = rp.acquireV4Connection(ctx, "user|device|conn", "req-2", "hash-2"); err == nil {
		t.Fatal("expected canceled waiter to return")
	}
	if holderCtx.Err() != nil {
		t.Fatal("canceled request canceled the running request")
	}
	release()
}
