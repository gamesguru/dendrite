package sync

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAcquireV4ConnectionCancelsAndWaitsForPreviousRequest(t *testing.T) {
	rp := &RequestPool{}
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
	rp := &RequestPool{}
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

func TestAcquireV4ConnectionOlderWaiterYieldsAndGateIsEvicted(t *testing.T) {
	const key = "user|device|conn"
	rp := &RequestPool{}
	_, releaseHolder, _, err := rp.acquireV4Connection(context.Background(), key, "req-1", "hash-1")
	if err != nil {
		t.Fatal(err)
	}
	gate := rp.v4Connections[key]

	type result struct {
		release func()
		err     error
	}
	// start queues a waiter and returns once it has taken its ticket.
	start := func(ticket uint64) <-chan result {
		done := make(chan result, 1)
		go func() {
			_, release, _, acquireErr := rp.acquireV4Connection(context.Background(), key, "req", "hash")
			done <- result{release, acquireErr}
		}()
		deadline := time.Now().Add(time.Second)
		for {
			gate.mu.Lock()
			latest := gate.latest
			gate.mu.Unlock()
			if latest == ticket {
				return done
			}
			if time.Now().After(deadline) {
				t.Fatalf("waiter %d did not arrive", ticket)
			}
			time.Sleep(time.Millisecond)
		}
	}
	older := start(2)
	newer := start(3)
	releaseHolder()

	if got := <-older; !errors.Is(got.err, errV4Superseded) {
		t.Fatalf("older waiter: got %v, want %v", got.err, errV4Superseded)
	}
	got := <-newer
	if got.err != nil {
		t.Fatal(got.err)
	}
	got.release()
	got.release() // releasing twice must not unbalance the reference count

	rp.v4ConnectionsMu.Lock()
	defer rp.v4ConnectionsMu.Unlock()
	if len(rp.v4Connections) != 0 {
		t.Fatalf("idle gates were not evicted: %d left", len(rp.v4Connections))
	}
}
