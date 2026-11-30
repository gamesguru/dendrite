package sync

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

type v4ConnectionGate struct {
	mu     sync.Mutex
	active *v4ConnectionRun
}

type v4ConnectionRun struct {
	cancel      context.CancelCauseFunc
	done        chan struct{}
	requestID   string
	requestHash string
	started     time.Time
}

type v4RequestIDContextKey struct{}

func v4RequestID(ctx context.Context) string {
	id, _ := ctx.Value(v4RequestIDContextKey{}).(string)
	return id
}

// acquireV4Connection cancels and waits for an older request using the same
// sliding-sync connection before allowing this request to mutate its position
// history. The wait is bounded by the new request's context.
func (rp *RequestPool) acquireV4Connection(
	ctx context.Context, key, requestID, requestHash string,
) (context.Context, func(), time.Duration, error) {
	started := time.Now()
	rp.v4GateInit.Do(func() {
		if rp.v4Connections == nil {
			rp.v4Connections = &sync.Map{}
		}
	})
	value, _ := rp.v4Connections.LoadOrStore(key, &v4ConnectionGate{})
	gate, ok := value.(*v4ConnectionGate)
	if !ok {
		return nil, nil, time.Since(started), fmt.Errorf("unexpected sliding-sync connection gate type %T", value)
	}
	for {
		gate.mu.Lock()
		// A request that is already canceled must neither take the gate nor
		// cancel the request which holds it.
		if err := ctx.Err(); err != nil {
			gate.mu.Unlock()
			return nil, nil, time.Since(started), err
		}
		if gate.active == nil {
			runCtx, cancel := context.WithCancelCause(ctx)
			run := &v4ConnectionRun{
				cancel:      cancel,
				done:        make(chan struct{}),
				requestID:   requestID,
				requestHash: requestHash,
				started:     time.Now(),
			}
			gate.active = run
			gate.mu.Unlock()
			release := func() {
				gate.mu.Lock()
				if gate.active == run {
					gate.active = nil
					close(run.done)
				}
				gate.mu.Unlock()
				cancel(nil)
			}
			return runCtx, release, time.Since(started), nil
		}
		previous := gate.active
		logrus.WithFields(logrus.Fields{
			"request_id":            requestID,
			"request_hash":          requestHash,
			"previous_request_id":   previous.requestID,
			"previous_request_hash": previous.requestHash,
			"same_request":          requestHash != "" && requestHash == previous.requestHash,
			"previous_running_ms":   time.Since(previous.started).Milliseconds(),
		}).Info("[V4_SYNC] Superseding active sync request for connection")
		previous.cancel(nil)
		gate.mu.Unlock()
		select {
		case <-previous.done:
			// Retry acquisition. Another waiter may have won the gate.
		case <-ctx.Done():
			return nil, nil, time.Since(started), ctx.Err()
		}
	}
}
