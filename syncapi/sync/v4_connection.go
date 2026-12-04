package sync

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

type v4ConnectionGate struct {
	// refs counts the requests holding or waiting for the gate. It is guarded
	// by RequestPool.v4ConnectionsMu, and the gate is evicted when it drops to
	// zero.
	refs int

	mu     sync.Mutex
	active *v4ConnectionRun
	// latest is the ticket of the newest request to arrive at the gate.
	latest uint64
}

// errV4Superseded reports that a newer request arrived on the same connection
// while this one was waiting for it.
var errV4Superseded = errors.New("sliding sync request superseded by a newer one")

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

// refV4Gate returns the gate for key, creating it if needed, and keeps it from
// being evicted until the matching unrefV4Gate.
func (rp *RequestPool) refV4Gate(key string) *v4ConnectionGate {
	rp.v4ConnectionsMu.Lock()
	defer rp.v4ConnectionsMu.Unlock()
	gate := rp.v4Connections[key]
	if gate == nil {
		if rp.v4Connections == nil {
			rp.v4Connections = make(map[string]*v4ConnectionGate)
		}
		gate = &v4ConnectionGate{}
		rp.v4Connections[key] = gate
	}
	gate.refs++
	return gate
}

// unrefV4Gate evicts the gate once no request holds or waits for it, as clients
// choose their connection IDs and could otherwise grow the map without limit.
func (rp *RequestPool) unrefV4Gate(key string, gate *v4ConnectionGate) {
	rp.v4ConnectionsMu.Lock()
	defer rp.v4ConnectionsMu.Unlock()
	gate.refs--
	if gate.refs == 0 {
		delete(rp.v4Connections, key)
	}
}

// acquireV4Connection cancels and waits for an older request using the same
// sliding-sync connection before allowing this request to mutate its position
// history. The wait is bounded by the new request's context.
func (rp *RequestPool) acquireV4Connection(
	ctx context.Context, key, requestID, requestHash string,
) (context.Context, func(), time.Duration, error) {
	started := time.Now()
	gate := rp.refV4Gate(key)
	unref := func() { rp.unrefV4Gate(key, gate) }
	var ticket uint64
	for {
		gate.mu.Lock()
		// A request that is already canceled must neither take the gate nor
		// cancel the request which holds it.
		if err := ctx.Err(); err != nil {
			gate.mu.Unlock()
			unref()
			return nil, nil, time.Since(started), err
		}
		if ticket == 0 {
			gate.latest++
			ticket = gate.latest
		}
		// An older request must neither cancel a newer one nor run after it.
		if ticket != gate.latest {
			gate.mu.Unlock()
			unref()
			return nil, nil, time.Since(started), errV4Superseded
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
			var once sync.Once
			release := func() {
				gate.mu.Lock()
				if gate.active == run {
					gate.active = nil
					close(run.done)
				}
				gate.mu.Unlock()
				cancel(nil)
				once.Do(unref)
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
			// Retry acquisition, unless a newer waiter has arrived.
		case <-ctx.Done():
			unref()
			return nil, nil, time.Since(started), ctx.Err()
		}
	}
}
