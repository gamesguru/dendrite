package sync

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

type dummyPublisher struct {
	lock      sync.Mutex
	count     int
	published []types.Presence
}

func (d *dummyPublisher) SendPresence(userID string, presence types.Presence, statusMsg *string) error {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.count++
	d.published = append(d.published, presence)
	return nil
}

type dummyDB struct{}

func (d dummyDB) UpdatePresence(ctx context.Context, userID string, presence types.Presence, statusMsg *string, lastActiveTS spec.Timestamp, fromSync bool) (types.StreamPosition, error) {
	return 0, nil
}

func (d dummyDB) GetPresences(ctx context.Context, userID []string) ([]*types.PresenceInternal, error) {
	return []*types.PresenceInternal{}, nil
}

func (d dummyDB) PresenceAfter(ctx context.Context, after types.StreamPosition, filter synctypes.EventFilter) (map[string]*types.PresenceInternal, error) {
	return map[string]*types.PresenceInternal{}, nil
}

func (d dummyDB) MaxStreamPositionForPresence(ctx context.Context) (types.StreamPosition, error) {
	return 0, nil
}

type dummyConsumer struct{}

func (d dummyConsumer) EmitPresence(ctx context.Context, userID string, presence types.Presence, statusMsg *string, ts spec.Timestamp, fromSync bool) {
}

func TestRequestPool_updatePresence(t *testing.T) {
	type args struct {
		presence string
		userID   string
		sleep    time.Duration
	}
	publisher := &dummyPublisher{}
	consumer := &dummyConsumer{}
	syncMap := sync.Map{}

	tests := []struct {
		name         string
		args         args
		wantIncrease bool
	}{
		{
			name:         "new presence is published",
			wantIncrease: true,
			args: args{
				userID: "dummy",
			},
		},
		{
			name: "presence not published, no change",
			args: args{
				userID: "dummy",
			},
		},
		{
			name:         "new presence is published dummy2",
			wantIncrease: true,
			args: args{
				userID:   "dummy2",
				presence: "online",
			},
		},
		/*
			TODO: Fixme
					{
						name:         "different presence is published dummy2",
						wantIncrease: true,
						args: args{
							userID:   "dummy2",
							presence: "unavailable",
						},
					},
					{
						name: "same presence is not published dummy2",
						args: args{
							userID:   "dummy2",
							presence: "unavailable",
							sleep:    time.Millisecond * 150,
						},
					},
				{
					name:         "same presence is published after being deleted",
					wantIncrease: true,
					args: args{
						userID:   "dummy2",
						presence: "unavailable",
					},
				},
		*/
	}
	rp := &RequestPool{
		ctx:      t.Context(),
		presence: &syncMap,
		producer: publisher,
		consumer: consumer,
		cfg: &config.SyncAPI{
			Matrix: &config.Global{
				JetStream: config.JetStream{
					TopicPrefix: "Zendrite",
				},
				Presence: config.PresenceOptions{
					EnableInbound:  true,
					EnableOutbound: true,
				},
			},
		},
	}
	db := dummyDB{}
	go rp.cleanPresence(db, time.Millisecond*50)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			publisher.lock.Lock()
			beforeCount := publisher.count
			publisher.lock.Unlock()
			rp.updatePresence(db, tt.args.presence, tt.args.userID)
			publisher.lock.Lock()
			if tt.wantIncrease && publisher.count <= beforeCount {
				t.Fatalf("expected count to increase: %d <= %d", publisher.count, beforeCount)
			}
			publisher.lock.Unlock()
			time.Sleep(tt.args.sleep)
		})
	}
}

// blockingPublisher holds its first publish until released and records the
// order in which publishes complete.
type blockingPublisher struct {
	entered, release chan struct{}
	calls            atomic.Int32
	mu               sync.Mutex
	published        []types.Presence
}

func (p *blockingPublisher) SendPresence(_ string, presence types.Presence, _ *string) error {
	// Only the first call blocks, so the publisher itself does not queue others.
	if p.calls.Add(1) == 1 {
		close(p.entered)
		<-p.release
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.published = append(p.published, presence)
	return nil
}

func TestRequestPool_updatePresenceSlowOlderUpdateDoesNotOverwriteNewer(t *testing.T) {
	publisher := &blockingPublisher{entered: make(chan struct{}), release: make(chan struct{})}
	rp := &RequestPool{
		ctx:      t.Context(),
		presence: &sync.Map{},
		producer: publisher,
		consumer: &dummyConsumer{},
		cfg:      &config.SyncAPI{Matrix: &config.Global{Presence: config.PresenceOptions{EnableOutbound: true}}},
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		rp.updatePresenceExplicit(dummyDB{}, "online", "@ordering:test")
	}()
	<-publisher.entered
	go func() {
		defer wg.Done()
		rp.updatePresenceExplicit(dummyDB{}, "unavailable", "@ordering:test")
	}()
	// Give the newer update the chance to overtake the blocked one.
	time.Sleep(50 * time.Millisecond)
	close(publisher.release)
	wg.Wait()

	require.Equal(t, []types.Presence{types.PresenceOnline, types.PresenceUnavailable}, publisher.published)
}

func TestRequestPool_cleanPresenceUsesEffectivePresence(t *testing.T) {
	publisher := &dummyPublisher{}
	ctx, cancel := context.WithCancelCause(t.Context())
	rp := &RequestPool{
		ctx:      ctx,
		presence: &sync.Map{},
		producer: publisher,
		consumer: &dummyConsumer{},
		cfg: &config.SyncAPI{Matrix: &config.Global{
			Presence: config.PresenceOptions{EnableOutbound: true},
		}},
	}
	// The client asked for unavailable, but another device kept the user online.
	const userID = "@cleanup-effective:test"
	rp.presence.Store(userID, types.PresenceInternal{
		UserID:       userID,
		Presence:     types.PresenceUnavailable,
		ClientFields: types.PresenceClientResponse{Presence: types.PresenceOnline.String()},
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		rp.cleanPresence(dummyDB{}, time.Hour)
	}()
	defer func() {
		cancel(nil)
		<-done
	}()
	require.Eventually(t, func() bool {
		publisher.lock.Lock()
		defer publisher.lock.Unlock()
		return publisher.count == 1
	}, time.Second, time.Millisecond*10)
	publisher.lock.Lock()
	defer publisher.lock.Unlock()
	require.Equal(t, []types.Presence{types.PresenceUnavailable}, publisher.published)
}
