package consumers

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"

	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/storage/shared"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

type topologyDatabase struct {
	storage.Database
	position types.StreamPosition
}

func (d topologyDatabase) NewDatabaseSnapshot(context.Context) (*shared.DatabaseTransaction, error) {
	return &shared.DatabaseTransaction{Database: &shared.Database{Topology: fixedTopology{position: d.position}}}, nil
}

type fixedTopology struct {
	tables.Topology
	position types.StreamPosition
}

func (f fixedTopology) SelectPositionInTopology(context.Context, *sql.Tx, string) (types.StreamPosition, types.StreamPosition, error) {
	return 1, f.position, nil
}

// A stored event is not visible to incremental sync until the notifier has
// reached its stream position.
func TestEventVisibilityWaitsForNotifierPosition(t *testing.T) {
	n := notifier.NewNotifier(nil)
	n.SetCurrentPosition(types.StreamingToken{PDUPosition: 5})
	for position, want := range map[types.StreamPosition]error{4: nil, 5: nil, 6: sql.ErrNoRows} {
		s := &OutputRoomEventConsumer{db: topologyDatabase{position: position}, notifier: n}
		assert.ErrorIs(t, s.eventPositionInTopology(t.Context(), "$event"), want, "position %d", position)
	}
}
