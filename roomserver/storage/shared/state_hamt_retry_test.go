// Copyright 2027 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared_test

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
)

type busyStateWriter struct{ calls int }

func (w *busyStateWriter) Do(_ *sql.DB, _ *sql.Tx, _ func(*sql.Tx) error) error {
	w.calls++
	if w.calls == 1 {
		return errors.New("database is locked")
	}
	return errStateWriteStopped
}

var errStateWriteStopped = errors.New("test stopped state write")

func TestAddStateRetriesStandaloneSQLiteLock(t *testing.T) {
	for name, write := range map[string]func(db *shared.Database) error{
		"full": func(db *shared.Database) error {
			_, err := db.AddState(t.Context(), 1, nil)
			return err
		},
		"delta": func(db *shared.Database) error {
			_, err := db.AddStateDelta(t.Context(), 1, 1, nil)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			writer := &busyStateWriter{}
			require.ErrorIs(t, write(&shared.Database{Writer: writer}), errStateWriteStopped)
			require.Equal(t, 2, writer.calls)
		})
	}
}
