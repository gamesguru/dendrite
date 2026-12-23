package sqlutil

import (
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
)

// ExclusiveWriter serializes database writes on the calling goroutines.
// This keeps writes inside their caller's application lifetime instead of
// leaving a permanently running queue goroutine behind after database closure.
type ExclusiveWriter struct {
	mu          sync.Mutex
	open        atomic.Pointer[sql.Tx] // the transaction Do started, while it runs
	initialized bool
}

func NewExclusiveWriter() Writer {
	return &ExclusiveWriter{initialized: true}
}

// Do runs one task at a time, optionally within the supplied or a new transaction.
// Callers must not recursively invoke Do on the same writer, except to pass back
// the transaction that the outer Do started.
func (w *ExclusiveWriter) Do(db *sql.DB, txn *sql.Tx, f func(txn *sql.Tx) error) error {
	if !w.initialized {
		return errors.New("not initialized")
	}
	if txn != nil && w.open.Load() == txn {
		return f(txn)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case db != nil && txn != nil:
		return f(txn)
	case db != nil && txn == nil:
		return WithTransaction(db, func(txn *sql.Tx) error {
			w.open.Store(txn)
			defer w.open.Store(nil)
			return f(txn)
		})
	default:
		return f(nil)
	}
}
