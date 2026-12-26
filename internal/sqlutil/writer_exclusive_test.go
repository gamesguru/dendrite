package sqlutil

import (
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestExclusiveWriterSerializesCallers(t *testing.T) {
	writer := NewExclusiveWriter()
	var workers sync.WaitGroup
	count := 0
	for range 100 {
		workers.Go(func() {
			if err := writer.Do(nil, nil, func(*sql.Tx) error { count++; return nil }); err != nil {
				t.Error(err)
			}
		})
	}
	workers.Wait()
	if count != 100 {
		t.Fatalf("lost writes: %d", count)
	}
	failure := errors.New("write failed")
	if err := writer.Do(nil, nil, func(*sql.Tx) error { return failure }); !errors.Is(err, failure) {
		t.Fatalf("lost error: %v", err)
	}
}

func TestExclusiveWriterReusesOpenTransaction(t *testing.T) {
	writer := NewExclusiveWriter()
	db, err := sql.Open(SQLITE_DRIVER_NAME, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)

	failure := errors.New("nested failure")
	result := make(chan error, 1)
	go func() {
		result <- writer.Do(db, nil, func(txn *sql.Tx) error {
			if _, err := txn.Exec("CREATE TABLE nested_test (value TEXT)"); err != nil {
				return err
			}
			return writer.Do(db, txn, func(nested *sql.Tx) error {
				if nested != txn {
					return errors.New("nested call did not reuse the transaction")
				}
				if _, err := nested.Exec("INSERT INTO nested_test VALUES ('written')"); err != nil {
					return err
				}
				return failure
			})
		})
	}()

	select {
	case err := <-result:
		if !errors.Is(err, failure) {
			t.Fatalf("expected nested failure, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nested writer call deadlocked")
	}

	// The failed transaction was rolled back, so the table must not exist.
	if _, err := db.Exec("SELECT * FROM nested_test"); err == nil {
		t.Fatal("nested write was committed despite the error")
	}
}
