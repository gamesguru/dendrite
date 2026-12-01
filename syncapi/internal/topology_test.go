package internal

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestWaitForTopologyEvent(t *testing.T) {
	lookupSequence := func(errs ...error) func(context.Context, string) error {
		calls := 0
		return func(context.Context, string) error {
			err := errs[min(calls, len(errs)-1)]
			calls++
			return err
		}
	}
	transient := errors.New("transient")
	for name, tc := range map[string]struct {
		errs []error
		want bool
	}{
		"found":                         {errs: []error{nil}, want: true},
		"missing until the wait ends":   {errs: []error{sql.ErrNoRows}},
		"found after a transient error": {errs: []error{transient, sql.ErrNoRows, nil}, want: true},
		"failing until the wait ends":   {errs: []error{transient}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			assert.Equal(t, tc.want, WaitForTopologyEvent(ctx, "$event", lookupSequence(tc.errs...)))
		})
	}
}
