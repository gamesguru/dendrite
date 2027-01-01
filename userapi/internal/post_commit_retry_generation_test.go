// Copyright 2027 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPostCommitRetryKeepsNewGenerationAtRetryLimit(t *testing.T) {
	var attempts atomic.Int32
	lastAttempt := make(chan struct{})
	release := make(chan struct{})
	succeeded := make(chan struct{})
	announce := func(context.Context) error {
		n := attempts.Add(1)
		if n == maxPostCommitRetriesNoProcess {
			close(lastAttempt)
			<-release
		}
		if n <= maxPostCommitRetriesNoProcess {
			return errors.New("temporary failure")
		}
		close(succeeded)
		return nil
	}
	a := &UserInternalAPI{}
	a.retryPostCommitAnnouncement(t.Context(), "@user:example.test", "test", announce)
	select {
	case <-lastAttempt:
	case <-time.After(5 * time.Second):
		t.Fatal("retry worker did not reach its limit")
	}
	a.retryPostCommitAnnouncement(t.Context(), "@user:example.test", "test", announce)
	close(release)
	select {
	case <-succeeded:
	case <-time.After(5 * time.Second):
		t.Fatal("the newer generation was dropped")
	}
	require.EqualValues(t, maxPostCommitRetriesNoProcess+1, attempts.Load())
}
