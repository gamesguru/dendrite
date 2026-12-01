// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Failures that are never looked up again must not accumulate for the process
// lifetime. Recording a new failure evicts the oldest entries once the cache is
// full.
func TestFailureCacheIsBounded(t *testing.T) {
	var inputer Inputer
	for i := 0; i < maxFailedLookupEntries+100; i++ {
		inputer.recordFailedEvent(fmt.Sprintf("$%d", i), "remote.test")
	}

	count := 0
	inputer.failedEventLookups.Range(func(_, _ any) bool {
		count++
		return true
	})
	require.LessOrEqual(t, count, maxFailedLookupEntries)
	require.False(t, inputer.recentlyFailedEvent("$0", "remote.test"), "the oldest entry was not evicted")
	require.True(t, inputer.recentlyFailedEvent(fmt.Sprintf("$%d", maxFailedLookupEntries+99), "remote.test"),
		"the newest entry was evicted")
}
