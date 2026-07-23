package handler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestManagerLifecycle(t *testing.T) {
	m := newManager()
	require.False(t, m.isLimited("k"))

	m.mark("k", "wf-1")
	m.mark("k", "wf-2")
	m.mark("k", "wf-1") // duplicate waiter ignored
	require.True(t, m.isLimited("k"))

	waiters := m.clear("k")
	require.Equal(t, []string{"wf-1", "wf-2"}, waiters)
	require.False(t, m.isLimited("k"))
	require.Empty(t, m.clear("k")) // clearing again yields no waiters
}
