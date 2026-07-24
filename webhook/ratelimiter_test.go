package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLimiterTTLAndWaiters(t *testing.T) {
	l := newLimiter(time.Minute)
	base := time.Unix(1000, 0)

	require.False(t, l.limited("k", base)) // nothing cached yet

	// mark starts a TTL window and registers a waiter.
	l.mark("k", base, "A")
	require.True(t, l.limited("k", base.Add(30*time.Second))) // within the TTL

	// wait registers another waiter without extending the window.
	l.wait("k", "B")
	l.wait("k", "A")                                        // duplicate ignored
	require.False(t, l.limited("k", base.Add(time.Minute))) // at expiry -> expired + evicted

	// Waiters persist across expiry until a success clears them; clear returns them.
	require.Equal(t, []string{"A", "B"}, l.clear("k"))
	require.Empty(t, l.clear("k")) // clearing again yields no waiters

	// Re-marking after a clear starts fresh.
	l.mark("k", base.Add(2*time.Minute), "C")
	require.True(t, l.limited("k", base.Add(2*time.Minute+time.Second)))
	require.Equal(t, []string{"C"}, l.clear("k"))
}
