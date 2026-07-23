package handler

import "sync"

// manager is an in-process rate-limit registry shared by the handler worker's
// activities. It is intentionally NOT durable and NOT shared across worker
// processes — see the README for this sample's known limitation.
type manager struct {
	mu      sync.Mutex
	limited map[string]bool     // key -> currently rate-limited
	waiters map[string][]string // key -> workflow IDs waiting to retry
}

func newManager() *manager {
	return &manager{
		limited: make(map[string]bool),
		waiters: make(map[string][]string),
	}
}

func (m *manager) isLimited(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.limited[key]
}

func (m *manager) mark(key, workflowID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limited[key] = true
	for _, w := range m.waiters[key] {
		if w == workflowID {
			return
		}
	}
	m.waiters[key] = append(m.waiters[key], workflowID)
}

func (m *manager) clear(key string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.limited, key)
	waiters := m.waiters[key]
	delete(m.waiters, key)
	return waiters
}
