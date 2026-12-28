package messaging

import "time"

// expiryMap is owned by the surrounding queue, topic or registry lock.
// Inserting an entry also updates the earliest possible deadline. Replacing
// one can leave an early bound, which costs a sweep but never delays expiry.
type expiryMap[T any] struct {
	entries  map[string]expiring[T]
	earliest time.Time
}

type expiring[T any] struct {
	value   T
	expires time.Time
}

func (m *expiryMap[T]) put(key string, value T, expires time.Time) {
	if m.entries == nil {
		m.entries = make(map[string]expiring[T])
	}
	m.entries[key] = expiring[T]{value, expires}
	m.note(expires)
}

func (m *expiryMap[T]) note(expires time.Time) {
	if m.earliest.IsZero() || expires.Before(m.earliest) {
		m.earliest = expires
	}
}

// A lookup never prunes or extends a lifetime, including pure receipt inspection.
func (m *expiryMap[T]) get(key string, now time.Time) (T, bool) {
	entry, ok := m.entries[key]
	if !ok || !now.Before(entry.expires) {
		var zero T
		return zero, false
	}
	return entry.value, true
}

func (m *expiryMap[T]) update(key string, change func(*T)) {
	if entry, ok := m.entries[key]; ok {
		change(&entry.value)
		m.entries[key] = entry
	}
}

func (m *expiryMap[T]) prune(now time.Time) {
	if !m.earliest.IsZero() && now.Before(m.earliest) {
		return
	}
	m.earliest = time.Time{}
	for key, entry := range m.entries {
		if !now.Before(entry.expires) {
			delete(m.entries, key)
		} else {
			m.note(entry.expires)
		}
	}
	if len(m.entries) == 0 {
		m.entries = nil
	}
}
