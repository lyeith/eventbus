// Package registration controls access to a resource for one owner's lifetime.
package registration

import "sync"

// Entry is a handle to a single registration. Copies share the lock and the
// retirement decision. A zero Entry cannot be acquired.
type Entry[O, S any] struct {
	cell *cell[O, S]
}

type cell[O, S any] struct {
	mu    sync.Mutex
	owner *O
	state *S
}

// New transfers control of state to an entry. Owners must have distinct
// pointer identities. A missing owner or state yields a zero entry.
func New[O, S any](owner *O, state *S) Entry[O, S] {
	if owner == nil || state == nil {
		return Entry[O, S]{}
	}
	return Entry[O, S]{cell: &cell[O, S]{owner: owner, state: state}}
}

// Lock returns nil without holding the lock unless owner still owns the entry.
// On success, use the returned state only until the matching Unlock.
func (e Entry[O, S]) Lock(owner *O) *S {
	if e.cell == nil || owner == nil {
		return nil
	}
	c := e.cell
	c.mu.Lock()
	if c.owner != owner {
		c.mu.Unlock()
		return nil
	}
	return c.state
}

// Retire removes this entry from its indexes and ends its lifetime in one
// registry update. The caller holds the entry lock and still calls Unlock.
// Registry users must release the registry before waiting for an entry.
func (e Entry[O, S]) Retire(registry sync.Locker, remove func()) {
	registry.Lock()
	defer registry.Unlock()
	remove()
	e.cell.owner = nil
	e.cell.state = nil
}

// Unlock ends a successful acquisition.
func (e Entry[O, S]) Unlock() {
	e.cell.mu.Unlock()
}
