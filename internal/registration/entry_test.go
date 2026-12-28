package registration_test

import (
	"sync"
	"testing"

	"github.com/lyeith/eventbus/internal/registration"
)

func TestEntryOwnership(t *testing.T) {
	owner, other, state := new(int), new(int), new(int)
	entry := registration.New(owner, state)
	var zero registration.Entry[int, int]
	if zero.Lock(owner) != nil ||
		registration.New[int, int](nil, state).Lock(owner) != nil || registration.New[int, int](owner, nil).Lock(owner) != nil {
		t.Fatal("incomplete registration acquired")
	}
	if entry.Lock(nil) != nil || entry.Lock(other) != nil {
		t.Fatal("acquired without the original owner")
	}
	if entry.Lock(owner) != state {
		t.Fatal("owner could not acquire its own state after a refused acquisition")
	}
	entry.Unlock()
}

func TestEntryRetirement(t *testing.T) {
	owner, state := new(int), new(int)
	entry := registration.New(owner, state)
	alias := &entry
	copied := entry
	if entry.Lock(owner) != state {
		t.Fatal("initial acquisition failed")
	}
	next := make(chan *int)
	go func() { next <- alias.Lock(owner) }()
	var registry sync.Mutex
	removed := false
	entry.Retire(&registry, func() {
		if registry.TryLock() {
			registry.Unlock()
			t.Error("removal outside the registry lock")
		}
		removed = true
	})
	entry.Unlock()
	if <-next != nil || !removed || copied.Lock(owner) != nil || entry.Lock(nil) != nil {
		t.Fatal("retired registration remained accessible")
	}
}
