package registry

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRegistryAddAndGet(t *testing.T) {
	r := New()

	session := Session{
		ID:        "tunnel-1",
		Mode:      "protected",
		ExpiresAt: time.Now().Add(time.Hour),
	}

	if !r.Add(session) {
		t.Fatal("failed to add session")
	}

	result, exists := r.Get(session.ID)

	if !exists {
		t.Fatal("expected session to exist")
	}

	if result != session {
		t.Errorf("unexpected session: %+v", result)
	}
}

func TestRegistryDuplicate(t *testing.T) {
	r := New()

	session := Session{
		ID:        "tunnel-1",
		ExpiresAt: time.Now().Add(time.Hour),
	}

	if !r.Add(session) {
		t.Fatal("failed to add initial session")
	}

	if r.Add(session) {
		t.Fatal("duplicate session should be rejected")
	}
}

func TestRegistryRemove(t *testing.T) {
	r := New()

	session := Session{
		ID:        "tunnel-1",
		ExpiresAt: time.Now().Add(time.Hour),
	}

	r.Add(session)
	r.Remove(session.ID)

	if _, exists := r.Get(session.ID); exists {
		t.Fatal("session should have been removed")
	}
}

func TestRegistryExpiredSession(t *testing.T) {
	r := New()

	session := Session{
		ID:        "tunnel-1",
		ExpiresAt: time.Now().Add(-time.Hour),
	}

	r.Add(session)

	if _, exists := r.Get(session.ID); exists {
		t.Fatal("expired session should not be accessible")
	}
}

func TestRegistryConcurrentAccess(t *testing.T) {
	r := New()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			id := fmt.Sprintf("tunnel-%d", i)

			session := Session{
				ID:        id,
				Mode:      "protected",
				ExpiresAt: time.Now().Add(time.Hour),
			}

			if !r.Add(session) {
				t.Errorf("failed to add %s", id)
				return
			}

			if _, exists := r.Get(id); !exists {
				t.Errorf("failed to retrieve %s", id)
			}

			r.Remove(id)

			if _, exists := r.Get(id); exists {
				t.Errorf("failed to remove %s", id)
			}
		}(i)
	}

	wg.Wait()
}
