package blob

import (
	"sync"
	"testing"
)

func TestLeaseRegistry_AcquireReleaseIdempotent(t *testing.T) {
	reg := NewLeaseRegistry()

	release1 := reg.Acquire([]string{"blob-a", "blob-b", "blob-a"})
	if !reg.IsLeased("blob-a") || !reg.IsLeased("blob-b") {
		t.Fatal("expected blob-a and blob-b to be leased")
	}
	if reg.ActiveCount() != 2 {
		t.Fatalf("expected ActiveCount=2, got %d", reg.ActiveCount())
	}

	release2 := reg.Acquire([]string{"blob-a"})

	// Releasing first lease twice must be idempotent and keep blob-a leased for reader 2.
	release1()
	release1()

	if !reg.IsLeased("blob-a") {
		t.Fatal("expected blob-a to remain leased by second reader")
	}
	if reg.IsLeased("blob-b") {
		t.Fatal("expected blob-b to be released")
	}

	release2()
	if reg.IsLeased("blob-a") || reg.ActiveCount() != 0 {
		t.Fatalf("expected all leases cleared, ActiveCount=%d", reg.ActiveCount())
	}
}

func TestLeaseRegistry_Concurrent(t *testing.T) {
	reg := NewLeaseRegistry()
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				rel := reg.Acquire([]string{"b1", "b2", "b3"})
				if !reg.IsLeased("b1") {
					t.Errorf("expected b1 to be leased")
				}
				rel()
			}
		}()
	}
	wg.Wait()
	if reg.ActiveCount() != 0 {
		t.Fatalf("expected 0 active leases after all goroutines finished, got %d", reg.ActiveCount())
	}
}
