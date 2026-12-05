package blob

import "sync"

// LeaseRegistry tracks active in-flight GET readers per blob ID.
// It complements the 15-minute GC grace window so long-running downloads of multi-segment
// objects never have unopened segments deleted out from under them.
type LeaseRegistry struct {
	mu     sync.RWMutex
	counts map[string]int
}

// NewLeaseRegistry initializes an empty active-reader lease registry.
func NewLeaseRegistry() *LeaseRegistry {
	return &LeaseRegistry{
		counts: make(map[string]int),
	}
}

// Acquire registers an active-reader lease for all given blobIDs and returns an idempotent release function.
func (r *LeaseRegistry) Acquire(blobIDs []string) func() {
	if len(blobIDs) == 0 {
		return func() {}
	}

	// Deduplicate within a single acquisition to keep refcount accounting exact.
	unique := make([]string, 0, len(blobIDs))
	seen := make(map[string]struct{}, len(blobIDs))
	for _, id := range blobIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return func() {}
	}

	r.mu.Lock()
	for _, id := range unique {
		r.counts[id]++
	}
	r.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			for _, id := range unique {
				if c := r.counts[id]; c <= 1 {
					delete(r.counts, id)
				} else {
					r.counts[id] = c - 1
				}
			}
			r.mu.Unlock()
		})
	}
}

// IsLeased returns true if at least one active reader currently holds a lease on blobID.
func (r *LeaseRegistry) IsLeased(blobID string) bool {
	r.mu.RLock()
	_, ok := r.counts[blobID]
	r.mu.RUnlock()
	return ok
}

// ActiveCount returns the number of distinct blob IDs currently leased.
func (r *LeaseRegistry) ActiveCount() int {
	r.mu.RLock()
	n := len(r.counts)
	r.mu.RUnlock()
	return n
}
