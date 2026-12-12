package syncmap

import "sync/atomic"

// BoundedCache is a concurrent memo that keeps at most a fixed number of
// entries. It admits new keys until it is full and then stops admitting
// them; it never evicts, so a full cache still serves every key it holds.
// That suits caches whose working set is usually small (a plan's fixed
// expressions or patterns) but whose callers could feed it an unbounded
// stream of keys. A BoundedCache must not be copied after first use.
type BoundedCache[K comparable, V any] struct {
	m   Map[K, V]
	n   atomic.Int64
	max int64
}

// NewBoundedCache returns an empty cache that holds at most max entries.
func NewBoundedCache[K comparable, V any](max int) *BoundedCache[K, V] {
	return &BoundedCache[K, V]{max: int64(max)}
}

// Load returns the value cached for k, if any.
func (c *BoundedCache[K, V]) Load(k K) (V, bool) {
	return c.m.Load(k)
}

// Add caches v for k if k is not cached yet and the cache has room. A full
// cache, or one that already holds k, is left as it is.
func (c *BoundedCache[K, V]) Add(k K, v V) {
	if c.n.Load() >= c.max {
		return
	}
	// Reserve a slot first so concurrent Adds cannot overfill the cache.
	if c.n.Add(1) > c.max {
		c.n.Add(-1)
		return
	}
	if _, loaded := c.m.LoadOrStore(k, v); loaded {
		c.n.Add(-1)
	}
}
