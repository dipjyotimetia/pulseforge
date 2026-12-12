// Package syncmap holds typed wrappers over sync.Map, so callers keep the
// map's concurrency properties without asserting types on every load.
package syncmap

import "sync"

// Map is a sync.Map whose keys are K and values are V. The zero Map is
// empty and ready for use. A Map must not be copied after first use.
type Map[K comparable, V any] struct {
	m sync.Map
}

// Load returns the value stored for k, if any.
func (m *Map[K, V]) Load(k K) (V, bool) {
	v, ok := m.m.Load(k)
	if !ok {
		var zero V
		return zero, false
	}
	return as[V](v), true
}

// LoadOrStore returns the value stored for k if there is one. Otherwise it
// stores v and returns it. loaded reports whether the value was already there.
func (m *Map[K, V]) LoadOrStore(k K, v V) (actual V, loaded bool) {
	a, loaded := m.m.LoadOrStore(k, v)
	return as[V](a), loaded
}

// Range calls f for each key and value in the map, in no set order, until f
// returns false. It has sync.Map.Range's consistency guarantees.
func (m *Map[K, V]) Range(f func(k K, v V) bool) {
	m.m.Range(func(k, v any) bool { return f(k.(K), as[V](v)) })
}

// as converts a stored value back to V. A nil stored for an interface V
// comes back as V's zero value rather than panicking.
func as[V any](v any) V {
	t, _ := v.(V)
	return t
}
