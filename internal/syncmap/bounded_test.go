package syncmap

import (
	"sync"
	"testing"
)

// size counts the entries the cache holds.
func size[K comparable, V any](c *BoundedCache[K, V]) int {
	n := 0
	c.m.Range(func(K, V) bool {
		n++
		return true
	})
	return n
}

func TestBoundedCacheAdmitsUntilFull(t *testing.T) {
	c := NewBoundedCache[int, string](2)
	c.Add(1, "one")
	c.Add(1, "uno") // already cached: kept as it was, no slot used
	c.Add(2, "two")
	c.Add(3, "three") // full: not admitted

	for k, want := range map[int]string{1: "one", 2: "two"} {
		if v, ok := c.Load(k); !ok || v != want {
			t.Errorf("Load(%d) = %q, %v; want %q, true", k, v, ok, want)
		}
	}
	if v, ok := c.Load(3); ok {
		t.Errorf("Load(3) = %q, true; a full cache admitted a new key", v)
	}
	if n := size(c); n != 2 {
		t.Errorf("cache holds %d entries; want 2", n)
	}
	if n := c.n.Load(); n != 2 {
		t.Errorf("count = %d; want 2", n)
	}
}

func TestBoundedCacheZeroSize(t *testing.T) {
	c := NewBoundedCache[string, int](0)
	c.Add("a", 1)
	if _, ok := c.Load("a"); ok {
		t.Fatal("a zero-size cache admitted a key")
	}
}

func TestBoundedCacheConcurrent(t *testing.T) {
	const limit, workers, keys = 64, 16, 500
	c := NewBoundedCache[int, int](limit)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range keys {
				k := (i*7 + w) % keys // overlapping keys across workers
				if v, ok := c.Load(k); ok && v != k*k {
					t.Errorf("Load(%d) = %d; want %d", k, v, k*k)
				}
				c.Add(k, k*k)
			}
		})
	}
	wg.Wait()
	if n := size(c); n > limit {
		t.Fatalf("cache holds %d entries after concurrent adds; limit is %d", n, limit)
	}
	// A reservation undone for a duplicate key can turn away a racing Add,
	// so top up sequentially before checking the cache filled exactly.
	for k := range keys {
		c.Add(k, k*k)
	}
	if n := size(c); n != limit {
		t.Fatalf("cache holds %d entries; want exactly %d", n, limit)
	}
	if n := c.n.Load(); n != limit {
		t.Fatalf("count = %d; want %d", n, limit)
	}
}
