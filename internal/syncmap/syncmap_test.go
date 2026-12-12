package syncmap

import (
	"maps"
	"sync"
	"testing"
)

func TestMapLoadOrStore(t *testing.T) {
	var m Map[string, int]
	if v, ok := m.Load("a"); ok || v != 0 {
		t.Fatalf("Load on empty map = %d, %v; want 0, false", v, ok)
	}
	if v, loaded := m.LoadOrStore("a", 1); loaded || v != 1 {
		t.Fatalf("first LoadOrStore = %d, %v; want 1, false", v, loaded)
	}
	if v, loaded := m.LoadOrStore("a", 2); !loaded || v != 1 {
		t.Fatalf("second LoadOrStore = %d, %v; want 1, true", v, loaded)
	}
	if v, ok := m.Load("a"); !ok || v != 1 {
		t.Fatalf("Load = %d, %v; want 1, true", v, ok)
	}
}

func TestMapNilInterfaceValue(t *testing.T) {
	var m Map[int, error]
	m.LoadOrStore(1, nil)
	if v, ok := m.Load(1); !ok || v != nil {
		t.Fatalf("Load = %v, %v; want nil, true", v, ok)
	}
	m.Range(func(k int, v error) bool {
		if k != 1 || v != nil {
			t.Fatalf("Range gave %d, %v; want 1, nil", k, v)
		}
		return true
	})
}

func TestMapRange(t *testing.T) {
	var m Map[int, string]
	want := map[int]string{1: "one", 2: "two", 3: "three"}
	for k, v := range want {
		m.LoadOrStore(k, v)
	}
	got := map[int]string{}
	m.Range(func(k int, v string) bool {
		got[k] = v
		return true
	})
	if !maps.Equal(got, want) {
		t.Fatalf("Range gave %v; want %v", got, want)
	}

	n := 0
	m.Range(func(int, string) bool {
		n++
		return false
	})
	if n != 1 {
		t.Fatalf("Range kept going after false: %d calls", n)
	}
}

func TestMapConcurrentLoadOrStore(t *testing.T) {
	var m Map[int, *int]
	var wg sync.WaitGroup
	winners := make([]*int, 16)
	for i := range winners {
		wg.Go(func() {
			v, _ := m.LoadOrStore(0, new(int))
			winners[i] = v
		})
	}
	wg.Wait()
	for _, w := range winners {
		if w != winners[0] {
			t.Fatal("concurrent LoadOrStore returned different values for one key")
		}
	}
}
