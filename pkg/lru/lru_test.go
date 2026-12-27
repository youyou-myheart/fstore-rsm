package lru

import (
	"fmt"
	"sync"
	"testing"
)

func TestLRUEvictionByCountAndBytes(t *testing.T) {
	c := New[string, int](3, 100)
	c.Put("a", 1, 30)
	c.Put("b", 2, 30)
	c.Put("c", 3, 30)
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("expected hit for a, got %v %v", v, ok)
	}
	// Inserting d (30 bytes) exceeds both count(3) and bytes(100); b is LRU.
	c.Put("d", 4, 30)
	if _, ok := c.Get("b"); ok {
		t.Fatalf("expected b to be evicted")
	}
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("expected a retained, got %v %v", v, ok)
	}
	c.Delete("c")
	st := c.Stats()
	if st.Items != 2 || st.Bytes != 60 || st.Evictions == 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestLRUConcurrentAccess(t *testing.T) {
	c := New[string, string](64, 4096)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("k-%d-%d", id, i%32)
				c.Put(k, k, 32)
				_, _ = c.Get(k)
			}
		}(g)
	}
	wg.Wait()
	if c.Stats().Items > 64 {
		t.Fatalf("exceeded max items: %d", c.Stats().Items)
	}
}
