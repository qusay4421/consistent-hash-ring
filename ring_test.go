package hashring

import (
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestEmptyRing(t *testing.T) {
	r := New(100, nil)
	if !r.IsEmpty() {
		t.Fatal("new ring should be empty")
	}
	if got := r.Get("anything"); got != "" {
		t.Fatalf("Get on empty ring = %q, want empty string", got)
	}
	if got := r.GetN("anything", 3); got != nil {
		t.Fatalf("GetN on empty ring = %v, want nil", got)
	}
}

func TestAddRemoveMembers(t *testing.T) {
	r := New(50, nil)
	r.Add("a", "b", "c")
	r.Add("a") // duplicate add is a no-op
	if got := r.Members(); len(got) != 3 {
		t.Fatalf("members = %v, want 3", got)
	}
	r.Remove("b")
	r.Remove("zzz") // removing absent node is a no-op
	want := []string{"a", "c"}
	got := r.Members()
	if len(got) != len(want) || got[0] != "a" || got[1] != "c" {
		t.Fatalf("members after remove = %v, want %v", got, want)
	}
	if r.IsEmpty() {
		t.Fatal("ring should not be empty")
	}
}

func TestDeterministic(t *testing.T) {
	r := New(100, nil)
	r.Add("node-1", "node-2", "node-3")
	// Same key must always resolve to the same node.
	first := r.Get("user:42")
	for i := 0; i < 1000; i++ {
		if got := r.Get("user:42"); got != first {
			t.Fatalf("Get not deterministic: got %q then %q", first, got)
		}
	}
}

// TestDistribution checks that virtual nodes spread load reasonably evenly.
// With enough replicas, no node should stray too far from its fair share.
func TestDistribution(t *testing.T) {
	const (
		nodes = 10
		keys  = 100_000
	)
	r := New(200, nil)
	for i := 0; i < nodes; i++ {
		r.Add(fmt.Sprintf("node-%02d", i))
	}

	counts := make(map[string]int)
	for i := 0; i < keys; i++ {
		counts[r.Get(fmt.Sprintf("key-%d", i))]++
	}

	ideal := float64(keys) / float64(nodes)
	maxDev := 0.0
	for _, c := range counts {
		dev := math.Abs(float64(c)-ideal) / ideal
		if dev > maxDev {
			maxDev = dev
		}
	}
	// 200 virtual nodes keeps the worst-case deviation comfortably under 15%.
	if maxDev > 0.15 {
		t.Fatalf("max load deviation %.1f%% exceeds 15%% budget", maxDev*100)
	}
	t.Logf("max load deviation across %d nodes: %.2f%%", nodes, maxDev*100)
}

// TestMinimalRemapping is the defining property of consistent hashing: adding
// a node should move only ~K/(N+1) keys, not a large fraction of them.
func TestMinimalRemapping(t *testing.T) {
	const (
		nodes = 10
		keys  = 100_000
	)
	r := New(200, nil)
	for i := 0; i < nodes; i++ {
		r.Add(fmt.Sprintf("node-%02d", i))
	}

	before := make([]string, keys)
	for i := 0; i < keys; i++ {
		before[i] = r.Get(fmt.Sprintf("key-%d", i))
	}

	r.Add("node-NEW")

	moved := 0
	for i := 0; i < keys; i++ {
		if r.Get(fmt.Sprintf("key-%d", i)) != before[i] {
			moved++
		}
	}

	movedFrac := float64(moved) / float64(keys)
	// Theory predicts ~1/(N+1) ≈ 9.1% remapped. Allow generous slack for the
	// randomness of virtual-node placement, but it must be far below a naive
	// modulo hash (which would remap ~90%).
	expected := 1.0 / float64(nodes+1)
	if movedFrac > expected*1.8 {
		t.Fatalf("remapped %.1f%% of keys on add, expected ~%.1f%%",
			movedFrac*100, expected*100)
	}
	t.Logf("remapped %.2f%% of keys when adding 1 node to %d (theory ~%.2f%%)",
		movedFrac*100, nodes, expected*100)
}

func TestGetNDistinct(t *testing.T) {
	r := New(100, nil)
	for i := 0; i < 5; i++ {
		r.Add(fmt.Sprintf("node-%d", i))
	}
	for i := 0; i < 1000; i++ {
		got := r.GetN(fmt.Sprintf("key-%d", i), 3)
		if len(got) != 3 {
			t.Fatalf("GetN returned %d nodes, want 3: %v", len(got), got)
		}
		seen := map[string]bool{}
		for _, n := range got {
			if seen[n] {
				t.Fatalf("GetN returned duplicate node: %v", got)
			}
			seen[n] = true
		}
		// The first element must match the single-node Get (the primary).
		if got[0] != r.Get(fmt.Sprintf("key-%d", i)) {
			t.Fatalf("GetN primary %q != Get", got[0])
		}
	}
}

func TestGetNClampsToMembers(t *testing.T) {
	r := New(50, nil)
	r.Add("a", "b")
	got := r.GetN("k", 10)
	if len(got) != 2 {
		t.Fatalf("GetN(k,10) with 2 members = %v, want 2 nodes", got)
	}
}

// TestConcurrent runs readers and writers together under the race detector to
// prove the locking is correct.
func TestConcurrent(t *testing.T) {
	r := New(100, nil)
	r.Add("seed-0", "seed-1", "seed-2")

	var wg sync.WaitGroup
	// Writers churn the membership set.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				node := fmt.Sprintf("w%d-n%d", w, i%5)
				r.Add(node)
				r.Remove(node)
			}
		}(w)
	}
	// Readers hammer the lookup path.
	for rd := 0; rd < 8; rd++ {
		wg.Add(1)
		go func(rd int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				r.Get(fmt.Sprintf("r%d-k%d", rd, i))
				r.GetN(fmt.Sprintf("r%d-k%d", rd, i), 2)
			}
		}(rd)
	}
	wg.Wait()

	// Seed nodes must survive the churn.
	if got := r.Members(); len(got) < 3 {
		t.Fatalf("expected at least the 3 seed nodes, got %v", got)
	}
}

func BenchmarkGet(b *testing.B) {
	r := New(200, nil)
	for i := 0; i < 50; i++ {
		r.Add(fmt.Sprintf("node-%02d", i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get(fmt.Sprintf("key-%d", i))
	}
}
