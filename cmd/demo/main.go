// Command demo visualizes the headline property of consistent hashing:
// adding a node only remaps a small fraction of keys.
//
// Usage:
//
//	go run ./cmd/demo            # defaults: 8 nodes, 100k keys, 200 replicas
//	go run ./cmd/demo -nodes 16 -keys 500000 -replicas 100
package main

import (
	"flag"
	"fmt"
	"sort"

	hashring "github.com/qusay4421/consistent-hash-ring"
)

func main() {
	nodes := flag.Int("nodes", 8, "number of physical nodes")
	keys := flag.Int("keys", 100_000, "number of keys to route")
	replicas := flag.Int("replicas", 200, "virtual nodes per physical node")
	flag.Parse()

	r := hashring.New(*replicas, nil)
	for i := 0; i < *nodes; i++ {
		r.Add(fmt.Sprintf("node-%02d", i))
	}

	// Record where every key lands, and the per-node load.
	owner := make([]string, *keys)
	load := make(map[string]int)
	for i := 0; i < *keys; i++ {
		k := fmt.Sprintf("key-%d", i)
		owner[i] = r.Get(k)
		load[owner[i]]++
	}

	fmt.Printf("Routed %d keys across %d nodes (%d virtual nodes each)\n\n",
		*keys, *nodes, *replicas)
	printLoad(load, *keys)

	// Add a node and measure churn.
	r.Add("node-NEW")
	moved := 0
	for i := 0; i < *keys; i++ {
		if r.Get(fmt.Sprintf("key-%d", i)) != owner[i] {
			moved++
		}
	}
	fmt.Printf("\nAdded 1 node -> remapped %d/%d keys (%.2f%%)\n",
		moved, *keys, 100*float64(moved)/float64(*keys))
	fmt.Printf("Naive `hash %% N` would have remapped ~%.0f%%\n",
		100*float64(*nodes)/float64(*nodes+1))
}

func printLoad(load map[string]int, total int) {
	names := make([]string, 0, len(load))
	for n := range load {
		names = append(names, n)
	}
	sort.Strings(names)

	ideal := float64(total) / float64(len(load))
	fmt.Println("Per-node load (bar = relative share):")
	for _, n := range names {
		c := load[n]
		dev := 100 * (float64(c) - ideal) / ideal
		bar := int(40 * float64(c) / (ideal * 1.5))
		fmt.Printf("  %-9s %7d  %+6.1f%%  %s\n", n, c, dev, barString(bar))
	}
}

func barString(n int) string {
	if n < 0 {
		n = 0
	}
	b := make([]rune, n)
	for i := range b {
		b[i] = '█'
	}
	return string(b)
}
