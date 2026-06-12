// Package hashring implements a thread-safe consistent hash ring with
// virtual nodes (a.k.a. replicas).
//
// Consistent hashing maps both keys and nodes onto the same circular hash
// space [0, 2^32). A key is owned by the first node found when walking the
// ring clockwise from the key's hash. The headline property is that adding
// or removing a node only remaps the keys that fall in its arc of the ring
// (≈ K/N keys) instead of reshuffling everything — the difference between a
// rolling rebalance and a cache stampede in a real distributed system.
//
// Virtual nodes solve the uneven-distribution problem of naive consistent
// hashing: placing each physical node at `replicas` pseudo-random points on
// the ring smooths out the arc sizes so load is shared evenly.
package hashring

import (
	"hash/fnv"
	"sort"
	"strconv"
	"sync"
)

// defaultHash is FNV-1a (32-bit). It has noticeably better avalanche on the
// short, similar strings used for virtual nodes than CRC32, which keeps the
// load distribution tight without needing an excessive replica count.
func defaultHash(data []byte) uint32 {
	h := fnv.New32a()
	h.Write(data)
	return h.Sum32()
}

// HashFunc maps an arbitrary byte slice to a point on the ring.
type HashFunc func(data []byte) uint32

// Ring is a consistent hash ring. The zero value is not usable; construct
// one with New. A Ring is safe for concurrent use by multiple goroutines.
type Ring struct {
	mu       sync.RWMutex
	hash     HashFunc
	replicas int               // virtual nodes per physical node
	keys     []uint32          // sorted ring positions of all virtual nodes
	ring     map[uint32]string // ring position -> physical node id
	members  map[string]int    // physical node id -> live virtual-node count
}

// New creates a ring. replicas is the number of virtual nodes created per
// physical node; higher values give a smoother key distribution at the cost
// of memory and a larger sorted slice. A typical value is 100-200. If hash
// is nil, FNV-1a (32-bit) is used.
func New(replicas int, hash HashFunc) *Ring {
	if replicas <= 0 {
		replicas = 1
	}
	if hash == nil {
		hash = defaultHash
	}
	return &Ring{
		hash:     hash,
		replicas: replicas,
		ring:     make(map[uint32]string),
		members:  make(map[string]int),
	}
}

// virtualKey returns the ring-key string for the i-th replica of a node.
func virtualKey(node string, i int) string {
	// Prefix with the replica index so the virtual points scatter across the
	// ring rather than clustering near the node id's own hash.
	return strconv.Itoa(i) + "#" + node
}

// Add inserts one or more physical nodes into the ring. Adding a node that is
// already present is a no-op for that node.
func (r *Ring) Add(nodes ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, node := range nodes {
		if _, ok := r.members[node]; ok {
			continue
		}
		count := 0
		for i := 0; i < r.replicas; i++ {
			h := r.hash([]byte(virtualKey(node, i)))
			// Skip a collision rather than silently stealing another node's
			// point; the lost virtual node is a negligible distribution cost.
			if _, taken := r.ring[h]; taken {
				continue
			}
			r.ring[h] = node
			r.keys = append(r.keys, h)
			count++
		}
		r.members[node] = count
	}
	sort.Slice(r.keys, func(i, j int) bool { return r.keys[i] < r.keys[j] })
}

// Remove deletes a physical node and all of its virtual nodes from the ring.
// Removing a node that is not present is a no-op.
func (r *Ring) Remove(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.members[node]; !ok {
		return
	}
	delete(r.members, node)
	// Rebuild keys without this node's points. Rebuilding keeps the slice
	// compact and sorted; deletion-in-place would leave it unsorted.
	kept := r.keys[:0]
	for _, h := range r.keys {
		if r.ring[h] == node {
			delete(r.ring, h)
			continue
		}
		kept = append(kept, h)
	}
	r.keys = kept
}

// Get returns the physical node that owns key, or "" if the ring is empty.
func (r *Ring) Get(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.keys) == 0 {
		return ""
	}
	h := r.hash([]byte(key))
	idx := r.search(h)
	return r.ring[r.keys[idx]]
}

// GetN returns up to n distinct physical nodes that own key, walking the ring
// clockwise from the key's position. This is the primitive used to pick a set
// of replicas for a key. If n exceeds the number of physical nodes, all nodes
// are returned. The order is stable: the primary owner is first.
func (r *Ring) GetN(key string, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.keys) == 0 || n <= 0 {
		return nil
	}
	if n > len(r.members) {
		n = len(r.members)
	}
	h := r.hash([]byte(key))
	start := r.search(h)

	out := make([]string, 0, n)
	seen := make(map[string]struct{}, n)
	for i := 0; i < len(r.keys) && len(out) < n; i++ {
		node := r.ring[r.keys[(start+i)%len(r.keys)]]
		if _, dup := seen[node]; dup {
			continue
		}
		seen[node] = struct{}{}
		out = append(out, node)
	}
	return out
}

// search returns the index into r.keys of the first ring position >= h,
// wrapping to 0 when h is past the last point (the ring is circular).
// Caller must hold at least the read lock.
func (r *Ring) search(h uint32) int {
	idx := sort.Search(len(r.keys), func(i int) bool { return r.keys[i] >= h })
	if idx == len(r.keys) {
		idx = 0
	}
	return idx
}

// Members returns the physical node ids currently in the ring, in sorted
// order. The returned slice is a copy.
func (r *Ring) Members() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.members))
	for node := range r.members {
		out = append(out, node)
	}
	sort.Strings(out)
	return out
}

// IsEmpty reports whether the ring has no physical nodes.
func (r *Ring) IsEmpty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.members) == 0
}
