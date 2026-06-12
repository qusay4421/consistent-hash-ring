Built a thread-safe consistent hash ring in Go — the data structure behind distributed caches and sharded stores that lets servers join and leave without reshuffling all your data.

The fun part was measuring, not assuming: my first version used CRC32 and the busiest node was still ~26% over its fair share even with 200 virtual nodes per server, because CRC32's weak avalanche on near-identical strings left the ring points clustered. Switching to FNV-1a cut that to ~9% at the same replica count. The demo makes the headline property tangible: adding one node to a 10-node cluster remaps ~11% of keys vs ~89% for a naive `hash % N`.

Tested with a distribution-balance check, the minimal-remapping property, and a concurrent reader/writer stress test under Go's race detector.

https://github.com/qusay4421/consistent-hash-ring
