package hash

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
)

const defaultVnodesPerNode = 150

type Ring struct {
	mu            sync.RWMutex
	vnodesPerNode int

	ring map[uint32]string

	sorted []uint32
}

func NewRing(nodes []string) *Ring {
	r := &Ring{
		vnodesPerNode: defaultVnodesPerNode,
		ring:          make(map[uint32]string),
	}
	for _, node := range nodes {
		r.addNode(node)
	}
	r.sortRing()
	return r
}

func (r *Ring) addNode(addr string) {
	for i := 0; i < r.vnodesPerNode; i++ {
		vnodeKey := fmt.Sprintf("%s#%d", addr, i)
		pos := hashKey(vnodeKey)
		r.ring[pos] = addr
	}
}

func (r *Ring) sortRing() {
	positions := make([]uint32, 0, len(r.ring))
	for pos := range r.ring {
		positions = append(positions, pos)
	}
	sort.Slice(positions, func(i, j int) bool { return positions[i] < positions[j] })
	r.sorted = positions
}

// Lookup returns the address of the node responsible for the given key.
// It finds the first vnode whose hash position is >= hash(key), wrapping
// around to the first node if key hashes past the last vnode.
func (r *Ring) Lookup(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.sorted) == 0 {
		return ""
	}

	keyHash := hashKey(key)

	idx := sort.Search(len(r.sorted), func(i int) bool {
		return r.sorted[i] >= keyHash
	})

	if idx == len(r.sorted) {
		idx = 0
	}

	return r.ring[r.sorted[idx]]
}

func hashKey(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32()
}
