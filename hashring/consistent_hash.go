package hashring

import (
	"hash/fnv"
	"sort"
	"strconv"
)

// Salt is used in hash calculation to add randomness
const Salt = "lg*@10ums"

// DefaultReplicas is the default number of virtual nodes per real node
const DefaultReplicas = 1000

// ConsistentHash implements consistent hashing with virtual nodes
type ConsistentHash struct {
	keys    []int
	ringMap map[int]any
}

// DefaultHashS computes a hash value for a string
func DefaultHashS(data string) int {
	f := fnv.New32()
	_, _ = f.Write([]byte(data))
	return int(f.Sum32())
}

// NewConsistentHash creates a new consistent hash ring
// dataMap: map from key to value (typically node identifier to node info)
// replica: number of virtual nodes per real node
func NewConsistentHash(dataMap map[string]any, replica int) *ConsistentHash {
	keys := make([]int, 0)
	ringMap := make(map[int]any)

	// Sort dataMap keys to ensure consistent ring construction across nodes
	sortedKeys := make([]string, 0, len(dataMap))
	for k := range dataMap {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	for _, k := range sortedKeys {
		v := dataMap[k]
		for i := range replica {
			hash := DefaultHashS(Salt + k + strconv.Itoa(i*replica))
			if _, ok := ringMap[hash]; !ok {
				keys = append(keys, hash)
				ringMap[hash] = v
			}
		}
	}
	sort.Ints(keys)

	return &ConsistentHash{
		keys:    keys,
		ringMap: ringMap,
	}
}

// PickByKey returns the value associated with the given key
func (ch *ConsistentHash) PickByKey(key string) any {
	if len(ch.keys) == 0 {
		return nil
	}

	hash := DefaultHashS(Salt + key + Salt)

	idx := sort.Search(len(ch.keys), func(i int) bool {
		return ch.keys[i] >= hash
	})

	if idx == len(ch.keys) {
		idx = 0
	}
	data := ch.ringMap[ch.keys[idx]]

	return data
}

// Len returns the number of virtual nodes in the ring
func (ch *ConsistentHash) Len() int {
	return len(ch.keys)
}
