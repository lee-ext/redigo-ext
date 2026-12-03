//go:build ignore

package redisc

// Legacy: original redisc source, retained after migration to redigox.
//
// package redisc
//
// import (
// 	"slices"
// 	"strings"
// )
//
// // Slot returns the hash slot for the key.
// func Slot(key string) int {
// 	if _, rest, ok := strings.Cut(key, "{"); ok {
// 		if tag, _, ok := strings.Cut(rest, "}"); ok && tag != "" {
// 			key = tag
// 		}
// 	}
// 	return int(crc16(key) % HashSlots)
// }
//
// // SplitBySlot takes a list of keys and returns a list of list of keys,
// // grouped by identical cluster slot. For example:
// //
// //	bySlot := SplitBySlot("k1", "k2", "k3")
// //	for _, keys := range bySlot {
// //	  // keys is a list of keys that belong to the same slot
// //	}
// func SplitBySlot(keys ...string) [][]string {
// 	var slots []int
// 	m := make(map[int][]string)
// 	for _, k := range keys {
// 		slot := Slot(k)
// 		_, ok := m[slot]
// 		m[slot] = append(m[slot], k)
//
// 		if !ok {
// 			slots = append(slots, slot)
// 		}
// 	}
//
// 	slices.Sort(slots)
// 	bySlot := make([][]string, 0, len(m))
// 	for _, slot := range slots {
// 		bySlot = append(bySlot, m[slot])
// 	}
// 	return bySlot
// }
