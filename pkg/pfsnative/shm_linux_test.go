//go:build linux && amd64

package pfsnative

import "testing"

func TestShmIOLimit(t *testing.T) {
	class := func(size int) []byte {
		mapping := make([]byte, channelHeaderOffset+channelBuffers+size)
		putUint64(mapping, 16, uint64(size))
		return mapping
	}
	classes := [][]byte{class(4096), class(1 << 20), class(64 << 10)}
	for _, want := range []int{1 << 20, MaxIOSize} {
		got, err := shmIOLimit(classes)
		if err != nil || got != want {
			t.Fatalf("limit: %d, %v; want %d", got, err, want)
		}
		if _, _, err := selectMapping(classes, got); err != nil {
			t.Fatal(err)
		}
		classes = append(classes, class(8<<20))
	}
	invalid := class(0)
	putUint64(invalid, 16, ^uint64(0))
	for _, bad := range [][][]byte{nil, {class(0)}, {invalid}, {{1}}} {
		if size, err := shmIOLimit(bad); err == nil {
			t.Fatalf("invalid mappings accepted with limit %d", size)
		}
	}
}
