//go:build linux && amd64

package pfsnative

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestLegacyWriteTimeoutAfterPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// One available request slot, with no daemon to acknowledge it.
		mapping := make([]byte, channelHeaderOffset+channelBuffers+pageSize)
		putInt32(mapping, 12, int32(len(mapping)))
		putUint64(mapping, 16, pageSize)
		putInt32(mapping, 24, 1)
		ch := mapping[channelHeaderOffset:]
		putUint32(ch, 4, shmMagic)
		putUint64(ch, 16, pageSize)
		putInt32(ch, 24, 1)
		c := &Client{timeout: time.Millisecond, mappings: [][]byte{mapping}}
		f := &File{client: c, flags: syscall.O_WRONLY}
		_, err := f.WriteContext(t.Context(), []byte("x"))
		if !errors.Is(err, context.DeadlineExceeded) || !IsAmbiguous(err) {
			t.Fatalf("want ambiguous timeout after publication, got %v", err)
		}
	})
}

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
