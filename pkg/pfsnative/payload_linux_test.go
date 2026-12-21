//go:build linux && amd64

package pfsnative

import "testing"

func TestCopyResponsePayload(t *testing.T) {
	response := make([]byte, responseSize)
	src := []byte("abSTALE")
	putInt32(response, 32, responseRead)
	for _, n := range []int64{0, -1, 2, 100} {
		dst := []byte("-------")
		putInt64(response, 168, n)
		got := copyResponsePayload(requestRead, response, dst, src)
		if n == 2 {
			if string(got) != "ab" || string(dst) != "ab-----" {
				t.Fatalf("short read: %q, %q", got, dst)
			}
		} else if len(got) != 0 || string(dst) != "-------" {
			t.Fatalf("read(%d) copied %q", n, dst)
		}
	}
	putInt32(response, 32, responseReadDir)
	putUint64(response, 184, 2)
	dst := []byte("-------")
	if got := copyResponsePayload(requestReadDir, response, dst, src); string(got) != "ab" || string(dst) != "ab-----" {
		t.Fatalf("readdir: %q, %q", got, dst)
	}
}
