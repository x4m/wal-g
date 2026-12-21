//go:build linux && amd64

package pfsnative

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"
)

func TestSocketMountUsesConfiguredTimeout(t *testing.T) {
	addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "silent.socket"), Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	finished := make(chan struct{})
	defer close(finished)
	go func() {
		conn, err := listener.AcceptUnix()
		if err != nil {
			return
		}
		defer conn.Close()
		<-finished // Connected daemon never sends the handshake.
	}()
	_, err = Mount(context.Background(), Config{ServerDir: addr.Name, PBD: "disk", Flags: ReadOnly, Timeout: 20 * time.Millisecond})
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("want timeout, got %v", err)
	}
}

func TestMissingExplicitSocketDoesNotUsePidfile(t *testing.T) {
	_, err := Mount(context.Background(), Config{ServerDir: filepath.Join(t.TempDir(), "absent.socket"), PBD: "disk", Flags: ReadOnly})
	if err == nil || !strings.Contains(err.Error(), "connect to PFSD socket") {
		t.Fatalf("want socket connection error, got %v", err)
	}
}

func TestSocketQueueCancellationDoesNotReserveSlot(t *testing.T) {
	q := make([]byte, pageSize)
	putUint64(q, queueCapacityOffset, 1)
	putUint64(q, queueSlotsOffset+queueSlotTurnOffset, 1) // full
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := enqueue(ctx, q, make([]byte, 32)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("enqueue: %v", err)
	}
	if got := uint64At(q, queueHeadOffset); got != 0 {
		t.Fatalf("cancelled enqueue reserved head %d", got)
	}
	putUint64(q, queueSlotsOffset+queueSlotTurnOffset, 0)
	if err := enqueue(context.Background(), q, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
}

func TestSocketTimeoutNeverReusesInflightBuffers(t *testing.T) {
	q := make([]byte, pageSize)
	putUint64(q, queueCapacityOffset, 1)
	transport := &socketTransport{queues: [][]byte{q}, request: make([]byte, pageSize), io: make([]byte, pageSize)}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, _, err := transport.execute(ctx, requestWrite, []byte("first"), 5, nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) || !IsAmbiguous(err) {
		t.Fatalf("want ambiguous deadline error, got %v", err)
	}
	requestBefore := append([]byte(nil), transport.request...)
	ioBefore := append([]byte(nil), transport.io...)
	_, _, err = transport.execute(context.Background(), requestWrite, []byte("second"), 6, nil, nil)
	if !errors.Is(err, os.ErrClosed) {
		t.Fatalf("want unusable connection, got %v", err)
	}
	if !bytes.Equal(requestBefore, transport.request) || !bytes.Equal(ioBefore, transport.io) {
		t.Fatal("in-flight buffers were reused")
	}
	// Even a late daemon response must not make this session usable again.
	putUint32(transport.request, socketSemOffset, 1)
	_, _, err = transport.execute(context.Background(), requestStat, nil, 0, nil, nil)
	if !errors.Is(err, os.ErrClosed) {
		t.Fatalf("late response revived session: %v", err)
	}
}

func TestSocketCancelledContextDoesNotPublish(t *testing.T) {
	q := make([]byte, pageSize)
	putUint64(q, queueCapacityOffset, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := enqueue(ctx, q, make([]byte, 32)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if uint64At(q, queueHeadOffset) != 0 {
		t.Fatal("published cancelled request")
	}
}

func TestPoolHostIDs(t *testing.T) {
	for _, tc := range []struct {
		mode, host, floor, n int
		want                 []int
	}{
		{ReadOnly, 3, 1, 4, []int{3, 3, 3, 3}},
		{ReadWrite, 29, 0, 4, []int{29}},
		{ReadWrite, 29, 1, 4, []int{29, 28, 27, 26}},
		{ReadWrite, 29, 26, 8, []int{29, 28, 27, 26}},
		{ReadWrite, 29, 29, 8, []int{29}},
		{ReadWrite, 3, -7, 4, []int{3}},
		{ReadWrite, 1, 0, 2, []int{1}},
		{ReadWrite, 0, 0, 2, []int{0}},
		{ReadWrite, 1, 0, 0, []int{1}},
	} {
		cfg := Config{Flags: tc.mode, HostID: tc.host, HostIDMin: tc.floor, Connections: tc.n}
		if got := poolHostIDs(cfg); !slices.Equal(got, tc.want) {
			t.Errorf("%+v: got %v, want %v", cfg, got, tc.want)
		}
	}
}

// TestMountRejectsHostIDAboveCeiling checks that host IDs the daemon
// would reject (above its DEFAULT_MAX_HOSTS) fail validation before any
// socket or pidfile interaction.
func TestMountRejectsHostIDAboveCeiling(t *testing.T) {
	_, err := Mount(context.Background(), Config{
		ServerDir: filepath.Join(t.TempDir(), "absent.socket"),
		PBD:       "disk",
		Flags:     ReadOnly,
		HostID:    MaxHostID + 1,
	})
	if err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("got %v, want host ID range error", err)
	}
}

func TestPoolWaitIsNotAnRPCTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Three independent files share one socket. Each response fits the
		// 10 ms budget; the time to serve all three does not.
		q := make([]byte, pageSize)
		putUint64(q, queueCapacityOffset, 3)
		s := &socketTransport{queues: [][]byte{q}, request: make([]byte, pageSize), io: make([]byte, pageSize)}
		c := &Client{timeout: 10 * time.Millisecond, sockets: []*socketTransport{s}}
		c.initPool()
		done := make(chan error, 3)
		for i := range 3 {
			go func() {
				f := &File{client: c, flags: syscall.O_WRONLY, inode: int64(i + 1)}
				_, err := f.WriteContext(t.Context(), []byte("x"))
				done <- err
			}()
		}
		for i := range 3 {
			time.Sleep(6 * time.Millisecond)
			synctest.Wait()
			if loadUint64(q, queueSlotsOffset+i*queueSlotSize+queueSlotTurnOffset) != 1 {
				t.Fatalf("request %d was not published", i+1)
			}
			putInt32(s.request, socketResponseUnion, responseWrite)
			putInt64(s.request, socketResponseUnion+168-32, 1)
			atomic.StoreUint32((*uint32)(unsafe.Pointer(&s.request[socketSemOffset])), 1)
		}
		for range 3 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	})
}

func TestPoolWriteOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := make([]byte, pageSize)
		putUint64(q, queueCapacityOffset, 1)
		s := &socketTransport{queues: [][]byte{q}, request: make([]byte, pageSize), io: make([]byte, pageSize)}
		c := &Client{timeout: time.Millisecond, sockets: []*socketTransport{s}}
		c.initPool()
		f := &File{client: c, flags: syscall.O_WRONLY}
		check := func(ctx context.Context, want error, ambiguous bool) {
			t.Helper()
			_, err := f.WriteContext(ctx, []byte("x"))
			if !errors.Is(err, want) || IsAmbiguous(err) != ambiguous {
				t.Errorf("got %v (ambiguous %t), want %v (ambiguous %t)", err, IsAmbiguous(err), want, ambiguous)
			}
		}
		busy, err := c.acquireSocket(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*c.timeout)
		defer cancel()
		check(ctx, context.DeadlineExceeded, false)
		if ctx.Err() == nil {
			t.Error("pool wait returned before the caller's deadline")
		}
		c.releaseSocket(busy)
		putUint64(q, queueSlotsOffset+queueSlotTurnOffset, 1) // daemon queue full
		check(t.Context(), context.DeadlineExceeded, false)
		putUint64(q, queueSlotsOffset+queueSlotTurnOffset, 0)
		check(t.Context(), context.DeadlineExceeded, true) // published, no reply
		check(t.Context(), os.ErrClosed, false)            // last socket retired
		if got := loadUint64(q, queueHeadOffset); got != 1 {
			t.Fatalf("published %d requests, want 1", got)
		}
	})
}

func TestSocketPoolWaitAndRetire(t *testing.T) {
	c := &Client{sockets: []*socketTransport{{}, {}}}
	c.initPool()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := c.acquireSocket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.acquireSocket(ctx)
	if err != nil || first == second {
		t.Fatalf("expected two distinct connections: %v", err)
	}
	wait, stop := context.WithCancel(ctx)
	stop()
	if _, _, err = c.execute(wait, requestStat, nil, 0, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("saturated pool ignored cancellation: %v", err)
	}
	failure := &RPCError{Op: "wait for response", Err: context.DeadlineExceeded, Ambiguous: true}
	first.failed = failure
	c.releaseSocket(first)
	c.releaseSocket(second)
	for range 5 {
		idle, err := c.acquireSocket(ctx)
		if err != nil || idle != second {
			t.Fatalf("did not get healthy socket: %v", err)
		}
		c.releaseSocket(idle)
	}
	last, err := c.acquireSocket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := c.acquireSocket(ctx); done <- err }()
	last.failed = failure
	c.releaseSocket(last)
	if err := <-done; !errors.Is(err, os.ErrClosed) {
		t.Fatalf("exhausted pool: %v", err)
	}
}

func TestSocketPoolUsesFirstAvailableConnection(t *testing.T) {
	c := &Client{sockets: []*socketTransport{{}, {}}}
	c.initPool()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := c.acquireSocket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.releaseSocket(first)
	second, err := c.acquireSocket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go c.releaseSocket(second)
	next, err := c.acquireSocket(ctx)
	if err != nil || next != second {
		t.Fatalf("waited behind a busy socket: %v", err)
	}
	c.releaseSocket(next)
}
