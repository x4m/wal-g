//go:build linux && amd64

package pfsnative

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func testPoolSocket(t *testing.T) (*socketTransport, *net.UnixConn) {
	t.Helper()
	addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "pfsd.socket"), Net: "unix"}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.DialUnix("unix", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	peer, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return &socketTransport{conn: client, requestFD: -1, ioFD: -1}, peer
}

func TestRWPoolDisconnectsLeaseOwnerLast(t *testing.T) {
	owner, ownerPeer := testPoolSocket(t)
	extra, extraPeer := testPoolSocket(t)
	last, lastPeer := testPoolSocket(t)
	c := &Client{rwPool: true, sockets: []*socketTransport{owner, extra, last}}
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	// The daemon must see the sibling's EOF before the owner can disconnect.
	var b [1]byte
	// Withhold both replies until both requests have arrived.
	for _, peer := range []*net.UnixConn{extraPeer, lastPeer} {
		_ = peer.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := peer.Read(b[:]); !errors.Is(err, io.EOF) {
			t.Fatalf("extra socket: %v", err)
		}
	}
	_ = ownerPeer.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if _, err := ownerPeer.Read(b[:]); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("released lease owner early: %v", err)
	}
	if err := extraPeer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := lastPeer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_ = ownerPeer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := ownerPeer.Read(b[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("owner socket: %v", err)
	}
}

func TestRWPoolDisconnectTimeout(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		owner, _ := testPoolSocket(t)
		extra, _ := testPoolSocket(t) // The peer never replies to CloseWrite.
		c := &Client{rwPool: true, timeout: 10 * time.Millisecond, sockets: []*socketTransport{owner, extra}}
		if mixed {
			if err := owner.conn.Close(); err != nil {
				t.Fatal(err)
			}
		}
		err := c.Close()
		if !errors.Is(err, ErrDisconnectTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected a disconnect timeout, got %v", err)
		}
		if mixed && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("lost owner close failure: %v", err)
		}
		if (err == ErrDisconnectTimeout) == mixed {
			t.Fatalf("unexpected standalone timeout (mixed=%t): %v", mixed, err)
		}
		if !owner.closed || !extra.closed {
			t.Fatal("leaked connection")
		}
	}
}

func TestRWPoolCloseCancellationStillClosesSockets(t *testing.T) {
	owner, _ := testPoolSocket(t)
	extra, _ := testPoolSocket(t)
	c := &Client{rwPool: true, sockets: []*socketTransport{owner, extra}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.CloseContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("close: %v", err)
	}
	if !owner.closed || !extra.closed {
		t.Fatal("leaked connection")
	}
}

func TestRWPoolCloseCallerDeadline(t *testing.T) {
	owner, _ := testPoolSocket(t)
	extra, _ := testPoolSocket(t) // The daemon does not acknowledge the half-close.
	c := &Client{rwPool: true, timeout: time.Second, sockets: []*socketTransport{owner, extra}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	err := c.CloseContext(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrDisconnectTimeout) {
		t.Fatalf("caller deadline must not be a PFSD disconnect timeout: %v", err)
	}
	if !owner.closed || !extra.closed {
		t.Fatal("leaked connection")
	}
}

func waitDisconnect(conn *net.UnixConn, _, _, _ []byte) error {
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, err := io.Copy(io.Discard, conn)
	return err
}

func serveExtra(listener *net.UnixListener, mode string, host, flags int, cancel context.CancelFunc) error {
	if mode != "cancel" && mode != "reject" && mode != "slow" {
		return serveSocket(listener, host, flags, waitDisconnect)
	}
	extra, err := listener.AcceptUnix()
	if err != nil {
		return err
	}
	defer extra.Close()
	if mode == "cancel" {
		cancel()
	}
	if mode == "cancel" || mode == "slow" {
		return waitDisconnect(extra, nil, nil, nil)
	}
	return nil
}

func checkHostLock(t *testing.T, path string, host int, held bool) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	l := unix.Flock_t{Type: unix.F_WRLCK, Start: int64(host) * 1024, Len: 1024}
	if err = unix.FcntlFlock(f.Fd(), unix.F_OFD_GETLK, &l); err != nil {
		t.Fatal(err)
	}
	if (l.Type != unix.F_UNLCK) != held {
		t.Fatalf("host %d: want held=%t", host, held)
	}
}

func TestSocketPoolMount(t *testing.T) {
	for _, mode := range []string{"rw", "ro", "busy", "reject", "cancel", "slow"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			lockPath := filepath.Join(dir, "locks")
			socketPath := filepath.Join(dir, "disk.socket")
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			_ = listener.SetDeadline(time.Now().Add(3 * time.Second))
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var warned bool
			cfg := Config{
				Warnf: func(string, ...any) { warned = true }, PBD: "disk", Timeout: 3 * time.Second,
				HostID: 29, HostIDMin: 28, Flags: ReadWrite, Connections: 2,
			}
			if mode == "slow" {
				cfg.Timeout = 300 * time.Millisecond
			}
			second := 28
			if mode == "ro" {
				cfg.Flags = ReadOnly
				second = 29
			}
			if mode == "busy" {
				other := &Client{}
				if err := other.acquireMountLocksAt(ctx, lockPath, 28); err != nil {
					t.Fatal(err)
				}
				defer other.closeMountLocks()
				_ = other.metaLock.Close()
				other.metaLock = nil
			}
			server := make(chan error, 2)
			// Accept in order, keep the first socket open while mounting the second.
			go func() {
				server <- serveSocket(listener, 29, cfg.Flags, func(conn *net.UnixConn, q, r, b []byte) error {
					if mode != "busy" {
						go func() { server <- serveExtra(listener, mode, second, cfg.Flags, cancel) }()
					}
					return waitDisconnect(conn, q, r, b)
				})
			}()
			checkLock := func(host int, held bool) { t.Helper(); checkHostLock(t, lockPath, host, held) }
			c, err := mountSocketAt(ctx, cfg, socketPath, lockPath)
			if mode == "cancel" {
				if c != nil || !errors.Is(err, context.Canceled) {
					t.Fatalf("mount on cancellation: %v, %v", c, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				want := 2
				if mode == "reject" || mode == "busy" || mode == "slow" {
					want = 1
				}
				if warned != (want < cfg.Connections) {
					t.Fatalf("reduced pool warning: %t", warned)
				}
				if len(c.sockets) != want {
					t.Fatalf("got %d sockets, want %d", len(c.sockets), want)
				}
				checkLock(255, false)
				checkLock(29, mode != "ro")
				checkLock(28, mode == "rw" || mode == "busy")
				if err = c.Close(); err != nil {
					t.Fatal(err)
				}
			}
			checkLock(29, false)
			checkLock(28, mode == "busy")
			if err = <-server; err != nil {
				t.Fatal(err)
			}
			if mode != "busy" {
				if err = <-server; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
