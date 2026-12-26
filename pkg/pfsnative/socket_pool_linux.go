//go:build linux && amd64

package pfsnative

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// Readers can share a host ID; each writer needs its own reservation.
// ID zero is exclusive and cannot be extended into a band.
func poolHostIDs(cfg Config) []int {
	n := min(max(cfg.Connections, 1), MaxConnections)
	ids := make([]int, 0, n)
	for i := range n {
		id := cfg.HostID
		if i > 0 && cfg.Flags&ReadWrite == ReadWrite {
			id -= i
			// A local lock cannot tell which IDs other nodes own.
			if cfg.HostIDMin <= 0 || id < cfg.HostIDMin {
				break
			}
		}
		ids = append(ids, id)
	}
	return ids
}

func mountSocket(ctx context.Context, cfg Config, socketPath string) (*Client, error) {
	return mountSocketAt(ctx, cfg, socketPath, filepath.Join("/var/run/pfs", cfg.PBD+"-paxos-hostid"))
}

func mountSocketAt(ctx context.Context, cfg Config, socketPath, lockPath string) (*Client, error) {
	// A slow optional connection can exhaust our budget, but only the
	// caller's own cancellation should discard a usable first connection.
	mountCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	c := &Client{pbdRoot: "/" + cfg.PBD, timeout: cfg.Timeout, rwPool: cfg.Flags&ReadWrite == ReadWrite}
	if c.rwPool {
		if err := c.acquireMountLocksAt(mountCtx, lockPath, cfg.HostID); err != nil {
			return nil, err
		}
	}
	var reason error
	for i, id := range poolHostIDs(cfg) {
		cfg.HostID = id
		t, err := c.connect(mountCtx, cfg, socketPath, i > 0)
		if err != nil {
			if i == 0 || ctx.Err() != nil {
				return nil, errors.Join(ctx.Err(), err, c.Close())
			}
			reason = fmt.Errorf("host ID %d: %w", id, err)
			break
		}
		c.sockets = append(c.sockets, t)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	// Release metadata after the last handshake, retaining every host lock.
	if c.metaLock != nil {
		_ = c.metaLock.Close()
		c.metaLock = nil
	}
	c.initPool()
	if cfg.Warnf != nil && len(c.sockets) < cfg.Connections {
		cfg.Warnf("PFSD opened %d of %d connections: %v", len(c.sockets), cfg.Connections, cfg.poolLimitReason(reason))
	}
	return c, nil
}

func (cfg Config) poolLimitReason(err error) error {
	if err != nil {
		return err
	}
	if cfg.HostID == 0 {
		return errors.New("host ID 0 is exclusive; reserve positive host IDs for concurrent writes")
	}
	return errors.New("reserve a wider HostIDMin..HostID range for concurrent writes")
}

func (c *Client) connect(ctx context.Context, cfg Config, socketPath string, extra bool) (*socketTransport, error) {
	if !extra {
		return newSocketTransport(ctx, cfg, socketPath)
	}
	if c.rwPool {
		if err := c.setHostLock(cfg.HostID, unix.F_WRLCK); err != nil {
			return nil, err
		}
	}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	t, err := newSocketTransport(attempt, cfg, socketPath)
	if err != nil && c.rwPool {
		err = errors.Join(err, c.setHostLock(cfg.HostID, unix.F_UNLCK))
	}
	return t, err
}

// The channel owns idle transports. Each live socket is either in the
// channel or checked out by exactly one request under opMu.RLock.
func (c *Client) initPool() {
	c.idle = make(chan *socketTransport, len(c.sockets))
	c.healthy.Store(int32(len(c.sockets)))
	for _, t := range c.sockets {
		c.idle <- t
	}
}

func (c *Client) acquireSocket(ctx context.Context) (*socketTransport, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case t, ok := <-c.idle:
		if !ok {
			return nil, fmt.Errorf("PFSD pool has no usable connections; remount required: %w", os.ErrClosed)
		}
		return t, nil
	}
}

func (c *Client) releaseSocket(t *socketTransport) {
	if t.failed == nil {
		c.idle <- t
		return
	}
	// A failed request may still own the shared buffers. Never put them
	// back into circulation. Only the last failure can close the channel:
	// at that point no healthy sender or idle socket remains.
	if c.healthy.Add(-1) == 0 {
		close(c.idle)
	}
}

// ErrDisconnectTimeout is returned on its own only if every local resource
// closed successfully but a secondary RW peer did not confirm disconnect.
var ErrDisconnectTimeout = fmt.Errorf("waiting for secondary PFSD disconnect: %w", context.DeadlineExceeded)

// The first RW mount can own the on-disk lease. Disconnect its siblings
// first so PFSD never needs to transfer that lease to an about-to-depart
// host. Ordering close(2) calls alone does not order notifications.
func (c *Client) closeSockets(ctx context.Context) error {
	var errs []error
	timedOut := false
	if c.rwPool {
		timeout := c.timeout
		if timeout <= 0 {
			timeout = DefaultTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, timeout, ErrDisconnectTimeout)
		defer cancel()
		// Start all secondary disconnects before waiting for any one peer.
		// Keep the owner connected until all peers have responded.
		for _, t := range c.sockets[1:] {
			errs = append(errs, t.conn.CloseWrite())
		}
	}
	for i := len(c.sockets) - 1; i >= 0; i-- {
		socket := c.sockets[i]
		if i > 0 && c.rwPool {
			if err := socket.waitForEOF(ctx); err == context.DeadlineExceeded && context.Cause(ctx) == ErrDisconnectTimeout {
				timedOut = true
			} else if err != nil {
				errs = append(errs, fmt.Errorf("disconnect PFSD connection %d: %w", i, err))
			}
		}
		errs = append(errs, socket.close())
	}
	err := errors.Join(errs...)
	if !timedOut {
		return err
	}
	if err != nil {
		return errors.Join(err, ErrDisconnectTimeout)
	}
	return ErrDisconnectTimeout
}

// PFSD handles EOF on the control socket in its event loop. Wait until it
// has observed our half-close before disconnecting the lease owner. Peer
// EOF is a disconnect barrier, not a durability or unmount acknowledgement.
func (t *socketTransport) waitForEOF(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Discard the handshake deadline, which may have expired long ago.
	if err := t.conn.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = t.conn.SetReadDeadline(time.Now()) })
	defer stop()
	var b [1]byte
	_, err := t.conn.Read(b[:])
	if errors.Is(err, io.EOF) {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err == nil {
		return errors.New("unexpected PFSD message during disconnect")
	}
	return err
}
