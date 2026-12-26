//go:build linux && amd64

package pfsnative

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	DefaultServerDir = "/var/run/pfsd"
	DefaultCluster   = "polarstore"
	DefaultTimeout   = 5 * time.Second
	MaxIOSize        = 4 << 20
	MaxHostID        = 254
	MaxConnections   = MaxHostID

	ReadOnly  = 0x01 | 0x10
	ReadWrite = 0x01 | 0x02 | 0x10
)

type Config struct {
	ServerDir string
	Cluster   string
	PBD       string
	HostID    int
	Flags     int
	Timeout   time.Duration

	HostIDMin   int                  // Lowest reserved RW host ID. Zero reserves only HostID.
	Connections int                  // Requested socket pool size. Defaults to 1.
	Warnf       func(string, ...any) // Optional notification of a reduced pool.
}

// Client is a native-Go PFSD transport connection.
type Client struct {
	rpcMu    sync.Mutex
	opMu     sync.RWMutex
	pidPath  string
	pidFile  *os.File
	metaLock *os.File
	hostLock *os.File
	pbdRoot  string
	ack      mountAck
	mappings [][]byte
	closed   bool
	timeout  time.Duration
	sockets  []*socketTransport
	rwPool   bool
	idle     chan *socketTransport
	healthy  atomic.Int32
	rpcLimit int
}

func (c *Client) ioLimit() int {
	if c.rpcLimit > 0 {
		return c.rpcLimit
	}
	return MaxIOSize
}

// selectMapping routes each request to a sufficiently large size class.
// Small classes for metadata must not limit file I/O on larger mappings.
func shmIOLimit(mappings [][]byte) (int, error) {
	var largest uint64
	for _, mapping := range mappings {
		h, err := decodeShmHeader(mapping)
		if err != nil {
			return 0, err
		}
		if h.UnitSize == 0 || h.UnitSize > uint64(len(mapping)) {
			return 0, fmt.Errorf("invalid PFSD shared memory unit size %d", h.UnitSize)
		}
		largest = max(largest, h.UnitSize)
	}
	if largest == 0 {
		return 0, errors.New("no PFSD shared memory size classes")
	}
	return int(min(largest, MaxIOSize)), nil
}

func Mount(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.ServerDir == "" {
		cfg.ServerDir = DefaultServerDir
	}
	if cfg.Cluster == "" {
		cfg.Cluster = DefaultCluster
	}
	if cfg.Flags == 0 {
		cfg.Flags = ReadWrite
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.HostID < 0 || cfg.HostID > MaxHostID {
		return nil, fmt.Errorf("PFSD host ID is out of range (max %d): %d", MaxHostID, cfg.HostID)
	}
	if cfg.HostIDMin > 0 && cfg.HostIDMin > cfg.HostID {
		return nil, fmt.Errorf("PFSD host ID minimum %d is above the host ID %d", cfg.HostIDMin, cfg.HostID)
	}
	if _, err := encodeMountRequest(mountRequest{Cluster: cfg.Cluster, PBD: cfg.PBD}); err != nil {
		return nil, err
	}

	// Recent PFSD versions expose a Unix-socket/memfd transport. Prefer it
	// when its well-known socket exists, while retaining compatibility with
	// the older pidfile/shared-memory protocol below.
	if socketPath := socketPathFor(cfg); socketPath != "" {
		if filepath.Ext(cfg.ServerDir) == ".socket" {
			// An explicit socket address must not silently select the legacy
			// pidfile protocol when the daemon is down or restarting.
			return mountSocket(ctx, cfg, socketPath)
		}
		if _, err := os.Stat(socketPath); err == nil {
			return mountSocket(ctx, cfg, socketPath)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect PFSD socket %q: %w", socketPath, err)
		}
	}

	return mountLegacy(ctx, cfg)
}

func mountLegacy(ctx context.Context, cfg Config) (*Client, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	c := &Client{
		pidPath: filepath.Join(cfg.ServerDir, fmt.Sprintf("%d.pid", os.Getpid())),
		pbdRoot: "/" + cfg.PBD,
		timeout: cfg.Timeout,
	}
	if cfg.Flags&ReadWrite == ReadWrite {
		if err := c.acquireMountLocks(ctx, cfg.PBD, cfg.HostID); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(c.pidPath, os.O_RDWR|os.O_CREATE|os.O_EXCL|unix.O_SYNC, 0o644)
	if err != nil {
		c.closeMountLocks()
		return nil, fmt.Errorf("create PFSD pidfile %q: %w", c.pidPath, err)
	}
	c.pidFile = f
	ok := false
	defer func() {
		if !ok {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = c.close(cleanupCtx, true, true)
		}
	}()

	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, fmt.Errorf("lock PFSD pidfile %q: %w", c.pidPath, err)
	}

	ack, err := requestLegacyMount(ctx, f, cfg)
	if err != nil {
		return nil, err
	}
	c.ack = ack
	if c.metaLock != nil {
		_ = c.metaLock.Close()
		c.metaLock = nil
	}
	for i, name := range ack.ShmNames {
		if name == "" {
			return nil, fmt.Errorf("PFSD shared memory filename %d is empty", i)
		}
		mapping, mapErr := mapShm(name)
		if mapErr != nil {
			return nil, mapErr
		}
		c.mappings = append(c.mappings, mapping)
	}
	c.rpcLimit, err = shmIOLimit(c.mappings)
	if err != nil {
		return nil, err
	}
	ok = true
	return c, nil
}

func requestLegacyMount(ctx context.Context, f *os.File, cfg Config) (mountAck, error) {
	oldAckBytes := make([]byte, pageSize)
	oldEpoch := uint32(0)
	if n, readErr := f.ReadAt(oldAckBytes, pageSize); readErr == nil && n == pageSize {
		oldAck, decodeErr := decodeMountAck(oldAckBytes)
		if decodeErr != nil {
			return mountAck{}, decodeErr
		}
		oldEpoch = oldAck.Epoch
	} else if readErr != nil && !errors.Is(readErr, io.EOF) {
		return mountAck{}, fmt.Errorf("read old PFSD mount acknowledgement: %w", readErr)
	}

	req, err := encodeMountRequest(mountRequest{
		Cluster: cfg.Cluster, PBD: cfg.PBD, HostID: int32(cfg.HostID),
		Flags: int32(cfg.Flags), Epoch: oldEpoch + 1,
	})
	if err != nil {
		return mountAck{}, err
	}
	if n, writeErr := f.WriteAt(req, 0); writeErr != nil || n != len(req) {
		return mountAck{}, writeFailure("write PFSD mount request", n, len(req), writeErr)
	}
	if err = f.Chmod(0o666); err != nil {
		return mountAck{}, fmt.Errorf("signal PFSD mount request: %w", err)
	}

	ack, err := waitMountAck(ctx, f, oldEpoch+1)
	if err != nil {
		return mountAck{}, err
	}
	if ack.Version != protocolVersion {
		return mountAck{}, fmt.Errorf("unsupported PFSD protocol version: got %d, want %d", ack.Version, protocolVersion)
	}
	if ack.Error != 0 {
		return mountAck{}, &DaemonError{Code: ack.Error, Message: ack.Message}
	}
	if ack.ConnectID < 0 || ack.MountID < 0 {
		return mountAck{}, fmt.Errorf("invalid PFSD mount acknowledgement: connection=%d mount=%d", ack.ConnectID, ack.MountID)
	}
	return ack, nil
}

type DaemonError struct {
	Code    int32
	Message string
}

func (e *DaemonError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("PFSD rejected mount with error %d", e.Code)
	}
	return fmt.Sprintf("PFSD rejected mount with error %d: %s", e.Code, e.Message)
}

func (e *DaemonError) Unwrap() error {
	if e.Code >= 0 {
		return nil
	}
	return syscall.Errno(-e.Code)
}

func (c *Client) ConnectionID() int32 {
	if len(c.sockets) > 0 {
		return int32(c.sockets[0].connectionID)
	}
	return c.ack.ConnectID
}
func (c *Client) MountID() int32 { return c.ack.MountID }

func (c *Client) Close() error {
	if c.rwPool {
		return c.CloseContext(context.Background())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return c.CloseContext(ctx)
}

func (c *Client) CloseContext(ctx context.Context) error {
	c.rpcMu.Lock()
	defer c.rpcMu.Unlock()
	c.opMu.Lock()
	defer c.opMu.Unlock()
	return c.close(ctx, true, true)
}

func (c *Client) close(ctx context.Context, signalUnmount, wait bool) error {
	if c.closed {
		return nil
	}
	c.closed = true
	defer c.closeMountLocks()
	if len(c.sockets) > 0 {
		return c.closeSockets(ctx)
	}

	var errs []error
	for _, mapping := range c.mappings {
		if err := unix.Munmap(mapping); err != nil {
			errs = append(errs, fmt.Errorf("unmap PFSD shared memory: %w", err))
		}
	}
	c.mappings = nil
	if c.pidFile == nil {
		return errors.Join(errs...)
	}
	if err := unix.Flock(int(c.pidFile.Fd()), unix.LOCK_UN); err != nil {
		errs = append(errs, fmt.Errorf("unlock PFSD pidfile: %w", err))
	}
	if signalUnmount {
		if err := c.pidFile.Chmod(0o777); err != nil {
			errs = append(errs, fmt.Errorf("signal PFSD unmount: %w", err))
		}
	}
	if err := c.pidFile.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close PFSD pidfile: %w", err))
	}
	c.pidFile = nil
	if wait {
		errs = append(errs, c.waitForUnmount(ctx))
	}
	return errors.Join(errs...)
}

func (c *Client) waitForUnmount(ctx context.Context) error {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := os.Stat(c.pidPath)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("wait for PFSD unmount: %w", err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for PFSD unmount: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (c *Client) acquireMountLocks(ctx context.Context, pbd string, hostID int) error {
	lockPath := filepath.Join("/var/run/pfs", pbd+"-paxos-hostid")
	return c.acquireMountLocksAt(ctx, lockPath, hostID)
}

func (c *Client) acquireMountLocksAt(ctx context.Context, lockPath string, hostID int) error {
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o666)
	if err != nil {
		return fmt.Errorf("open PFSD host-ID lock %q: %w", lockPath, err)
	}
	c.metaLock = f
	for {
		err = unix.FcntlFlock(f.Fd(), unix.F_OFD_SETLK, &unix.Flock_t{
			Type: unix.F_WRLCK, Whence: io.SeekStart, Start: 255 * 1024, Len: 1024,
		})
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EACCES) && !errors.Is(err, syscall.EAGAIN) {
			c.closeMountLocks()
			return fmt.Errorf("lock PFSD mount metadata: %w", err)
		}
		select {
		case <-ctx.Done():
			c.closeMountLocks()
			return fmt.Errorf("lock PFSD mount metadata: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}

	host, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o666)
	if err != nil {
		c.closeMountLocks()
		return fmt.Errorf("open PFSD host-ID lock %q: %w", lockPath, err)
	}
	c.hostLock = host
	if hostID == 0 {
		// The exclusive host-zero lock covers metadata too.
		_ = c.metaLock.Close()
		c.metaLock = nil
	}
	if err = c.setHostLock(hostID, unix.F_WRLCK); err != nil {
		c.closeMountLocks()
		return err
	}
	return nil
}

// One open file description owns all host ranges for this client. Closing
// the metadata descriptor does not release any of these reservations.
func (c *Client) setHostLock(hostID int, typ int16) error {
	length := int64(1024)
	if hostID == 0 {
		length = 0
	}
	err := unix.FcntlFlock(c.hostLock.Fd(), unix.F_OFD_SETLK, &unix.Flock_t{
		Type: typ, Whence: io.SeekStart, Start: int64(hostID) * 1024, Len: length,
	})
	if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
		return fmt.Errorf("PFSD host ID %d is already in use locally: %w", hostID, err)
	}
	if err != nil {
		return fmt.Errorf("update PFSD host ID %d lock: %w", hostID, err)
	}
	return nil
}

func (c *Client) closeMountLocks() {
	if c.metaLock != nil {
		_ = c.metaLock.Close()
		c.metaLock = nil
	}
	if c.hostLock != nil {
		_ = c.hostLock.Close()
		c.hostLock = nil
	}
}

func waitMountAck(ctx context.Context, f *os.File, epoch uint32) (mountAck, error) {
	ticker := time.NewTicker(100 * time.Microsecond)
	defer ticker.Stop()
	for {
		st, err := f.Stat()
		if err != nil {
			return mountAck{}, fmt.Errorf("stat PFSD pidfile: %w", err)
		}
		if st.Size() >= pidFileSize {
			b := make([]byte, pageSize)
			n, readErr := f.ReadAt(b, pageSize)
			if readErr != nil || n != len(b) {
				return mountAck{}, writeFailure("read PFSD mount acknowledgement", n, len(b), readErr)
			}
			ack, decodeErr := decodeMountAck(b)
			if decodeErr != nil {
				return mountAck{}, decodeErr
			}
			if ack.Epoch >= epoch {
				return ack, nil
			}
		}
		select {
		case <-ctx.Done():
			return mountAck{}, fmt.Errorf("wait for PFSD mount acknowledgement: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func mapShm(name string) ([]byte, error) {
	f, err := os.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("open PFSD shared memory %q: %w", name, err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat PFSD shared memory %q: %w", name, err)
	}
	if st.Size() < pageSize || st.Size() > int64(^uint(0)>>1) {
		return nil, fmt.Errorf("invalid PFSD shared memory %q size: %d", name, st.Size())
	}
	b, err := unix.Mmap(int(f.Fd()), 0, int(st.Size()), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("map PFSD shared memory %q: %w", name, err)
	}
	h, err := decodeShmHeader(b)
	if err == nil && h.Magic != shmMagic {
		err = fmt.Errorf("invalid PFSD shared memory %q magic: %#x", name, h.Magic)
	}
	if err == nil && h.Version != shmVersion {
		err = fmt.Errorf("unsupported PFSD shared memory %q version: %d", name, h.Version)
	}
	// Some PFSD v2 builds leave the optional shared-memory index field zero in
	// every region. The daemon acknowledgement already supplies the region
	// names, and request routing uses the validated unit size from each header.
	if err != nil {
		_ = unix.Munmap(b)
		return nil, err
	}
	return b, nil
}

func writeFailure(op string, got, want int, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	return fmt.Errorf("%s: %w (got %d bytes, want %d)", op, syscall.EIO, got, want)
}
