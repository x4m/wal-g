# Native Go PFSD client

This package is an experimental, cgo-free implementation of the PFSD
transports. It implements the connection lifecycle and the filesystem
operations needed by WAL-G: stat, directory listing and mutation, open,
sequential read/write, rename, and removal.

When `/var/run/pfsd-<pbd>.socket` exists, the client automatically uses the
socket/memfd transport: it receives daemon queues via `SCM_RIGHTS`, registers
its shared request and I/O buffers, and submits requests through the shared
MPMC queue. Otherwise it falls back to the legacy lifecycle:

1. create and lock the SDK pidfile;
2. send the mount request using the PFSD v2 binary layout;
3. wait for and validate the daemon acknowledgement;
4. map and validate all seven shared-memory regions;
5. signal unmount, close the pidfile, and wait for daemon cleanup.

It is wired into WAL-G with the `pfsnative` build tag and supports direct
PolarDB backup, restore, `wal-push`, and `wal-fetch`. The request path uses
atomic request ownership, epochs, cancellation via `REQ_ZOMBIE`, and
response-state polling. PFSD's own
SDK documents the response semaphore as a CPU-usage optimization; completion
is published through the atomic `REQ_WAIT_RELEASE` state, so the native client
does not call into glibc to wait. Legacy writes are serialized per client;
independent reads can use separate request slots concurrently.

On the socket transport, `Config.Connections` defaults to one. Each RPC
borrows one idle connection until completion. The supported protocol
addresses files by inode and common metadata, not by a socket-local file
descriptor. Requests on one File are serialized, but successive requests
may use different connections. Distinct files can be written concurrently.
Read-only connections share `HostID`; writers acquire separate host IDs
descending to an explicitly reserved `HostIDMin`. Without that lower
bound only `HostID` is used. A zero SDK host ID is exclusive.

Mutating calls are never automatically replayed after publication. Transient
write, rename, and directory-operation failures are marked ambiguous because
the daemon may have completed them before the client lost the response.

The client is intentionally restricted to Linux/amd64. Both transports map
structures that use the platform C ABI (`size_t`, `sem_t`, atomics, and
alignment). Supporting another architecture requires ABI validation against
the corresponding PFSD build.

Run the real-daemon test with:

```sh
PFSNATIVE_TEST_PBD=vdb \
PFSNATIVE_TEST_HOST_ID=14 \
PFSNATIVE_TEST_HOST_ID_MIN=11 \
PFSNATIVE_TEST_CONNECTIONS=4 \
PFSNATIVE_TEST_SERVER_DIR=/var/run/pfsd/vdb \
PFSNATIVE_TEST_STAT_PATH=/vdb/wal-g-integration \
PFSNATIVE_TEST_READ_PATH=/vdb/wal-g-integration/path/to/file \
PFSNATIVE_TEST_READ_SHA256=expected-digest \
go test -mod=mod ./pkg/pfsnative -run TestMountIntegration -v
```

Use a host ID reserved for the test. The client acquires the same
`/var/run/pfs/<pbd>-paxos-hostid` range locks as the C SDK.
For the legacy transport, `ServerDir` is the final watched PBD directory (for
example `/var/run/pfsd/vdb`), not its parent. A value ending in `.socket`
selects that socket explicitly; otherwise the socket transport probes the
standard `/var/run/pfsd-<pbd>.socket` path before falling back to `ServerDir`.

Build WAL-G without cgo using:

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  go build -tags pfsnative -o wal-g-pg-pfsnative ./main/pg
```

`WALG_PFSD_TIMEOUT` controls mount and filesystem request timeouts. I/O
is split into requests of at most 4 MiB, further limited by the largest
available size class for legacy shared memory.

PFSD permits only one live process for a PBD/host-ID pair. A PostgreSQL
`archive_command` process therefore needs a host ID different from a
simultaneous `backup-push`. For restore, prefer `wal-g daemon` plus
`walg-daemon-client`: PostgreSQL routinely probes missing WAL/history files,
and a long-lived daemon keeps one mount across those expected failures.

## Failure handling

Mount and individual filesystem requests honor `Config.Timeout`. Waiting for
a free connection counts against the caller's deadline, not the RPC timeout.
The RPC timeout includes waiting for a daemon queue slot. A timeout before
publication has a known outcome: the request was not sent. An explicit
`.socket` address never falls back to the legacy
pidfile transport. After a socket request times out with an unknown outcome,
that connection is retired. Other connections can still serve requests.
If none remain, close the client and remount. `IsAmbiguous(err)` identifies
an unknown outcome. Do not blindly retry a write or rename: it may already
have completed. In-flight request buffers are not reused after a timeout.

Writable mounts use Linux OFD range locks, which conflict with the SDK's POSIX
range locks and also protect distinct clients in the same Go process. The
metadata range is released after mount; each host-ID range is held until Close.
Secondary RW sockets are disconnected before the first socket to avoid
transferring a live lease to a departing host. Peer EOF orders disconnects
on the supported daemon; it does not acknowledge durable writes.
If only this wait exceeds the internal disconnect budget, Close returns
ErrDisconnectTimeout. Compare by equality to distinguish this from a joined
error that also includes a local cleanup failure. A caller deadline expiring
in CloseContext is not an internal disconnect timeout.
