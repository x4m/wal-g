#!/usr/bin/env python3
"""Run one native backup-fetch, withholding the second PFSD socket's EOF."""

import errno
import os
import selectors
import socket
import subprocess
import sys
import tempfile
from contextlib import ExitStack


def forward(src, dst):
    # Forward the control stream, including queue and buffer memfds. Bulk
    # reads and writes go directly between WAL-G and the real daemon.
    data, fds, flags, _ = socket.recv_fds(src, 65536, 253)
    try:
        if flags & socket.MSG_CTRUNC:
            raise RuntimeError("truncated PFSD control message")
        if not data:
            return False
        n = socket.send_fds(dst, [data], fds) if fds else 0
        dst.sendall(data[n:])
        return True
    finally:
        for fd in fds:
            os.close(fd)


def proxy(stack, listener, upstream, child):
    events = stack.enter_context(selectors.DefaultSelector())
    events.register(listener, selectors.EVENT_READ)
    connections = 0
    delayed = False
    while child.poll() is None:
        for key, _ in events.select(0.1):
            if key.fileobj is listener:
                client = stack.enter_context(listener.accept()[0])
                server = stack.enter_context(socket.socket(socket.AF_UNIX))
                server.connect(upstream)
                connections += 1
                events.register(client, selectors.EVENT_READ, (server, False))
                events.register(server, selectors.EVENT_READ, (client, connections == 2))
                continue
            dst, secondary = key.data
            if forward(key.fileobj, dst):
                continue
            events.unregister(key.fileobj)
            if secondary:
                # PFSD saw the disconnect. Keep only the client side open
                # until WAL-G exits, independently of its timeout setting.
                delayed = True
            else:
                # The peer may have half-closed already. It still needs
                # the reverse EOF even after we stopped reading from it.
                try:
                    dst.shutdown(socket.SHUT_WR)
                except OSError as exc:
                    if exc.errno != errno.ENOTCONN:
                        raise
    if child.returncode:
        raise SystemExit(child.returncode)
    if not delayed:
        raise RuntimeError("did not intercept a secondary PFSD disconnect")


def main():
    addr = "WALG_PFSD_SERVER_ADDR"
    upstream = os.environ[addr]
    if not upstream.endswith(".socket") or sys.argv[2] != "backup-fetch":
        raise SystemExit("expected an explicit PFSD socket and backup-fetch")
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        path = os.path.join(tmp, "proxy.socket")
        listener = stack.enter_context(socket.socket(socket.AF_UNIX))
        listener.bind(path)
        listener.listen()
        with subprocess.Popen(sys.argv[1:], env={**os.environ, addr: path}) as child:
            try:
                proxy(stack, listener, upstream, child)
            finally:
                if child.poll() is None:
                    child.kill()


if __name__ == "__main__":
    main()
