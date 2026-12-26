"""Check the fault injector without a PFSD installation or a block device."""

import os
import socket
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path

from delay_disconnect import proxy


class TestDisconnectProxy(unittest.TestCase):
    def test_only_second_eof_is_delayed(self):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            def listen(name):
                sock = stack.enter_context(socket.socket(socket.AF_UNIX))
                sock.bind(str(Path(tmp) / name))
                sock.listen()
                return sock

            daemon = listen("daemon.socket")
            listener = listen("proxy.socket")
            child = stack.enter_context(subprocess.Popen(
                [sys.executable, "-B", __file__, listener.getsockname()], stdin=daemon,
            ))
            proxy(stack, listener, daemon.getsockname(), child)


def exercise(endpoint):
    # Run both ends in a subprocess so the proxy can detect client exit.
    with ExitStack() as stack:
        daemon = stack.enter_context(socket.socket(fileno=0))
        clients = []
        for index in range(3):
            client = stack.enter_context(socket.socket(socket.AF_UNIX))
            client.connect(endpoint)
            clients.append(client)
            peer = stack.enter_context(daemon.accept()[0])
            for sender, receiver in ((peer, client), (client, peer)):
                with tempfile.TemporaryFile() as queue:
                    socket.send_fds(sender, [b"q"], [queue.fileno()])
                    data, fds, _, _ = socket.recv_fds(receiver, 1, 1)
                    assert data == b"q" and len(fds) == 1
                    assert os.path.samestat(os.fstat(fds[0]), os.fstat(queue.fileno()))
                    os.close(fds[0])
            client.shutdown(socket.SHUT_WR)
            assert peer.recv(1) == b""
            peer.close()
            if index != 1:
                assert client.recv(1) == b""
        # The third exchange is a barrier: the proxy already had to handle
        # the previous disconnect. No sleep or ordering by wall clock.
        clients[1].setblocking(False)
        with unittest.TestCase().assertRaises(BlockingIOError):
            clients[1].recv(1)


if __name__ == "__main__":
    if len(sys.argv) == 2 and sys.argv[1].endswith(".socket"):
        socket.setdefaulttimeout(5)
        exercise(sys.argv[1])
    else:
        unittest.main()
