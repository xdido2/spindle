"""Settings and checks of a socket, the same for both clients."""

import socket
import time

# the server and firewalls drop silent connections, a new one is cheaper than a lost reply
IDLE = 60


def tune(sock: socket.socket) -> None:
    # commands are small, they must not wait for more data
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)


def is_fresh(sock: socket.socket, used_at: float) -> bool:
    """Can a waiting connection take a command? Nothing is sent."""
    if time.monotonic() - used_at > IDLE:
        return False
    try:
        sock.setblocking(False)
        # b"": the server closed it. Some bytes: a reply that nobody asked for
        sock.recv(1, socket.MSG_PEEK)
        return False
    except BlockingIOError:
        return True  # silence, as it must be
    except OSError:
        return False
