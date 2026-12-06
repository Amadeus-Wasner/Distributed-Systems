"""Dynamic discovery of hosts by UDP broadcast (R-1, spec §5.1).

Concept (lecture 04): a broadcast reaches every process in the same LAN
segment, so a new process needs no list of addresses. It asks "who is there?"
and the others answer by unicast. Assumptions: all processes are in one
broadcast domain, and UDP may lose datagrams, so requests are repeated.

Every process has two UDP sockets:
- the shared socket on the discovery port receives broadcasts. It is bound with
  SO_REUSEADDR, so several servers on one machine can listen on the same port;
- a private socket on an ephemeral port sends the process's own requests and
  receives the unicast replies, because a unicast datagram to a port that is
  shared by several sockets is delivered to only one of them.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from ludo.protocol import ProtocolError, decode, encode, observe_hosts

log = logging.getLogger("ludo.discovery")

Address = tuple[str, int]
DatagramHandler = Callable[[dict[str, Any], Address], None]


def default_broadcast_addresses() -> list[str]:
    """255.255.255.255 plus the directed /24 broadcast of every local IPv4 address.

    On Windows a limited broadcast leaves through one interface only (often a
    virtual adapter), hence the directed broadcasts.
    """
    addresses = {"255.255.255.255"}
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)
    except OSError:
        infos = []
    for info in infos:
        ip = str(info[4][0])
        if not ip.startswith("127."):
            addresses.add(ip.rsplit(".", 1)[0] + ".255")
    return sorted(addresses)


def open_udp_socket(port: int) -> socket.socket:
    """UDP socket on 0.0.0.0:port that may send broadcasts; port 0 = private ephemeral port."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    if port:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        # Windows: do not turn an ICMP "port unreachable" into an error on the next receive.
        sock.ioctl(socket.SIO_UDP_CONNRESET, False)
    sock.bind(("0.0.0.0", port))
    sock.setblocking(False)
    return sock


@dataclass(frozen=True)
class Here:
    """A HERE reply: a server that answered our DISCOVER."""

    uuid: str
    host: str
    port: int
    state: str  # "in_ring" or "discovering"
    leader: str | None
    role: str  # "server" or "leader"

    @classmethod
    def from_message(cls, msg: dict[str, Any], host: str) -> Here:
        return cls(msg["from"], host, int(msg["port"]), msg["state"], msg.get("leader"), msg["role"])


def decide(replies: Sequence[Here], my_uuid: str) -> tuple[str, Here | None]:
    """Spec §5.1 steps 3-5, given the latest HERE of every replier.

    Returns ("join", target) if a server is in the ring (the leader preferred),
    ("wait", None) if a discovering server with a higher UUID will found the
    ring, otherwise ("found", None).
    """
    in_ring = [r for r in replies if r.state == "in_ring"]
    if in_ring:
        leaders = [r for r in in_ring if r.role == "leader"]
        return "join", max(leaders or in_ring, key=lambda r: r.uuid)
    if any(r.uuid > my_uuid for r in replies):
        return "wait", None
    return "found", None


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, deliver: Callable[[bytes, Address], None]) -> None:
        self.deliver = deliver

    def datagram_received(self, data: bytes, addr: Address) -> None:
        self.deliver(data, addr)

    def error_received(self, exc: Exception) -> None:
        log.debug("UDP error: %r", exc)


class Discovery:
    """The UDP endpoints of one process (server, client or monitor).

    Datagrams of other clusters and the process's own datagrams are ignored.
    Replies a `collect` call is waiting for go to that call; every other
    datagram goes to `on_datagram`.
    """

    def __init__(
        self,
        cluster: str,
        uuid: str,
        discovery_port: int,
        broadcast: Sequence[str],
        listen: bool,
        on_datagram: DatagramHandler | None = None,
    ) -> None:
        self.cluster = cluster
        self.uuid = uuid
        self.discovery_port = discovery_port
        self.broadcast_addresses = list(broadcast) or default_broadcast_addresses()
        self.listen = listen
        self.on_datagram = on_datagram
        self._transports: list[asyncio.DatagramTransport] = []
        self._private: asyncio.DatagramTransport | None = None
        self._waiting: dict[str, asyncio.Queue[tuple[dict[str, Any], Address]]] = {}

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        ports = [0, self.discovery_port] if self.listen else [0]
        for port in ports:
            transport, _ = await loop.create_datagram_endpoint(
                lambda: _Protocol(self._deliver), sock=open_udp_socket(port))
            self._transports.append(transport)
        self._private = self._transports[0]

    def close(self) -> None:
        for transport in self._transports:
            transport.close()

    def send(self, msg: dict[str, Any], addr: Address) -> None:
        """Unicast from the private socket."""
        assert self._private is not None
        try:
            self._private.sendto(encode(msg), addr)
        except (OSError, ProtocolError) as exc:
            log.debug("send to %s failed: %r", addr, exc)

    def broadcast(self, msg: dict[str, Any]) -> None:
        for address in self.broadcast_addresses:
            self.send(msg, (address, self.discovery_port))

    async def collect(
        self,
        request: dict[str, Any],
        reply_type: str,
        rounds: int,
        interval: float,
        first_only: bool = False,
    ) -> list[tuple[dict[str, Any], Address]]:
        """Broadcast `request` `rounds` times, `interval` apart, and collect the replies."""
        queue: asyncio.Queue[tuple[dict[str, Any], Address]] = asyncio.Queue()
        self._waiting[reply_type] = queue
        replies: list[tuple[dict[str, Any], Address]] = []
        loop = asyncio.get_running_loop()
        try:
            for _ in range(rounds):
                self.broadcast(request)
                deadline = loop.time() + interval
                while (remaining := deadline - loop.time()) > 0:
                    try:
                        replies.append(await asyncio.wait_for(queue.get(), remaining))
                    except TimeoutError:
                        break
                    if first_only:
                        return replies
            return replies
        finally:
            del self._waiting[reply_type]

    def _deliver(self, data: bytes, addr: Address) -> None:
        try:
            msg = decode(data)
        except ProtocolError as exc:
            log.debug("ignoring datagram from %s: %s", addr, exc)
            return
        if msg.get("cluster") != self.cluster or msg.get("from") == self.uuid:
            return
        observe_hosts(msg, addr[0])
        queue = self._waiting.get(msg["type"])
        if queue is not None:
            queue.put_nowait((msg, addr))
        elif self.on_datagram is not None:
            try:
                self.on_datagram(msg, addr)
            except (KeyError, TypeError, ValueError) as exc:
                log.warning("bad %s datagram from %s: %r", msg["type"], addr, exc)
