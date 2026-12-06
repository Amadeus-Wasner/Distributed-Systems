"""Ring membership of one server (spec §3, §5.1-§5.5).

Concept (lecture 12): a logical unidirectional ring. Each server knows only
itself, its `left` (predecessor) and `right` (successor), `left2` (its left's
left, learned from heartbeats) and the leader. There is no list of servers
anywhere. Ring messages always travel to the right, over one persistent FIFO
TCP link per server.

Concept (lecture 14): crash failure detection by heartbeats. Every server
sends a heartbeat to its right every `hb_interval`; the receiver accepts
heartbeats only from its current left and suspects its left to have crashed
after `hb_timeout` without one. It then repairs the ring around the crashed
node, using `left2`. Such a timeout-based failure detector is unreliable: a
slow or suspended node can be suspected wrongly. A wrongly excluded node (a
"zombie") notices it (NOT_YOUR_RIGHT, failed repair), leaves the ring and
joins again through discovery (§5.5).

Assumptions: fail-stop crashes, at most one crash per detection window,
reliable FIFO channels between live processes (TCP).
"""

from __future__ import annotations

import asyncio
from typing import Any, Protocol

from ludo.config import Timings
from ludo.log import EventLog
from ludo.net import Connection, Link, request
from ludo.protocol import NodeInfo, observe_hosts
from ludo.server.discovery import Discovery

IN_RING = "in_ring"
DISCOVERING = "discovering"
PROBE_ROUNDS = 5  # REPAIR_PROBE broadcasts (spec §5.4 step 5)
PROBE_INTERVAL = 0.5


class RingOwner(Protocol):
    """What the ring needs from the node that owns it."""

    def leader_info(self) -> NodeInfo | None: ...

    def adopt_leader(self, leader: NodeInfo | None) -> None: ...

    def deliver_local(self, msg: dict[str, Any]) -> None: ...

    def leave_ring(self, reason: str) -> None: ...

    def on_repaired(self, dead: list[str]) -> None: ...

    def on_neighbours_changed(self) -> None: ...

    async def on_tcp_message(self, msg: dict[str, Any], peer: str, conn: Connection | None) -> None: ...


class Ring:
    """The neighbour state of this server and the protocols that change it.

    `ready` is cleared while this server's own JOIN or RING_REPAIR is in flight.
    Ring messages from other connections wait for it, so they are applied to
    the new neighbour state. Example: the first heartbeat of our new left can
    arrive before the JOIN_ACK that tells us who our left is.
    """

    def __init__(self, uuid: str, cluster: str, timings: Timings, events: EventLog,
                 discovery: Discovery, owner: RingOwner) -> None:
        self.uuid = uuid
        self.cluster = cluster
        self.timings = timings
        self.events = events
        self.discovery = discovery
        self.owner = owner
        self.port = 0  # TCP listening port, set when the server has started
        self.my_host: str | None = None  # our address as seen by others, once learned
        self.state = DISCOVERING
        self.left: NodeInfo | None = None
        self.right: NodeInfo | None = None
        self.left2: NodeInfo | None = None
        self.last_hb = 0.0  # when the last heartbeat from left arrived (loop time)
        self.suspected = False  # the previous check already saw a heartbeat timeout
        self.link: Link | None = None  # persistent link to right
        self.ready = asyncio.Event()
        self.ready.set()

    @property
    def in_ring(self) -> bool:
        return self.state == IN_RING

    def me(self) -> NodeInfo:
        return NodeInfo(self.uuid, self.my_host, self.port)

    def is_me(self, node: NodeInfo | None) -> bool:
        return node is not None and node.uuid == self.uuid

    def msg(self, type_: str, **fields: Any) -> dict[str, Any]:
        """A server message with type, cluster and sender."""
        return {"type": type_, "cluster": self.cluster, "from": self.uuid, **fields}

    # ------------------------------------------------------ neighbour pointers

    def _set_left(self, node: NodeInfo) -> None:
        self.left, self.left2 = node, None  # left2 is unknown until the first heartbeat
        self.last_hb = asyncio.get_running_loop().time()
        self.suspected = False

    def _set_right(self, node: NodeInfo) -> None:
        """A new right gets a new link; the old link and its queue are discarded."""
        if self.link is not None:
            self.link.close()
            self.link = None
        self.right = node
        if not self.is_me(node):
            self.link = Link(node, self._on_link_message, self._on_link_connected,
                             retry_delay=self.timings.hb_interval / 2,
                             connect_timeout=self.timings.request_timeout)

    def _emit_neighbours(self) -> None:
        """Called after every change of left or right."""
        assert self.left is not None and self.right is not None
        self.events.emit("neighbours", left=self.left.uuid, right=self.right.uuid)
        self.owner.on_neighbours_changed()

    def _on_link_connected(self, own_host: str) -> None:
        self.my_host = own_host  # the address our right neighbour sees

    async def _on_link_message(self, msg: dict[str, Any], peer: str) -> None:
        await self.owner.on_tcp_message(msg, peer, None)  # replies of our right neighbour

    def send(self, msg: dict[str, Any]) -> None:
        """Send a ring message to the right neighbour; in a ring of one it is delivered
        locally, without network (spec §3)."""
        if self.is_me(self.right):
            asyncio.get_running_loop().call_soon(self.owner.deliver_local, msg)
        elif self.link is not None:
            self.link.send(msg)

    # -------------------------------------------------------- found and join

    def found(self) -> None:
        """Found a one-node ring: left = right = me (spec §5.1 step 5)."""
        self.state = IN_RING
        self._set_left(self.me())
        self._set_right(self.me())
        self.events.emit("ring_founded")

    async def join(self, target: NodeInfo) -> dict[str, Any] | None:
        """Ask `target` to insert us as its right (spec §5.2). Returns the JOIN_ACK or None."""
        self.ready.clear()
        try:
            join = self.msg("JOIN", node=self.me().to_dict())
            reply = await request(target, join, self.timings.request_timeout)
            if reply is None or reply.get("type") != "JOIN_ACK":
                return None
            observe_hosts(reply, target.host)
            self.my_host = reply["your_host"]
            left, right = NodeInfo.from_dict(reply["left"]), NodeInfo.from_dict(reply["right"])
            self.state = IN_RING
            self._set_left(left)
            self._set_right(right)
            # First message on the new link, so our right learns its new left
            # before our first heartbeat arrives (FIFO).
            self.send(self.msg("SET_LEFT", node=self.me().to_dict()))
            self.events.emit("joined_ring", left=left.uuid, right=right.uuid)
            self._emit_neighbours()
            return reply
        finally:
            self.ready.set()

    def on_join(self, msg: dict[str, Any], peer: str) -> dict[str, Any]:
        """Insert the joiner N between us (P) and our right R (spec §5.2 steps 1-3).

        The handler does not await, so asyncio runs it without interruption:
        joins are handled one at a time.
        """
        joiner = NodeInfo.from_dict(msg["node"])
        if not self.in_ring or not self.ready.is_set():
            return self.msg("JOIN_REJECT", reason="not in the ring")
        assert self.left is not None and self.right is not None
        if joiner.uuid in (self.left.uuid, self.right.uuid):
            # It left the ring but we still see it as a neighbour; the ring repairs first.
            return self.msg("JOIN_REJECT", reason="stale neighbour")
        old_right = self.right
        self._set_right(joiner)
        if self.is_me(old_right):  # one-node ring: the joiner is also our left
            self._set_left(joiner)
        self._emit_neighbours()
        leader = self.owner.leader_info()
        return self.msg("JOIN_ACK", left=self.me().to_dict(), right=old_right.to_dict(),
                        leader=leader.to_dict() if leader else None, your_host=peer)

    def on_set_left(self, msg: dict[str, Any]) -> None:
        """A joiner was inserted before us and announces itself as our new left."""
        node = NodeInfo.from_dict(msg["node"])
        if not self.in_ring or (self.left is not None and self.left.uuid == node.uuid):
            return
        self._set_left(node)
        self._emit_neighbours()

    def reset(self) -> None:
        """Forget all neighbour state, before joining again (spec §5.5)."""
        if self.link is not None:
            self.link.close()
            self.link = None
        self.state = DISCOVERING
        self.left = self.right = self.left2 = None
        self.suspected = False

    # ------------------------------------------------------------- heartbeats

    async def heartbeat_loop(self) -> None:
        """Every hb_interval send HEARTBEAT{node, left, leader} to the right (spec §5.3)."""
        while True:
            if self.in_ring and self.right is not None and not self.is_me(self.right):
                assert self.left is not None
                leader = self.owner.leader_info()
                self.send(self.msg("HEARTBEAT", node=self.me().to_dict(), left=self.left.to_dict(),
                                   leader=leader.to_dict() if leader else None))
            await asyncio.sleep(self.timings.hb_interval)

    def on_heartbeat(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        """Accept a heartbeat only from our left; otherwise answer NOT_YOUR_RIGHT."""
        if not self.in_ring or self.left is None or msg["from"] != self.left.uuid:
            return self.msg("NOT_YOUR_RIGHT")
        self.last_hb = asyncio.get_running_loop().time()
        self.left2 = NodeInfo.from_dict(msg["left"]) if msg.get("left") else None
        self.owner.adopt_leader(NodeInfo.from_dict(msg["leader"]) if msg.get("leader") else None)
        return None

    def on_not_your_right(self, msg: dict[str, Any]) -> None:
        """Our right does not accept us as its left: we were excluded from the ring."""
        if self.in_ring and self.right is not None and msg["from"] == self.right.uuid:
            self.owner.leave_ring("not_your_right")

    # ------------------------------------------------ failure detection (§5.3)

    async def check_left(self) -> None:
        """Called every hb_interval / 2: suspect the left after hb_timeout without heartbeat.

        The timeout must be seen by two consecutive checks. After this process
        was suspended, heartbeats may still wait in the socket buffer; they are
        read before the second check.
        """
        if not self.in_ring or self.left is None or self.is_me(self.left):
            self.suspected = False
            return
        if asyncio.get_running_loop().time() - self.last_hb <= self.timings.hb_timeout:
            self.suspected = False
            return
        if not self.suspected:
            self.suspected = True
            return
        await self.repair()

    # ------------------------------------------------------ ring repair (§5.4)

    async def repair(self) -> None:
        """We are the detector D: close the ring around our crashed left X."""
        assert self.left is not None
        dead = [self.left.uuid]
        self.events.emit("heartbeat_timeout", left=self.left.uuid)
        self.ready.clear()
        try:
            new_left = await self._find_new_left(dead)
            if new_left is None:
                # Nobody accepts us: either we were excluded ourselves, or everybody
                # else is gone. Discovery finds the ring again or founds a new one.
                self.owner.leave_ring("repair_failed")
                return
            self._set_left(new_left)
            if self.is_me(new_left):
                self._set_right(new_left)  # we are alone: a ring of one
            self.events.emit("ring_repaired", left=new_left.uuid, dead=dead)
        finally:
            self.ready.set()
        self.owner.on_repaired(dead)  # first take over the games of the dead (§7.3) ...
        self._emit_neighbours()  # ... then drop the backups that are stale now

    async def _find_new_left(self, dead: list[str]) -> NodeInfo | None:
        """The live server L2 that accepts us as its right. Adds unreachable servers to `dead`."""
        candidate = self.left2
        if self.is_me(candidate):  # X's left is ourselves: the ring had two members
            return candidate
        if candidate is not None:
            reply = await self._request_repair(candidate, dead)
            if reply is not None and reply.get("type") == "REPAIR_ACK":
                return candidate
            if reply is None:
                dead.append(candidate.uuid)  # unreachable: crashed as well
        # Fallback: ask by broadcast who has one of the dead servers as its right.
        probe = self.msg("REPAIR_PROBE", dead=dead)
        answers = await self.discovery.collect(probe, "REPAIR_HERE", PROBE_ROUNDS, PROBE_INTERVAL,
                                               first_only=True)
        for answer, _ in answers:
            candidate = NodeInfo.from_dict(answer["node"])
            reply = await self._request_repair(candidate, dead)
            if reply is not None and reply.get("type") == "REPAIR_ACK":
                return candidate
        return None

    async def _request_repair(self, target: NodeInfo, dead: list[str]) -> dict[str, Any] | None:
        repair = self.msg("RING_REPAIR", node=self.me().to_dict(), dead=dead)
        return await request(target, repair, self.timings.request_timeout)

    def on_ring_repair(self, msg: dict[str, Any]) -> dict[str, Any]:
        """We are L2: accept the requester as our right if our right is dead or already it."""
        requester = NodeInfo.from_dict(msg["node"])
        right = self.right
        if self.in_ring and self.ready.is_set() and right is not None \
                and (right.uuid in msg["dead"] or right.uuid == requester.uuid):
            if right.uuid != requester.uuid:
                self._set_right(requester)
                self._emit_neighbours()
            return self.msg("REPAIR_ACK")
        return self.msg("REPAIR_NACK", right=right.to_dict() if right else None)

    def on_repair_probe(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        """Answer REPAIR_HERE if our right is one of the dead servers."""
        right = self.right
        if self.in_ring and self.ready.is_set() and right is not None and not self.is_me(right) \
                and right.uuid in msg["dead"]:
            return self.msg("REPAIR_HERE", node=self.me().to_dict())
        return None
