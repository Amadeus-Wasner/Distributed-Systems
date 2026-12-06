"""A server process (spec §2). Every server runs this identical code.

The Node owns the parts of one server and connects them:
- discovery.py: UDP broadcast discovery of other servers (R-1),
- ring.py: ring membership: join and heartbeats.
It dispatches every incoming message to the part that is responsible for it.
"""

from __future__ import annotations

import asyncio
import logging
import random
import uuid
from collections.abc import Coroutine
from typing import Any

from ludo.config import Config
from ludo.log import EventLog
from ludo.protocol import MAX_LINE, NodeInfo, ProtocolError, encode, observe_hosts, read_message
from ludo.server.discovery import Address, Discovery, Here, decide
from ludo.server.ring import Reply, Ring

log = logging.getLogger("ludo.node")


class Node:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.timings = config.timings
        self.uuid = config.uuid or uuid.uuid4().hex
        self.events = EventLog(self.uuid, config.events)
        self.leader: NodeInfo | None = None
        self.discovery = Discovery(
            config.cluster, self.uuid, config.discovery_port, config.broadcast,
            listen=True, on_datagram=self.on_datagram)
        self.ring = Ring(self.uuid, config.cluster, self.timings, self.events, owner=self)
        self._tasks: set[asyncio.Task[Any]] = set()

    # ----------------------------------------------------------------- lifecycle

    async def run(self) -> None:
        server = await asyncio.start_server(self._serve, "0.0.0.0", self.config.port, limit=MAX_LINE)
        self.ring.port = server.sockets[0].getsockname()[1]
        await self.discovery.start()
        self.events.emit("started", port=self.ring.port)
        self._spawn(self.enter_ring())
        try:
            async with server:
                await self.ring.heartbeat_loop()  # runs until cancelled (Ctrl-C)
        finally:
            self.discovery.close()

    def _spawn(self, coro: Coroutine[Any, Any, Any]) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.error("task failed", exc_info=task.exception())

    # ------------------------------------------------------- discovery (§5.1)

    async def enter_ring(self) -> None:
        """Find the ring by broadcast and join it, or found a new one."""
        await asyncio.sleep(random.uniform(0, 0.3))
        while True:
            request = self.ring.msg("DISCOVER", role="server", port=self.ring.port)
            replies = await self.discovery.collect(
                request, "HERE", self.timings.discovery_rounds, self.timings.discovery_interval)
            latest = {msg["from"]: Here.from_message(msg, addr[0]) for msg, addr in replies}
            action, target = decide(list(latest.values()), self.uuid)
            if action == "join":
                assert target is not None
                ack = await self.ring.join(NodeInfo(target.uuid, target.host, target.port))
                if ack is not None:
                    if ack.get("leader"):
                        self.set_leader(NodeInfo.from_dict(ack["leader"]))
                    return
            elif action == "wait":
                await asyncio.sleep(1.0)  # a discovering server with a higher UUID founds the ring
            else:
                self.ring.found()
                self.set_leader(self.ring.me())
                return

    def on_datagram(self, msg: dict[str, Any], addr: Address) -> None:
        kind = msg["type"]
        if kind == "DISCOVER":
            self._on_discover(msg, addr)
        elif kind == "STATUS_REQUEST":
            self.discovery.send(self.status(), addr)

    def _on_discover(self, msg: dict[str, Any], addr: Address) -> None:
        """Every server answers servers; only the leader answers clients."""
        is_leader = self.ring.in_ring and self.leader is not None and self.leader.uuid == self.uuid
        if msg.get("role") == "client" and not is_leader:
            return
        here = self.ring.msg(
            "HERE", port=self.ring.port, state=self.ring.state,
            leader=self.leader.uuid if self.leader else None,
            role="leader" if is_leader else "server")
        self.discovery.send(here, addr)

    def status(self) -> dict[str, Any]:
        """STATUS for the debug monitor and the tests (spec §11). No algorithm uses it."""
        ring = self.ring

        def uid(info: NodeInfo | None) -> str | None:
            return info.uuid if info else None

        return ring.msg(
            "STATUS", uuid=self.uuid, state=ring.state, port=ring.port,
            left=uid(ring.left), right=uid(ring.right), left2=uid(ring.left2), leader=uid(self.leader),
            games=[], backups=[])

    # ------------------------------------------------------------------ leader

    def set_leader(self, leader: NodeInfo) -> None:
        if self.leader is None or self.leader.uuid != leader.uuid:
            self.events.emit("leader_elected", leader=leader.uuid)
        self.leader = leader

    def leader_info(self) -> NodeInfo | None:
        return self.leader

    def adopt_leader(self, leader: NodeInfo | None) -> None:
        """Leader announced in a heartbeat: adopted only if we have none (spec §5.3)."""
        if self.leader is None and leader is not None:
            self.set_leader(leader)

    # --------------------------------------------------------------------- TCP

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """One incoming connection: its messages are handled one after the other (FIFO)."""
        peer = writer.get_extra_info("peername")[0]

        def reply(msg: dict[str, Any]) -> None:
            writer.write(encode(msg))

        try:
            while (msg := await read_message(reader)) is not None:
                await self.on_tcp_message(msg, peer, reply)
        except (OSError, ProtocolError) as exc:
            log.debug("connection from %s closed: %r", peer, exc)
        finally:
            writer.close()

    async def on_tcp_message(self, msg: dict[str, Any], peer: str, reply: Reply | None) -> None:
        if msg.get("cluster") != self.config.cluster:
            return
        observe_hosts(msg, peer)
        try:
            await self._dispatch(msg, peer, reply)
        except (KeyError, TypeError, ValueError) as exc:
            log.warning("bad %s message from %s: %r", msg.get("type"), peer, exc)

    async def _dispatch(self, msg: dict[str, Any], peer: str, reply: Reply | None) -> None:
        kind = msg["type"]
        # Requests on short-lived connections are answered at once from the current state.
        if kind == "JOIN":
            self._answer(reply, self.ring.on_join(msg, peer))
            return
        # Ring messages wait while our own JOIN is in flight (see Ring.ready).
        await self.ring.ready.wait()
        if kind == "SET_LEFT":
            self.ring.on_set_left(msg)
        elif kind == "HEARTBEAT":
            self._answer(reply, self.ring.on_heartbeat(msg))
        else:
            log.debug("ignoring %s from %s", kind, peer)

    @staticmethod
    def _answer(reply: Reply | None, msg: dict[str, Any] | None) -> None:
        if reply is not None and msg is not None:
            reply(msg)
