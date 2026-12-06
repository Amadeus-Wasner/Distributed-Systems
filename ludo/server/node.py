"""A server process (spec §2). Every server runs this identical code.

The Node owns the parts of one server and connects them:
- discovery.py: UDP broadcast discovery of other servers (R-1),
- ring.py: ring membership: join, heartbeats, failure detection and ring
  repair (R-2), leaving and rejoining after a wrong suspicion,
- election.py: the LCR leader election (R-3), a pure state machine; the node
  feeds it the ELECTION/LEADER messages and restarts it on timeout,
- lobby.py: the leader's lobby and the game offer along the ring,
- gamemaster.py: the games hosted by this server and their clients,
- backup.py: the backups of the games of our left neighbour.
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
from ludo.net import Connection
from ludo.protocol import MAX_LINE, NodeInfo, ProtocolError, observe_hosts, read_message
from ludo.server.backup import BackupStore
from ludo.discovery import Address, Discovery
from ludo.server.discovery import Here, decide
from ludo.server.election import LcrElection, Message
from ludo.server.gamemaster import GameMaster
from ludo.server.lobby import Lobbies
from ludo.server.ring import Ring

log = logging.getLogger("ludo.node")

CLIENT_MESSAGES = ("JOIN_GAME", "ROLL", "MOVE")


class Node:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.timings = config.timings
        self.uuid = config.uuid or uuid.uuid4().hex
        self.events = EventLog(self.uuid, config.events)
        self.leader: NodeInfo | None = None
        self.election = LcrElection(self.uuid)
        self.election_deadline: float | None = None  # restart if no LEADER by then
        self.discovery = Discovery(
            config.cluster, self.uuid, config.discovery_port, config.broadcast,
            listen=True, on_datagram=self.on_datagram)
        self.ring = Ring(self.uuid, config.cluster, self.timings, self.events, self.discovery, owner=self)
        self.gm = GameMaster(self.ring, self.events, self.timings)
        self.backups = BackupStore()
        self.lobbies = Lobbies(self.ring, self.gm, self.events, self.timings, config.game_size, self.is_leader)
        self._tasks: set[asyncio.Task[Any]] = set()

    # ----------------------------------------------------------------- lifecycle

    async def run(self) -> None:
        server = await asyncio.start_server(self._serve, "0.0.0.0", self.config.port, limit=MAX_LINE)
        self.ring.port = server.sockets[0].getsockname()[1]
        await self.discovery.start()
        self.events.emit("started", port=self.ring.port)
        self._spawn(self.enter_ring())
        try:
            async with server:  # runs until cancelled (Ctrl-C)
                await asyncio.gather(self.ring.heartbeat_loop(), self._tick_loop(), self.gm.ping_loop(),
                                     self.lobbies.keepalive_loop())
        finally:
            self.discovery.close()

    def _spawn(self, coro: Coroutine[Any, Any, Any]) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)

    async def _tick_loop(self) -> None:
        """Periodic checks, every hb_interval / 2."""
        while True:
            await asyncio.sleep(self.timings.hb_interval / 2)
            await self.ring.check_left()
            self._check_election_timeout()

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
                    self.start_election("join")
                    return
            elif action == "wait":
                await asyncio.sleep(1.0)  # a discovering server with a higher UUID founds the ring
            else:
                self.ring.found()
                self.start_election("founded")  # in a ring of one this elects us at once
                return

    def on_datagram(self, msg: dict[str, Any], addr: Address) -> None:
        kind = msg["type"]
        if kind == "DISCOVER":
            self._on_discover(msg, addr)
        elif kind == "REPAIR_PROBE":
            answer = self.ring.on_repair_probe(msg)
            if answer is not None:
                self.discovery.send(answer, addr)
        elif kind == "STATUS_REQUEST":
            self.discovery.send(self.status(), addr)
        elif kind == "FIND_GAME":  # a client looks for the GM of its game (spec §7.3)
            version = self.gm.confirmed_version(msg["game_id"])
            if version is not None:
                self.discovery.send(self.ring.msg("GAME_HERE", game_id=msg["game_id"], port=self.ring.port,
                                                  version=version), addr)

    def _on_discover(self, msg: dict[str, Any], addr: Address) -> None:
        """Every server answers servers; only the leader answers clients."""
        is_leader = self.is_leader()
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
            participant=self.election.participant, games=sorted(self.gm.games), backups=sorted(self.backups.backups))

    # ------------------------------------------------------------------ leader

    def set_leader(self, leader: NodeInfo) -> None:
        if self.leader is None or self.leader.uuid != leader.uuid:
            self.events.emit("leader_elected", leader=leader.uuid)
        self.leader = leader

    def leader_info(self) -> NodeInfo | None:
        return self.leader

    def is_leader(self) -> bool:
        return self.ring.in_ring and self.leader is not None and self.leader.uuid == self.uuid

    def adopt_leader(self, leader: NodeInfo | None) -> None:
        """Leader announced in a heartbeat: adopted only if we have none and no
        election is running (spec §5.3)."""
        if self.leader is None and leader is not None and not self.election.participant:
            self.set_leader(leader)

    # ------------------------------------------------- leaving and repair (§5.4)

    def leave_ring(self, reason: str) -> None:
        """We were excluded from the ring (a "zombie", spec §5.5): drop all ring
        state and join again through discovery."""
        if not self.ring.in_ring:
            return
        self.ring.reset()
        self.gm.drop_all()
        self.gm.backup_holder = None
        self.backups.clear()
        self.lobbies.close()
        self.leader = None
        self.election = LcrElection(self.uuid)
        self.election_deadline = None
        self.events.emit("rejoin", reason=reason)
        self._spawn(self.enter_ring())

    def on_repaired(self, dead: list[str]) -> None:
        """After a repair: take over the games of the dead servers whose backups we hold, and
        if the leader crashed, elect a new one (the ring is intact again)."""
        for backup in self.backups.take(dead):
            self.gm.take_over(backup)
        if self.leader is not None and self.leader.uuid in dead:
            self.start_election("leader_failed")

    def on_neighbours_changed(self) -> None:
        """Re-replicate to a new right; drop backups that are not from our left (spec §7.2)."""
        self.gm.on_right_changed()
        if self.ring.left is not None:
            self.backups.retain(self.ring.left.uuid)

    # --------------------------------------------------------- backups (§7.2)

    def on_state_backup(self, msg: dict[str, Any]) -> dict[str, Any]:
        """Store a snapshot, but only from our current left (spec §5.5)."""
        left = self.ring.left
        if not self.ring.in_ring or left is None or msg["from"] != left.uuid:
            return self.ring.msg("BACKUP_NACK", game_id=msg["game_id"], reason="not your right")
        version = self.backups.store(msg["game_id"], msg["from"], int(msg["version"]), msg["snapshot"])
        self.events.emit("backup_stored", game_id=msg["game_id"], version=version, gm=msg["from"])
        return self.ring.msg("BACKUP_ACK", game_id=msg["game_id"], version=version)

    # ---------------------------------------------------------- election (§5.6)

    def start_election(self, reason: str) -> None:
        """Triggers: founding a ring, joining it, the leader failed, election timeout."""
        self.events.emit("election_started", reason=reason)
        self._send_lcr(self.election.start(), leader_node=None)
        self.election_deadline = asyncio.get_running_loop().time() + self.timings.election_timeout

    def on_lcr_message(self, msg: dict[str, Any]) -> None:
        """ELECTION or LEADER from our left, or from ourselves in a ring of one."""
        if not self.ring.in_ring:
            return
        if msg["type"] == "ELECTION":
            out = self.election.on_election(msg["uid"])
        else:
            out = self.election.on_leader(msg["uid"])
        if not self.election.participant and self.election.leader is not None:  # election ended
            winner = self.election.leader
            self.set_leader(self.ring.me() if winner == self.uuid else NodeInfo.from_dict(msg["node"]))
        self._send_lcr(out, leader_node=msg.get("node"))

    def deliver_local(self, msg: dict[str, Any]) -> None:
        """A ring message to ourselves (ring of one), handled like one from the left."""
        self._spawn(self._dispatch(msg, "local", None))

    def _send_lcr(self, out: list[Message], leader_node: dict[str, Any] | None) -> None:
        for kind, uid in out:
            if kind == "ELECTION":
                self.ring.send(self.ring.msg("ELECTION", uid=uid))
            else:  # LEADER carries the leader's NodeInfo
                node = self.ring.me().to_dict() if uid == self.uuid else leader_node
                self.ring.send(self.ring.msg("LEADER", uid=uid, node=node))
        if not self.election.participant:
            self.election_deadline = None
        elif self.election_deadline is None:
            self.election_deadline = asyncio.get_running_loop().time() + self.timings.election_timeout

    def _check_election_timeout(self) -> None:
        """No LEADER within election_timeout (a crash or join during the election): start again."""
        deadline = self.election_deadline
        expired = deadline is not None and asyncio.get_running_loop().time() > deadline
        if self.ring.in_ring and self.election.participant and expired:
            self.start_election("timeout")

    # --------------------------------------------------------------------- TCP

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """One incoming connection: its messages are handled one after the other (FIFO)."""
        conn = Connection(writer)
        loop = asyncio.get_running_loop()
        try:
            while (msg := await read_message(reader)) is not None:
                conn.last_seen = loop.time()
                await self.on_tcp_message(msg, conn.peer, conn)
        except (OSError, ProtocolError) as exc:
            log.debug("connection from %s closed: %r", conn.peer, exc)
        finally:
            conn.close()

    async def on_tcp_message(self, msg: dict[str, Any], peer: str, conn: Connection | None) -> None:
        """A message from an incoming connection, or (conn None) a reply on our link to the right."""
        if msg.get("cluster") != self.config.cluster:
            return
        observe_hosts(msg, peer)
        try:
            await self._dispatch(msg, peer, conn)
        except (KeyError, TypeError, ValueError) as exc:
            log.warning("bad %s message from %s: %r", msg.get("type"), peer, exc)

    async def _dispatch(self, msg: dict[str, Any], peer: str, conn: Connection | None) -> None:
        kind = msg["type"]
        # Requests on short-lived connections are answered at once from the current state.
        if kind == "JOIN":
            self._answer(conn, self.ring.on_join(msg, peer))
            return
        if kind == "RING_REPAIR":
            self._answer(conn, self.ring.on_ring_repair(msg))
            return
        # Client messages (spec §6, §7.1); PONG only updates conn.last_seen.
        if conn is not None and kind == "HELLO":
            self.lobbies.on_hello(msg, conn)
            return
        if conn is not None and kind in CLIENT_MESSAGES:
            self.gm.on_client_message(msg, conn)
            return
        if kind == "PONG":
            return
        # Ring messages wait while our own JOIN or RING_REPAIR is in flight (see Ring.ready).
        await self.ring.ready.wait()
        if kind == "SET_LEFT":
            self.ring.on_set_left(msg)
        elif kind == "HEARTBEAT":
            self._answer(conn, self.ring.on_heartbeat(msg))
        elif kind == "NOT_YOUR_RIGHT":
            self.ring.on_not_your_right(msg)
        elif kind in ("ELECTION", "LEADER"):
            self.on_lcr_message(msg)
        elif kind == "LOBBY_OFFER":
            self.lobbies.on_lobby_offer(msg)
        elif kind == "GAME_ACCEPTED":
            self.lobbies.on_game_accepted(msg)
        elif kind == "STATE_BACKUP":
            self._answer(conn, self.on_state_backup(msg))
        elif kind == "BACKUP_ACK":
            self.gm.on_backup_ack(msg)
        elif kind == "BACKUP_NACK":
            log.info("backup of %s refused by %s: %s", msg.get("game_id"), msg["from"][:8], msg.get("reason"))
        elif kind == "GAME_ENDED":
            self.backups.drop(msg["game_id"], msg["from"])
        else:
            log.debug("ignoring %s from %s", kind, peer)

    @staticmethod
    def _answer(conn: Connection | None, msg: dict[str, Any] | None) -> None:
        if conn is not None and msg is not None:
            conn.send(msg)
