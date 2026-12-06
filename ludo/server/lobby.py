"""Lobby and game assignment (spec §6).

The leader collects the clients in a lobby. The lobby closes when it is full
(`game_size`) or `lobby_timeout` after its first player; empty seats get
server-side bots. The game is then placed on a free server: the leader itself
if it hosts no game, otherwise the first free server along the ring.

Concept (lecture 12): the offer travels around the ring like every ring
message, from left to right, so no server needs a list of the others. The
server that accepts sends GAME_ACCEPTED on around the ring until it reaches
the leader (the `origin`). An offer that comes back to the origin found no
free server. Assumption: ring messages are delivered in FIFO order to the
right; a message can be lost when a neighbour crashes, hence the offer
timeout and retry with a new game_id. A server announces a game it accepted
(GAME_ACCEPTED, or GAME_ASSIGNED on the leader) only after its right has
acknowledged the backup of version 0, so an announced game survives the
crash or exclusion of its GM.

The lobby is not replicated: if the leader crashes, its clients find the new
leader by broadcast and say HELLO again. They notice the crash because the
leader repeats LOBBY_STATUS every client_timeout / 3 (keepalive); a client
that hears nothing for client_timeout looks for the leader again.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from ludo.config import Timings
from ludo.game.rules import COLORS
from ludo.log import EventLog
from ludo.net import Connection
from ludo.protocol import NodeInfo
from ludo.server.gamemaster import GameMaster
from ludo.server.ring import Ring

log = logging.getLogger("ludo.lobby")

SEEN_KEEP = 256  # how many forwarded offers a server remembers


@dataclass(eq=False)
class Lobby:
    seats: list[tuple[str, Connection]] = field(default_factory=list)  # (name, client connection)
    full: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None
    status: str = "waiting"  # the last LOBBY_STATUS, repeated as keepalive


class Lobbies:
    """The leader's lobbies, and the offer protocol that every server takes part in."""

    def __init__(self, ring: Ring, gm: GameMaster, events: EventLog, timings: Timings,
                 game_size: int, is_leader: Callable[[], bool]) -> None:
        self.ring = ring
        self.gm = gm
        self.events = events
        self.timings = timings
        self.game_size = game_size
        self.is_leader = is_leader
        self.open: Lobby | None = None  # the lobby new clients join
        self.lobbies: set[Lobby] = set()  # all lobbies not yet placed, the open one included
        self.placing: dict[str, asyncio.Future[NodeInfo | None]] = {}  # game_id -> GM or None (returned)
        self.seen: deque[tuple[str, str]] = deque(maxlen=SEEN_KEEP)
        self.accepting: set[asyncio.Task[None]] = set()  # offers accepted, version 0 not yet replicated

    # ----------------------------------------------------------- leader

    def on_hello(self, msg: dict[str, Any], conn: Connection) -> None:
        """HELLO{name}: add the client to the open lobby (spec §6 step 2)."""
        if not self.is_leader():
            conn.send(self._msg("ERROR", error="not the leader"))
            conn.close()
            return
        lobby = self.open
        if lobby is None:
            lobby = self.open = Lobby()
            self.lobbies.add(lobby)
            lobby.task = asyncio.create_task(self._run(lobby))
            lobby.task.add_done_callback(_log_failure)
        seat = (str(msg.get("name") or "player"), conn)
        lobby.seats.append(seat)
        conn.on_close.append(lambda c: self._left(lobby, seat))
        self.events.emit("lobby_player", name=seat[0], players=len(lobby.seats))
        self._status(lobby, "waiting")
        if len(lobby.seats) >= self.game_size:
            self.open = None
            lobby.full.set()

    def _left(self, lobby: Lobby, seat: tuple[str, Connection]) -> None:
        """A client left the open lobby before it closed."""
        if lobby is not self.open:
            return  # closed already: the seat stays, a bot plays for the absent player
        lobby.seats.remove(seat)
        if lobby.seats:
            self._status(lobby, "waiting")
        else:
            self.open = None
            self.lobbies.discard(lobby)
            if lobby.task is not None:
                lobby.task.cancel()

    async def _run(self, lobby: Lobby) -> None:
        try:
            await asyncio.wait_for(lobby.full.wait(), self.timings.lobby_timeout)
        except TimeoutError:
            pass
        if self.open is lobby:
            self.open = None
        try:
            await self._place(lobby, self._players(lobby))
        finally:
            self.lobbies.discard(lobby)

    def _players(self, lobby: Lobby) -> list[dict[str, Any]]:
        """Seats in lobby order, then bots; colors in seat order, a secret token per human."""
        players = []
        for i in range(self.game_size):
            human = i < len(lobby.seats)
            players.append({"player_id": i, "name": lobby.seats[i][0] if human else f"Bot {i + 1}",
                            "color": COLORS[i], "human": human,
                            "token": secrets.token_hex(8) if human else None})
        return players

    async def _place(self, lobby: Lobby, players: list[dict[str, Any]]) -> None:
        """Find a GM for the game: ourselves if we are free, else along the ring (spec §6 steps 4-6)."""
        loop = asyncio.get_running_loop()
        while True:
            game_id = uuid.uuid4().hex[:8]
            if self.gm.free:
                if await self.gm.create(game_id, players):  # version 0 is replicated
                    self.events.emit("game_accepted", game_id=game_id, origin=self.ring.uuid)
                    self._assign(lobby, game_id, players, self.ring.me())
                    return
                continue  # dropped: we left the ring, and close() cancels this task
            reply: asyncio.Future[NodeInfo | None] = loop.create_future()
            self.placing[game_id] = reply
            self.ring.send(self.ring.msg("LOBBY_OFFER", game_id=game_id, players=players, origin=self.ring.uuid))
            self.events.emit("offer_sent", game_id=game_id)
            try:
                gm = await asyncio.wait_for(reply, self.timings.offer_timeout)
            except TimeoutError:
                continue  # offer or acceptance lost: try again with a new game_id
            finally:
                del self.placing[game_id]
            if gm is not None:
                self._assign(lobby, game_id, players, gm)
                return
            self._status(lobby, "waiting_for_server")  # the offer came back: no server is free
            await asyncio.sleep(self.timings.offer_timeout)

    def _assign(self, lobby: Lobby, game_id: str, players: list[dict[str, Any]], gm: NodeInfo) -> None:
        """GAME_ASSIGNED to every lobby client, then close the lobby connections (spec §6 step 5)."""
        self.events.emit("game_assigned", game_id=game_id, gm=gm.uuid)
        for (_, conn), player in zip(lobby.seats, players, strict=False):
            conn.send(self._msg("GAME_ASSIGNED", game_id=game_id, player_id=player["player_id"],
                                color=player["color"], token=player["token"], gm=gm.to_dict()))
            conn.close()

    def _status(self, lobby: Lobby, status: str) -> None:
        lobby.status = status
        msg = self._msg("LOBBY_STATUS", status=status, players=[name for name, _ in lobby.seats])
        for _, conn in lobby.seats:
            conn.send(msg)

    async def keepalive_loop(self) -> None:
        """Repeat LOBBY_STATUS every client_timeout / 3, so lobby clients notice a dead leader."""
        while True:
            await asyncio.sleep(self.timings.client_timeout / 3)
            for lobby in list(self.lobbies):
                self._status(lobby, lobby.status)

    def close(self) -> None:
        """We left the ring: give up all lobbies; their clients find the new leader."""
        for lobby in list(self.lobbies):
            if lobby.task is not None:
                lobby.task.cancel()
            for _, conn in lobby.seats:
                conn.close()
        self.lobbies.clear()
        self.open = None

    # ----------------------------------------------- every server (ring)

    def on_lobby_offer(self, msg: dict[str, Any]) -> None:
        """Accept the offer if we host no game, otherwise pass it on to the right."""
        game_id, origin = msg["game_id"], msg["origin"]
        if origin == self.ring.uuid:
            self._resolve(game_id, None)  # back at the leader: no server is free
            return
        if not self._first_time("LOBBY_OFFER", game_id):
            return
        if self.gm.free:
            task = asyncio.create_task(self._accept(game_id, msg["players"], origin))
            self.accepting.add(task)
            task.add_done_callback(self.accepting.discard)
            task.add_done_callback(_log_failure)
        else:
            self.ring.send(self.ring.msg("LOBBY_OFFER", game_id=game_id, players=msg["players"], origin=origin))

    async def _accept(self, game_id: str, players: list[dict[str, Any]], origin: str) -> None:
        """Host the offered game; announce it only once version 0 is replicated (spec §6 step 4)."""
        if not await self.gm.create(game_id, players):
            return  # we left the ring first: nothing was announced, the leader's retry covers it
        self.events.emit("game_accepted", game_id=game_id, origin=origin)
        self._first_time("GAME_ACCEPTED", game_id)
        self.ring.send(self.ring.msg("GAME_ACCEPTED", game_id=game_id, gm=self.ring.me().to_dict(),
                                     origin=origin))

    def on_game_accepted(self, msg: dict[str, Any]) -> None:
        """Pass GAME_ACCEPTED on to the right until it reaches the leader that made the offer."""
        game_id, origin = msg["game_id"], msg["origin"]
        if origin == self.ring.uuid:
            self._resolve(game_id, NodeInfo.from_dict(msg["gm"]))
        elif self._first_time("GAME_ACCEPTED", game_id):
            self.ring.send(self.ring.msg("GAME_ACCEPTED", game_id=game_id, gm=msg["gm"], origin=origin))

    def _first_time(self, kind: str, game_id: str) -> bool:
        """An offer or acceptance passes every server at most once on its way to the origin.
        If it comes by a second time, the origin has left the ring: drop it."""
        key = (kind, game_id)
        if key in self.seen:
            log.info("dropping %s %s: its origin is gone", kind, game_id)
            return False
        self.seen.append(key)
        return True

    def _resolve(self, game_id: str, gm: NodeInfo | None) -> None:
        reply = self.placing.get(game_id)
        if reply is not None and not reply.done():
            reply.set_result(gm)

    def _msg(self, type_: str, **fields: Any) -> dict[str, Any]:
        return {"type": type_, "cluster": self.ring.cluster, **fields}


def _log_failure(task: asyncio.Task[None]) -> None:
    if not task.cancelled() and task.exception() is not None:
        log.error("lobby task failed", exc_info=task.exception())
