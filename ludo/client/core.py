"""Client core (spec §9): everything a player program needs, without terminal I/O.

The client finds the leader by UDP broadcast (R-1, lecture 04), says HELLO in
its lobby, waits for GAME_ASSIGNED and then plays against the game master of
its game over TCP. The terminal client and the web adapter only read `events`
and call `roll()` and `move()`.

Concept (lecture 05/06): at-most-once requests. Every operation gets a new
sequence number `seq`; the GM executes each `seq` at most once. If the
connection to the GM breaks or stays silent for `client_timeout`, the client
finds the (possibly new) GM of its game by broadcast (FIND_GAME), joins again
with its token and re-sends its unconfirmed operation with the same `seq`
(spec §7.3).

The assignment (game_id, token, ...) can be saved to a token file; with
`rejoin` the client skips the lobby and joins its game again from that file.
If no server answers FIND_GAME for `find_timeout` (default
max(30 s, 3 * client_timeout)), the game is over or lost: the client publishes
an "error" event and `run()` raises `GameNotFound`.

Events on the `events` queue, as (kind, message): "lobby" (LOBBY_STATUS),
"assigned" (the assignment), "state" (STATE), "result" (RESULT), "error"
(ERROR), "reconnecting" (looking for the GM).
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from ludo.game import rules
from ludo.game.bot import choose_move
from ludo.protocol import MAX_LINE, ProtocolError, encode, read_message
from ludo.discovery import Discovery

Address = tuple[str, int]
Event = tuple[str, dict[str, Any]]

GAME_NOT_FOUND = "game not found (finished or lost)"


class GameNotFound(Exception):
    """No server answered FIND_GAME for the game within `find_timeout`."""


class ClientCore:
    def __init__(self, name: str, *, cluster: str = "ludo", discovery_port: int = 50555,
                 broadcast: Sequence[str] = (), client_timeout: float = 10.0,
                 token_file: str | Path | None = None, rejoin: bool = False,
                 find_timeout: float | None = None) -> None:
        self.name = name
        self.cluster = cluster
        self.client_timeout = client_timeout
        self.find_timeout = max(30.0, 3 * client_timeout) if find_timeout is None else find_timeout
        self.token_file = Path(token_file) if token_file else None
        self.rejoin = rejoin
        self.discovery = Discovery(cluster, "client-" + uuid.uuid4().hex, discovery_port, broadcast, listen=False)
        self.events: asyncio.Queue[Event] = asyncio.Queue()
        self.assignment: dict[str, Any] | None = None  # game_id, player_id, color, token, gm
        self.view: dict[str, Any] | None = None  # `state` of the latest STATE
        self.version = -1
        self.pending: dict[str, Any] | None = None  # the operation sent and not yet confirmed
        self._seq = 0
        self._writer: asyncio.StreamWriter | None = None
        self._changed = asyncio.Event()  # a new STATE or RESULT arrived (for autoplay)

    @property
    def player_id(self) -> int | None:
        return self.assignment["player_id"] if self.assignment else None

    # ------------------------------------------------------------ public API

    async def run(self) -> None:
        """Play one game: lobby, assignment, game. Returns when the game is over.

        Raises `GameNotFound` if the game cannot be found any more."""
        await self.discovery.start()
        try:
            if self.rejoin:
                if self.token_file is None:
                    raise ValueError("rejoin needs a token file")
                self.assignment = json.loads(self.token_file.read_text(encoding="utf-8"))
                self._publish("assigned", self.assignment)
            else:
                await self._lobby()
            await self._play()
        finally:
            self.discovery.close()

    def roll(self) -> bool:
        return self._operate("ROLL")

    def move(self, piece: int) -> bool:
        return self._operate("MOVE", piece=piece)

    def bot_action(self) -> bool:
        """If it is our turn and nothing is pending, roll or move as the bot would (`--bot`)."""
        if self.view is None or self.pending is not None:
            return False
        state = rules.from_dict(self.view)
        if state.phase == rules.FINISHED or state.turn != self.player_id:
            return False
        if state.phase == rules.AWAIT_ROLL:
            return self.roll()
        return self.move(choose_move(state))

    async def autoplay(self, delay: float) -> None:
        """Play our turns like the bot, `delay` seconds after every change (`--bot`)."""
        while True:
            await self._changed.wait()
            self._changed.clear()
            await asyncio.sleep(delay)
            self.bot_action()

    def _operate(self, kind: str, **fields: Any) -> bool:
        """Send an operation with the next seq; only one operation may be pending."""
        if self.assignment is None or self.pending is not None:
            return False
        self._seq += 1
        self.pending = self._msg(kind, game_id=self.assignment["game_id"], seq=self._seq, **fields)
        self._send(self.pending)
        return True

    # ----------------------------------------------------------------- lobby

    async def _lobby(self) -> None:
        """Find the leader and wait in its lobby for GAME_ASSIGNED (spec §6).

        The leader repeats LOBBY_STATUS every client_timeout / 3; after
        client_timeout without a message the leader is taken as dead."""
        while True:
            host, port = await self._find_leader()
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port, limit=MAX_LINE), self.client_timeout)
            except (OSError, TimeoutError):
                continue
            shown = None  # (status, players) of the last "lobby" event; keepalives repeat it
            try:
                writer.write(encode(self._msg("HELLO", name=self.name, human=True)))
                while True:
                    async with asyncio.timeout(self.client_timeout):
                        msg = await read_message(reader)
                    if msg is None:
                        break
                    if msg["type"] == "LOBBY_STATUS":
                        if (msg["status"], msg["players"]) != shown:
                            shown = (msg["status"], msg["players"])
                            self._publish("lobby", msg)
                    elif msg["type"] == "GAME_ASSIGNED":
                        self._assigned(msg, host)
                        return
                    elif msg["type"] == "ERROR":
                        self._publish("error", msg)
            except (OSError, TimeoutError, ProtocolError):
                pass
            finally:
                writer.close()
            # The leader crashed, is silent or is no longer the leader: find the leader again.

    async def _find_leader(self) -> Address:
        """Broadcast DISCOVER{role: client} every second until the leader answers."""
        request = self._msg("DISCOVER", role="client", **{"from": self.discovery.uuid})
        while True:
            replies = await self.discovery.collect(request, "HERE", rounds=1, interval=1.0, first_only=True)
            for msg, addr in replies:
                if msg.get("role") == "leader":
                    return addr[0], int(msg["port"])

    def _assigned(self, msg: dict[str, Any], leader_host: str) -> None:
        gm = dict(msg["gm"])
        gm["host"] = gm.get("host") or leader_host  # null host: the GM is the leader itself
        self.assignment = {"game_id": msg["game_id"], "player_id": msg["player_id"],
                           "color": msg["color"], "token": msg["token"], "gm": gm}
        if self.token_file is not None:
            self.token_file.write_text(json.dumps(self.assignment), encoding="utf-8")
        self._publish("assigned", self.assignment)

    # ------------------------------------------------------------------ game

    async def _play(self) -> None:
        """Play until the game is over, reconnecting through FIND_GAME when the GM is lost."""
        assert self.assignment is not None
        gm = self.assignment["gm"]
        # After a restart (rejoin) the game may have moved: look for its GM first.
        target: Address | None = None if self.rejoin else (gm["host"], gm["port"])
        while True:
            if target is None:
                self._publish("reconnecting", {"game_id": self.assignment["game_id"]})
                target = await self._find_game()
            if await self._session(target):
                return
            target = None

    async def _find_game(self) -> Address:
        """Broadcast FIND_GAME about every second; take the answer with the highest version.

        Gives up with `GameNotFound` after `find_timeout` without an answer."""
        assert self.assignment is not None
        game_id = self.assignment["game_id"]
        request = self._msg("FIND_GAME", game_id=game_id, **{"from": self.discovery.uuid})
        deadline = asyncio.get_running_loop().time() + self.find_timeout
        while asyncio.get_running_loop().time() < deadline:
            replies = await self.discovery.collect(request, "GAME_HERE", rounds=1, interval=0.5)
            found = [(int(msg["version"]), addr[0], int(msg["port"]))
                     for msg, addr in replies if msg.get("game_id") == game_id]
            if found:
                _, host, port = max(found)
                return host, port
            await asyncio.sleep(0.5)
        self._publish("error", {"game_id": game_id, "error": GAME_NOT_FOUND})
        raise GameNotFound(f"{GAME_NOT_FOUND}: {game_id}")

    async def _session(self, target: Address) -> bool:
        """One connection to a GM: JOIN_GAME, then play. True when the game is finished."""
        assert self.assignment is not None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(*target, limit=MAX_LINE), self.client_timeout)
        except (OSError, TimeoutError):
            return False
        self._writer = writer
        joined = False
        try:
            self._send(self._msg("JOIN_GAME", game_id=self.assignment["game_id"], token=self.assignment["token"]))
            while True:
                async with asyncio.timeout(self.client_timeout):  # the GM pings us regularly
                    msg = await read_message(reader)
                if msg is None:
                    return False
                if msg["type"] == "PING":
                    self._send(self._msg("PONG"))
                elif msg["type"] == "STATE":
                    self._on_state(msg)
                    if not joined:  # the answer to JOIN_GAME
                        joined = True
                        if self.pending is not None:
                            self._send(self.pending)  # unconfirmed: re-send with the same seq
                    if self.view is not None and self.view["phase"] == rules.FINISHED:
                        return True
                elif msg["type"] == "RESULT":
                    if self.pending is not None and msg.get("seq") == self.pending["seq"]:
                        self.pending = None
                    self._changed.set()
                    self._publish("result", msg)
                elif msg["type"] == "ERROR":
                    self._publish("error", msg)
                    if not joined:
                        return False  # e.g. the server does not host the game (any more)
        except (OSError, TimeoutError, ProtocolError):
            return False
        finally:
            self._writer = None
            writer.close()

    def _on_state(self, msg: dict[str, Any]) -> None:
        self.view, self.version = msg["state"], msg["version"]
        me = self.view["players"][self.player_id]
        self._seq = max(self._seq, me["last_seq"])  # continue after the last executed seq
        self._changed.set()
        self._publish("state", msg)

    # --------------------------------------------------------------- helpers

    def _send(self, msg: dict[str, Any]) -> None:
        if self._writer is not None:
            try:
                self._writer.write(encode(msg))
            except (OSError, RuntimeError):
                pass  # the connection is broken; the read loop notices it

    def _msg(self, type_: str, **fields: Any) -> dict[str, Any]:
        return {"type": type_, "cluster": self.cluster, **fields}

    def _publish(self, kind: str, msg: dict[str, Any]) -> None:
        self.events.put_nowait((kind, msg))
