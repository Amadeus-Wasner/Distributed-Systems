"""The game master (GM) of a game (spec §7.1).

Concept (lecture 13): the GM is the primary of a primary-backup scheme. It
holds the authoritative game state, executes the operations of the clients one
at a time and tells the clients the new state.

Concept (lecture 05/06): at-most-once semantics for requests. A client numbers
its operations (`seq`) and resends an unconfirmed one with the same number
after a reconnect. The GM remembers per player the last `seq` and its result:
a duplicate gets the stored result again and changes nothing.

Concept (lecture 13): passive replication. After every change the GM sends
the snapshot to its right neighbour (STATE_BACKUP) and tells the clients the
new state only after the BACKUP_ACK, so every state a client has seen survives
a crash of the GM: the backup holder takes the game over (`take_over`).

`Session` below is the pure part: rules state, players, sequence numbers and
the bot turns, without any I/O. It is unit-tested on its own. `GameMaster`
hosts the sessions of this server: one worker task per game executes the
client operations, the bot turns and the timers one after the other, so the
operations of one game never interleave (the per-game lock of spec §7.1).
Assumptions: clients fail by crashing or going silent; a human player without
a connected client is played by a bot until the client joins again with its
token.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from typing import Any

from ludo.config import Timings
from ludo.game import rules
from ludo.game.bot import choose_move
from ludo.game.rules import AWAIT_ROLL, FINISHED, GameState, RuleError
from ludo.log import EventLog
from ludo.net import Connection
from ludo.server.backup import Backup
from ludo.server.ring import Ring

log = logging.getLogger("ludo.gm")

ENDED_KEEP = 10.0  # a finished game stays on its GM for this many seconds (spec §7.1)

Dice = Callable[[], int]


@dataclass
class Player:
    player_id: int  # = seat index in the rules state
    name: str
    color: str
    human: bool  # False: a server-side bot fills the seat
    token: str | None = None  # secret of a human player, used to (re)join
    present: bool = False  # a client is connected for this player
    last_seq: int = 0  # at-most-once: the last executed operation
    last_result: dict[str, Any] | None = None

    def public(self) -> dict[str, Any]:
        """What every client may see (no token)."""
        return {"player_id": self.player_id, "name": self.name, "color": self.color,
                "human": self.human, "present": self.present, "last_seq": self.last_seq}

    def snapshot(self) -> dict[str, Any]:
        data = asdict(self)
        del data["present"]  # nobody is connected to a restored session
        return data


@dataclass
class Session:
    """State of one game on its GM. `version` grows by one with every change."""

    game_id: str
    players: list[Player]
    state: GameState
    version: int = 0
    last: dict[str, Any] | None = None  # the last action, so clients can show it

    @classmethod
    def new(cls, game_id: str, players: list[dict[str, Any]]) -> Session:
        seats = [Player(p["player_id"], p["name"], p["color"], p["human"], p.get("token")) for p in players]
        return cls(game_id, seats, rules.new_game(len(seats)))

    @classmethod
    def from_snapshot(cls, snapshot: dict[str, Any]) -> Session:
        return cls(
            snapshot["game_id"],
            [Player(**p) for p in snapshot["players"]],
            rules.from_dict(snapshot["state"]),
            snapshot["version"],
            snapshot["last"],
        )

    def snapshot(self) -> dict[str, Any]:
        """Everything a backup needs to continue the game (spec §7.2)."""
        return {"game_id": self.game_id, "version": self.version, "state": rules.to_dict(self.state),
                "players": [p.snapshot() for p in self.players], "last": self.last}

    def view(self) -> dict[str, Any]:
        """The `state` of a STATE message: rules state, players and the last action."""
        return {**rules.to_dict(self.state), "players": [p.public() for p in self.players], "last": self.last}

    @property
    def finished(self) -> bool:
        return self.state.phase == FINISHED

    def player_for_token(self, token: Any) -> Player | None:
        return next((p for p in self.players if p.human and p.token is not None and p.token == token), None)

    def bot_turn(self) -> bool:
        """The current seat is played by the GM: a server bot or an absent human."""
        player = self.players[self.state.turn]
        return not self.finished and (not player.human or not player.present)

    def operate(self, player: Player, kind: str, seq: int, piece: Any, dice: Dice) -> dict[str, Any] | None:
        """A client's ROLL or MOVE with at-most-once semantics.

        Returns the RESULT fields to send, or None if the operation is ignored
        (an old `seq`). A duplicate returns the stored result and changes
        nothing. A rejected operation changes nothing and is not remembered.
        """
        if seq == player.last_seq:
            return player.last_result
        if seq < player.last_seq:
            return None
        try:
            self._act(player.player_id, kind, piece, dice, seq)
        except RuleError as exc:
            return {"seq": seq, "ok": False, "error": str(exc)}
        player.last_seq, player.last_result = seq, {"seq": seq, "ok": True}
        return player.last_result

    def bot_step(self, dice: Dice) -> None:
        """Roll or move for the current player with the bot strategy (spec §7.1)."""
        if self.state.phase == AWAIT_ROLL:
            self._act(self.state.turn, "ROLL", None, dice, None)
        else:
            self._act(self.state.turn, "MOVE", choose_move(self.state), dice, None)

    def _act(self, seat: int, kind: str, piece: Any, dice: Dice, seq: int | None) -> None:
        if seat != self.state.turn:
            raise RuleError("not your turn")
        if kind == "ROLL":
            if self.state.phase != AWAIT_ROLL:
                raise RuleError(f"cannot roll in phase {self.state.phase}")
            value = dice()
            self.state = rules.apply_roll(self.state, value)
            self.last = {"player": seat, "action": "roll", "value": value, "seq": seq}
        elif kind == "MOVE":
            self.state = rules.apply_move(self.state, piece)
            self.last = {"player": seat, "action": "move", "piece": piece, "seq": seq}
        else:
            raise RuleError(f"unknown operation {kind}")
        self.version += 1


# ------------------------------------------------------------------ the GM (I/O)

Item = tuple[dict[str, Any] | None, Connection | None]  # (message, connection); (None, None): re-plan


@dataclass(eq=False)
class Game:
    """A hosted session with its client connections and timers."""

    session: Session
    inbox: asyncio.Queue[Item] = field(default_factory=asyncio.Queue)  # work for the worker task
    conns: dict[int, Connection] = field(default_factory=dict)  # player_id -> client connection
    confirmed_version: int | None = None  # the latest version the clients may see
    committed: asyncio.Event = field(default_factory=asyncio.Event)  # version 0 is replicated
    acked_version: int = -1  # the latest version our current right has acknowledged
    acked: asyncio.Event = field(default_factory=asyncio.Event)
    started: bool = False  # False: still waiting for the human players to join
    start_deadline: float = 0.0
    orphan_deadline: float | None = None  # drop the game if no human has joined by then
    end_deadline: float | None = None  # finished: delete the game then
    task: asyncio.Task[None] | None = None


class GameMaster:
    """The games hosted by this server and their clients (spec §7.1)."""

    def __init__(self, ring: Ring, events: EventLog, timings: Timings) -> None:
        self.ring = ring
        self.events = events
        self.timings = timings
        self.games: dict[str, Game] = {}
        self.backup_holder: str | None = None  # the right neighbour our games are replicated to
        self._random = random.SystemRandom()  # the dice are rolled on the GM only

    @property
    def free(self) -> bool:
        """A server accepts a game offer only if it hosts no game (spec §2)."""
        return not self.games

    async def create(self, game_id: str, players: list[dict[str, Any]]) -> bool:
        """Host a new game that we accepted (spec §6 step 4).

        Returns True once version 0 is replicated (our current right acknowledged
        it), so the game survives our crash from now on and may be announced.
        Returns False if the game was dropped before, because we left the ring."""
        game = Game(Session.new(game_id, players))
        game.orphan_deadline = self._now() + self.timings.orphan_timeout
        self._start(game)
        assert game.task is not None
        committed = asyncio.ensure_future(game.committed.wait())
        try:
            await asyncio.wait({committed, game.task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            committed.cancel()
        return game.committed.is_set() and self.games.get(game_id) is game

    def take_over(self, backup: Backup) -> None:
        """Our left crashed and we hold its backup: we are the new GM (spec §7.3).
        Nobody is connected yet; the clients find us with FIND_GAME."""
        session = Session.from_snapshot(backup.snapshot)
        if session.game_id in self.games:
            return
        self.events.emit("game_takeover", game_id=session.game_id, version=session.version, **{"from": backup.gm})
        self._start(Game(session))

    def confirmed_version(self, game_id: str) -> int | None:
        """For GAME_HERE: the version our clients may see, None if we do not host the game."""
        game = self.games.get(game_id)
        return game.confirmed_version if game is not None else None

    def drop_all(self) -> None:
        """We left the ring (spec §5.5): drop all games; their clients find the new GM."""
        games = list(self.games.values())
        self.games.clear()
        for game in games:
            if game.task is not None:
                game.task.cancel()
            self._close_clients(game)

    def on_client_message(self, msg: dict[str, Any], conn: Connection) -> None:
        """JOIN_GAME, ROLL or MOVE: queued for the worker of the game."""
        game = self.games.get(msg["game_id"])
        if game is None:
            conn.send(self._msg("ERROR", game_id=msg["game_id"], error="unknown game"))
            return
        game.inbox.put_nowait((msg, conn))

    # -------------------------------------------------------- replication

    def on_right_changed(self) -> None:
        """Our right neighbour changed: send it the snapshots of all games at once (spec §7.2)."""
        right = self.ring.right
        if right is None or right.uuid == self.backup_holder:
            return
        self.backup_holder = right.uuid
        for game in self.games.values():
            game.acked_version = -1  # acknowledgements of the old right do not count
            self._send_backup(game)

    def on_backup_ack(self, msg: dict[str, Any]) -> None:
        right, game = self.ring.right, self.games.get(msg["game_id"])
        if game is None or right is None or msg["from"] != right.uuid:
            return  # only the current right holds the backup
        game.acked_version = max(game.acked_version, int(msg["version"]))
        game.acked.set()

    async def _replicate(self, game: Game) -> None:
        """Wait until our current right has acknowledged the current version; re-send
        every backup_timeout, to whoever is our right by then (spec §7.2)."""
        version = game.session.version
        while True:
            right = self.ring.right
            if self.ring.is_me(right):
                self.events.emit("replicated", game_id=game.session.game_id, version=version, backup=None)
                return  # a ring of one: no backup
            if right is not None and game.acked_version >= version:
                self.events.emit("replicated", game_id=game.session.game_id, version=version, backup=right.uuid)
                return
            game.acked.clear()
            self._send_backup(game)
            try:
                await asyncio.wait_for(game.acked.wait(), self.timings.backup_timeout)
            except TimeoutError:
                pass

    def _send_backup(self, game: Game) -> None:
        session = game.session
        if self.ring.right is not None and not self.ring.is_me(self.ring.right):
            self.ring.send(self.ring.msg("STATE_BACKUP", game_id=session.game_id, version=session.version,
                                         snapshot=session.snapshot(), gm=self.ring.me().to_dict()))

    # ------------------------------------------------------------ clients

    async def ping_loop(self) -> None:
        """PING every client every client_timeout / 3; close silent connections (spec §7.1)."""
        while True:
            await asyncio.sleep(self.timings.client_timeout / 3)
            now = self._now()
            for game in list(self.games.values()):
                for conn in list(game.conns.values()):
                    if now - conn.last_seen > self.timings.client_timeout:
                        conn.close()  # the player becomes absent, see _disconnected
                    else:
                        conn.send(self._msg("PING"))

    # ------------------------------------------------------------ worker

    def _start(self, game: Game) -> None:
        game.start_deadline = self._now() + self.timings.client_timeout
        self.games[game.session.game_id] = game
        game.task = asyncio.create_task(self._work(game))
        game.task.add_done_callback(self._worker_done)

    async def _work(self, game: Game) -> None:
        """Execute everything that changes the game, one item after the other."""
        await self._commit(game)
        while True:
            delay, timer = self._next_timer(game)
            try:
                if game.inbox.empty():
                    msg, conn = await asyncio.wait_for(game.inbox.get(), max(delay, 0))
                else:
                    msg, conn = game.inbox.get_nowait()
            except TimeoutError:
                if not await self._on_timer(game, timer):
                    return
                continue
            if msg is not None and conn is not None:
                await self._handle(game, msg, conn)

    def _next_timer(self, game: Game) -> tuple[float, str]:
        """Seconds until the next timer of the game fires, and which timer it is."""
        now = self._now()
        if game.end_deadline is not None:
            return game.end_deadline - now, "end"
        timers = []
        if game.orphan_deadline is not None:
            timers.append((game.orphan_deadline - now, "orphan"))
        if not game.started:
            timers.append((game.start_deadline - now, "start"))
        elif game.session.bot_turn():
            timers.append((self.timings.bot_delay, "bot"))
        else:
            timers.append((self.timings.turn_timeout, "bot"))  # a present human is idle: one bot step
        return min(timers)

    async def _on_timer(self, game: Game, timer: str) -> bool:
        """Returns False if the game was removed."""
        session = game.session
        if timer in ("end", "orphan"):
            if timer == "orphan":
                log.info("game %s: no human player joined, dropping it", session.game_id)
            self._remove(game)
            return False
        if timer == "start":
            game.started = True  # absent humans are played by bots from now on
        else:
            session.bot_step(self._roll)
            await self._commit(game)
        return True

    async def _handle(self, game: Game, msg: dict[str, Any], conn: Connection) -> None:
        session = game.session
        if msg["type"] == "JOIN_GAME":
            self._join(game, msg, conn)
            return
        player = next((session.players[pid] for pid, c in game.conns.items() if c is conn), None)
        seq = msg.get("seq")
        if player is None or not isinstance(seq, int):
            conn.send(self._msg("ERROR", game_id=session.game_id, error="join first; seq must be an integer"))
            return
        version = session.version
        result = session.operate(player, msg["type"], seq, msg.get("piece"), self._roll)
        if result is None:
            return  # an old operation
        if session.version != version:
            await self._commit(game)
        conn.send(self._msg("RESULT", game_id=session.game_id, **result))

    def _join(self, game: Game, msg: dict[str, Any], conn: Connection) -> None:
        """JOIN_GAME{token}: bind the connection to the player (also a reconnect)."""
        session = game.session
        player = session.player_for_token(msg.get("token"))
        if player is None:
            conn.send(self._msg("ERROR", game_id=session.game_id, error="invalid token"))
            return
        pid = player.player_id
        old = game.conns.get(pid)
        game.conns[pid] = conn
        conn.on_close.append(lambda c: self._disconnected(game, pid, c))
        if old is not None and old is not conn:
            old.close()
        game.orphan_deadline = None
        if not player.present:
            player.present = True
            self.events.emit("player_present", game_id=session.game_id, player=pid)
        if all(p.present for p in session.players if p.human):
            game.started = True
        conn.send(self._state(game))

    def _disconnected(self, game: Game, pid: int, conn: Connection) -> None:
        if self.games.get(game.session.game_id) is not game or game.conns.get(pid) is not conn:
            return  # the game is gone, or the player is connected again on another connection
        del game.conns[pid]
        game.session.players[pid].present = False
        self.events.emit("player_absent", game_id=game.session.game_id, player=pid)
        game.inbox.put_nowait((None, None))  # re-plan: a bot plays for the player

    async def _commit(self, game: Game) -> None:
        """The session is new or has changed: replicate it, then tell the clients."""
        session = game.session
        await self._replicate(game)
        game.confirmed_version = session.version
        game.committed.set()
        state = self._state(game)
        for conn in list(game.conns.values()):
            conn.send(state)
        if session.finished and game.end_deadline is None:
            game.end_deadline = self._now() + ENDED_KEEP
            self.events.emit("game_finished", game_id=session.game_id, winner=session.state.winner)

    def _remove(self, game: Game) -> None:
        self.games.pop(game.session.game_id, None)
        self._close_clients(game)
        self.ring.send(self.ring.msg("GAME_ENDED", game_id=game.session.game_id))  # drops the backup

    @staticmethod
    def _close_clients(game: Game) -> None:
        for conn in list(game.conns.values()):
            conn.close()

    @staticmethod
    def _worker_done(task: asyncio.Task[None]) -> None:
        if not task.cancelled() and task.exception() is not None:
            log.error("game worker failed", exc_info=task.exception())

    # ----------------------------------------------------------- helpers

    def _state(self, game: Game) -> dict[str, Any]:
        session = game.session
        return self._msg("STATE", game_id=session.game_id, version=session.version, state=session.view())

    def _msg(self, type_: str, **fields: Any) -> dict[str, Any]:
        return {"type": type_, "cluster": self.ring.cluster, **fields}

    def _roll(self) -> int:
        return self._random.randint(1, 6)

    @staticmethod
    def _now() -> float:
        return asyncio.get_running_loop().time()
