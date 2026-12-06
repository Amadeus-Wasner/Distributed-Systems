"""The game master (GM) of a game (spec §7.1).

Concept (lecture 13): the GM is the primary of a primary-backup scheme. It
holds the authoritative game state, executes the operations of the clients one
at a time and tells the clients the new state.

Concept (lecture 05/06): at-most-once semantics for requests. A client numbers
its operations (`seq`) and resends an unconfirmed one with the same number
after a reconnect. The GM remembers per player the last `seq` and its result:
a duplicate gets the stored result again and changes nothing.

`Session` below is the pure part: rules state, players, sequence numbers and
the bot turns, without any I/O. It is unit-tested on its own.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

from ludo.game import rules
from ludo.game.bot import choose_move
from ludo.game.rules import AWAIT_ROLL, FINISHED, GameState, RuleError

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
