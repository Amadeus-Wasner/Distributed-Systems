"""Rules of "Mensch ärgere dich nicht" (spec §8) as a pure, deterministic module.

There is no I/O and no randomness: the dice value is an input. Every function
returns a new immutable state. This is what passive replication needs (lecture
13): the game master applies an operation and ships the resulting state as a
snapshot (`to_dict`); a backup can continue from it with exactly the same rules.

Positions are the relative progress p of a piece: -1 yard, 0..39 track
(absolute field (10*seat + p) % 40), 40..43 home.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

COLORS = ("red", "blue", "green", "yellow")
PIECES = 4
TRACK = 40  # track fields 0..39
LAST = TRACK + PIECES - 1  # last home field (43)
YARD = -1
MAX_TRIES = 3

AWAIT_ROLL = "AWAIT_ROLL"
AWAIT_MOVE = "AWAIT_MOVE"
FINISHED = "FINISHED"


class RuleError(Exception):
    """An operation is not allowed in the current state."""


@dataclass(frozen=True)
class GameState:
    pieces: tuple[tuple[int, ...], ...]  # per seat: the progress of its 4 pieces
    turn: int = 0  # seat whose turn it is
    phase: str = AWAIT_ROLL
    roll: int | None = None  # the pending roll while phase == AWAIT_MOVE
    tries: int = 0  # rolls without a legal move in this turn (three tries)
    winner: int | None = None

    @property
    def players(self) -> int:
        return len(self.pieces)


def new_game(players: int) -> GameState:
    """All pieces in the yard, red (seat 0) starts."""
    if not 2 <= players <= len(COLORS):
        raise RuleError(f"a game has 2 to {len(COLORS)} players, not {players}")
    return GameState(pieces=tuple((YARD,) * PIECES for _ in range(players)))


def field(seat: int, progress: int) -> int:
    """Absolute track field of a piece of `seat` on the track (0 <= progress <= 39)."""
    return (10 * seat + progress) % TRACK


def move_target(state: GameState, piece: int, roll: int) -> int | None:
    """Progress the piece of the current player would reach with `roll`, or None if illegal."""
    own = state.pieces[state.turn]
    start = own[piece]
    if start == YARD:
        return 0 if roll == 6 and 0 not in own else None
    target = start + roll
    if target > LAST or target in own:
        return None
    if target >= TRACK and any(max(start, TRACK - 1) < q < target for q in own):
        return None  # may not jump over an own piece in the home
    return target


def captured_piece(state: GameState, piece: int, roll: int) -> tuple[int, int] | None:
    """(seat, piece) of the opponent that this move would send back to its yard, if any."""
    target = move_target(state, piece, roll)
    if target is None or target >= TRACK:
        return None
    square = field(state.turn, target)
    for seat, own in enumerate(state.pieces):
        if seat == state.turn:
            continue
        for index, progress in enumerate(own):
            if 0 <= progress < TRACK and field(seat, progress) == square:
                return seat, index
    return None


def legal_moves(state: GameState, roll: int) -> list[int]:
    """Indices of the current player's pieces that may move with `roll`."""
    _check_roll(roll)
    if state.phase == FINISHED:
        return []
    return [piece for piece in range(PIECES) if move_target(state, piece, roll) is not None]


def apply_roll(state: GameState, roll: int) -> GameState:
    """The current player rolled `roll`."""
    if state.phase != AWAIT_ROLL:
        raise RuleError(f"cannot roll in phase {state.phase}")
    if legal_moves(state, roll):
        return replace(state, phase=AWAIT_MOVE, roll=roll)
    if roll == 6:  # a 6 without any legal move also keeps the turn
        return replace(state, tries=0)
    tries = state.tries + 1
    if not _has_piece_on_track(state) and tries < MAX_TRIES:
        return replace(state, tries=tries)  # three tries
    return _next_turn(state)


def apply_move(state: GameState, piece: int) -> GameState:
    """The current player moves `piece` by the pending roll."""
    if state.phase != AWAIT_MOVE or state.roll is None:
        raise RuleError(f"cannot move in phase {state.phase}")
    if piece not in legal_moves(state, state.roll):
        raise RuleError(f"piece {piece!r} cannot move {state.roll}")
    pieces = [list(own) for own in state.pieces]
    victim = captured_piece(state, piece, state.roll)
    if victim is not None:
        seat, index = victim
        pieces[seat][index] = YARD
    pieces[state.turn][piece] = move_target(state, piece, state.roll)
    moved = replace(state, pieces=tuple(tuple(own) for own in pieces), roll=None, tries=0)
    if all(progress >= TRACK for progress in pieces[state.turn]):
        return replace(moved, phase=FINISHED, winner=state.turn)
    if state.roll == 6:
        return replace(moved, phase=AWAIT_ROLL)  # rolled a 6: same player again
    return _next_turn(moved)


def to_dict(state: GameState) -> dict[str, Any]:
    return {
        "pieces": [list(own) for own in state.pieces],
        "turn": state.turn,
        "phase": state.phase,
        "roll": state.roll,
        "tries": state.tries,
        "winner": state.winner,
    }


def from_dict(data: dict[str, Any]) -> GameState:
    pieces = tuple(tuple(int(p) for p in own) for own in data["pieces"])
    if not 2 <= len(pieces) <= len(COLORS) or any(len(own) != PIECES for own in pieces):
        raise RuleError("invalid pieces")
    if data["phase"] not in (AWAIT_ROLL, AWAIT_MOVE, FINISHED):
        raise RuleError("invalid phase")
    return GameState(
        pieces=pieces,
        turn=int(data["turn"]),
        phase=data["phase"],
        roll=data["roll"],
        tries=int(data["tries"]),
        winner=data["winner"],
    )


def _check_roll(roll: int) -> None:
    if not isinstance(roll, int) or not 1 <= roll <= 6:
        raise RuleError(f"invalid roll {roll!r}")


def _has_piece_on_track(state: GameState) -> bool:
    return any(0 <= progress < TRACK for progress in state.pieces[state.turn])


def _next_turn(state: GameState) -> GameState:
    return replace(state, turn=(state.turn + 1) % state.players, phase=AWAIT_ROLL, roll=None, tries=0)
