"""Bot strategy (spec §8), used by server-side bots and by `--bot` clients.

Deterministic, so a game master and its backup would make the same choice:
capture > leave the yard > enter the home > move the most advanced piece.
Ties (only possible between pieces in the yard) go to the lowest piece index.
"""

from __future__ import annotations

from ludo.game.rules import (
    AWAIT_MOVE,
    TRACK,
    YARD,
    GameState,
    RuleError,
    captured_piece,
    legal_moves,
    move_target,
)


def choose_move(state: GameState) -> int:
    """Piece the current player should move with the pending roll."""
    if state.phase != AWAIT_MOVE or state.roll is None:
        raise RuleError(f"nothing to choose in phase {state.phase}")
    roll = state.roll
    own = state.pieces[state.turn]

    def priority(piece: int) -> tuple[bool, bool, bool, int, int]:
        start, target = own[piece], move_target(state, piece, roll)
        return (
            captured_piece(state, piece, roll) is not None,
            start == YARD,
            start < TRACK <= target,  # enters the home
            start,  # most advanced
            -piece,
        )

    return max(legal_moves(state, roll), key=priority)
