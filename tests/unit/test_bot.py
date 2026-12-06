import random

import pytest

from ludo.game.bot import choose_move
from ludo.game.rules import (
    AWAIT_MOVE,
    FINISHED,
    YARD,
    GameState,
    RuleError,
    apply_move,
    apply_roll,
    legal_moves,
    new_game,
)

EMPTY = (YARD,) * 4


def rolled(pieces, roll, *others) -> GameState:
    """Red to move `roll` with `pieces`; opponents as given."""
    return GameState(pieces=(tuple(pieces), *(tuple(o) for o in others or (EMPTY,))), phase=AWAIT_MOVE,
                     roll=roll)


def test_capture_beats_everything():
    # piece 0 (progress 3) can capture blue on field 9 (blue progress 39); piece 1 could leave the yard
    game = rolled((3, YARD, 37, 30), 6, (39, YARD, YARD, YARD))
    assert choose_move(game) == 0


def test_leaving_the_yard_beats_entering_the_home():
    game = rolled((37, YARD, YARD, YARD), 6)  # 37 + 6 = 43 would enter the home
    assert choose_move(game) == 1


def test_entering_the_home_beats_advancing():
    game = rolled((20, 38, YARD, YARD), 3)
    assert choose_move(game) == 1


def test_otherwise_the_most_advanced_piece():
    game = rolled((5, 20, 12, YARD), 2)
    assert choose_move(game) == 1


def test_choose_move_requires_a_pending_roll():
    with pytest.raises(RuleError):
        choose_move(new_game(2))


def test_bots_play_a_full_game_deterministically():
    def play(seed: int) -> tuple[int, int]:
        dice = random.Random(seed)
        game, steps = new_game(4), 0
        while game.phase != FINISHED:
            game = apply_roll(game, dice.randint(1, 6))
            if game.phase == AWAIT_MOVE:
                piece = choose_move(game)
                assert piece in legal_moves(game, game.roll)
                game = apply_move(game, piece)
            steps += 1
            assert steps < 10_000
        return game.winner, steps

    assert play(1) == play(1)
    assert all(play(seed)[0] in range(4) for seed in range(20))
