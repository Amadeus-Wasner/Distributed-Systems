import pytest

from ludo.game.rules import (
    AWAIT_MOVE,
    AWAIT_ROLL,
    FINISHED,
    YARD,
    GameState,
    RuleError,
    apply_move,
    apply_roll,
    field,
    from_dict,
    legal_moves,
    new_game,
    to_dict,
)


def state(*pieces, turn=0, **kwargs) -> GameState:
    """State with the given pieces per seat, e.g. state((0, -1, -1, -1), (-1,) * 4)."""
    return GameState(pieces=tuple(tuple(own) for own in pieces), turn=turn, **kwargs)


EMPTY = (YARD,) * 4


@pytest.mark.parametrize("players", [2, 3, 4])
def test_new_game(players):
    game = new_game(players)
    assert game.players == players
    assert all(own == EMPTY for own in game.pieces)
    assert (game.turn, game.phase, game.roll, game.winner) == (0, AWAIT_ROLL, None, None)


@pytest.mark.parametrize("players", [0, 1, 5])
def test_new_game_rejects_invalid_player_count(players):
    with pytest.raises(RuleError):
        new_game(players)


def test_start_fields_and_absolute_positions():
    assert [field(seat, 0) for seat in range(4)] == [0, 10, 20, 30]
    assert field(3, 15) == 5  # wraps around the 40-field track


def test_only_a_six_leaves_the_yard():
    game = new_game(2)
    assert legal_moves(game, 5) == []
    assert legal_moves(game, 6) == [0, 1, 2, 3]
    game = apply_move(apply_roll(game, 6), 2)
    assert game.pieces[0] == (YARD, YARD, 0, YARD)


def test_cannot_leave_the_yard_onto_own_piece():
    game = state((0, YARD, YARD, YARD), EMPTY)
    assert legal_moves(game, 6) == [0]


def test_entering_is_optional():
    game = state((5, YARD, YARD, YARD), EMPTY)
    assert legal_moves(game, 6) == [0, 1, 2, 3]
    game = apply_move(apply_roll(game, 6), 0)
    assert game.pieces[0] == (11, YARD, YARD, YARD)


def test_three_tries_without_piece_on_track():
    game = new_game(3)
    game = apply_roll(game, 1)
    assert (game.turn, game.phase, game.tries) == (0, AWAIT_ROLL, 1)
    game = apply_roll(game, 2)
    assert (game.turn, game.tries) == (0, 2)
    game = apply_roll(game, 3)
    assert (game.turn, game.phase, game.tries) == (1, AWAIT_ROLL, 0)


def test_three_tries_also_with_pieces_only_in_the_home():
    game = state((40, 41, YARD, YARD), EMPTY)  # nothing on the track, home pieces blocked for 3
    game = apply_roll(game, 3)
    assert (game.turn, game.tries) == (0, 1)


def test_no_legal_move_with_piece_on_track_passes_the_turn():
    game = state((38, 43, YARD, YARD), EMPTY)
    assert legal_moves(game, 5) == []  # 38 + 5 = 43 is taken by an own piece
    game = apply_roll(game, 5)
    assert (game.turn, game.phase) == (1, AWAIT_ROLL)


def test_six_gives_another_roll():
    game = apply_move(apply_roll(new_game(2), 6), 0)
    assert (game.turn, game.phase, game.roll) == (0, AWAIT_ROLL, None)
    game = apply_move(apply_roll(game, 4), 0)
    assert (game.turn, game.phase) == (1, AWAIT_ROLL)


def test_six_without_legal_move_keeps_the_turn():
    game = state((37, 43, 42, 41), EMPTY)
    assert legal_moves(game, 6) == []
    game = apply_roll(game, 6)
    assert (game.turn, game.phase, game.tries) == (0, AWAIT_ROLL, 0)


def test_cannot_land_on_own_piece():
    game = state((3, 5, YARD, YARD), EMPTY)
    assert legal_moves(game, 2) == [1]


def test_capture_sends_opponent_back_to_its_yard():
    # blue's piece at progress 35 stands on absolute field (10 + 35) % 40 = 5
    game = state((3, YARD, YARD, YARD), (35, YARD, YARD, YARD))
    game = apply_move(apply_roll(game, 2), 0)
    assert game.pieces[0] == (5, YARD, YARD, YARD)
    assert game.pieces[1] == EMPTY


def test_entering_captures_opponent_on_start_field():
    game = state(EMPTY, (30, YARD, YARD, YARD))  # blue on field 0, red's start
    game = apply_move(apply_roll(game, 6), 0)
    assert game.pieces[0][0] == 0
    assert game.pieces[1] == EMPTY


def test_no_capture_in_the_home():
    # red moves into its home; blue stands on absolute field 1 = red progress 41 mod 40
    game = state((38, YARD, YARD, YARD), (31, YARD, YARD, YARD))
    game = apply_move(apply_roll(game, 3), 0)
    assert game.pieces[0][0] == 41
    assert game.pieces[1][0] == 31


def test_home_limits_and_no_jumping_over_own_pieces():
    game = state((38, 40, YARD, YARD), EMPTY)
    assert legal_moves(game, 5) == []  # 43 would jump over 40
    assert legal_moves(game, 1) == [0, 1]  # 39 and 41
    assert legal_moves(state((38, YARD, YARD, YARD), EMPTY), 6) == [1, 2, 3]  # 44 is beyond the home
    assert legal_moves(state((41, 43, YARD, YARD), EMPTY), 1) == [0]  # 42 is free


def test_winner_when_all_pieces_are_home():
    game = state((41, 42, 43, 39), EMPTY)
    game = apply_move(apply_roll(game, 1), 3)
    assert (game.phase, game.winner) == (FINISHED, 0)
    assert legal_moves(game, 6) == []
    with pytest.raises(RuleError):
        apply_roll(game, 6)


def test_invalid_operations_raise():
    game = new_game(2)
    with pytest.raises(RuleError):
        apply_move(game, 0)  # must roll first
    for roll in (0, 7, "6"):
        with pytest.raises(RuleError):
            apply_roll(game, roll)
    rolled = apply_roll(game, 6)
    assert rolled.phase == AWAIT_MOVE and rolled.roll == 6
    with pytest.raises(RuleError):
        apply_roll(rolled, 3)  # must move first
    for piece in (4, -1, "0"):
        with pytest.raises(RuleError):
            apply_move(rolled, piece)


def test_states_are_immutable_and_serialisable():
    game = new_game(4)
    rolled = apply_roll(game, 6)
    assert game.phase == AWAIT_ROLL  # unchanged
    data = to_dict(rolled)
    assert data == {"pieces": [[-1] * 4] * 4, "turn": 0, "phase": AWAIT_MOVE, "roll": 6, "tries": 0,
                    "winner": None}
    assert from_dict(data) == rolled
    with pytest.raises(RuleError):
        from_dict({**data, "pieces": [[-1] * 4]})
