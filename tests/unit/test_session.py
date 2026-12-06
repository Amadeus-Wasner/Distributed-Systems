"""Game session on the GM: at-most-once operations and bot turns (spec §7.1)."""

import pytest

from ludo.game import rules
from ludo.game.bot import choose_move
from ludo.server.gamemaster import Session


def make_session():
    players = [
        {"player_id": 0, "name": "Alice", "color": "red", "human": True, "token": "t0"},
        {"player_id": 1, "name": "Bot 2", "color": "blue", "human": False, "token": None},
    ]
    return Session.new("g1", players)


def dice(*values):
    rolls = iter(values)
    return lambda: next(rolls)


def test_new_session():
    s = make_session()
    assert s.version == 0 and s.state == rules.new_game(2)
    assert s.player_for_token("t0") is s.players[0]
    assert s.player_for_token("wrong") is None and s.player_for_token(None) is None


def test_operation_changes_state_once_and_duplicate_returns_stored_result():
    s = make_session()
    alice = s.players[0]
    result = s.operate(alice, "ROLL", 1, None, dice(6))
    assert result == {"seq": 1, "ok": True}
    assert s.version == 1 and s.state.phase == rules.AWAIT_MOVE and s.state.roll == 6
    assert s.last == {"player": 0, "action": "roll", "value": 6, "seq": 1}

    # the client resends seq 1 after a reconnect: same result, no new roll
    assert s.operate(alice, "ROLL", 1, None, dice()) == result
    assert s.version == 1

    assert s.operate(alice, "MOVE", 2, 0, dice()) == {"seq": 2, "ok": True}
    assert s.version == 2 and s.state.pieces[0][0] == 0
    assert s.operate(alice, "MOVE", 2, 0, dice()) == {"seq": 2, "ok": True}
    assert s.version == 2 and s.state.pieces[0][0] == 0  # not moved twice


def test_old_operations_are_ignored_and_rejected_ones_change_nothing():
    s = make_session()
    alice = s.players[0]
    s.operate(alice, "ROLL", 5, None, dice(6))
    assert s.operate(alice, "ROLL", 4, None, dice(1)) is None
    rejected = s.operate(alice, "ROLL", 6, None, dice(1))  # phase is AWAIT_MOVE
    assert rejected["ok"] is False and "AWAIT_MOVE" in rejected["error"]
    assert s.version == 1 and alice.last_seq == 5
    assert s.operate(alice, "MOVE", 7, 3, dice())["ok"] is True


def test_operation_of_the_wrong_player_or_unknown_kind_is_rejected():
    s = make_session()
    bot = s.players[1]
    assert s.operate(bot, "ROLL", 1, None, dice(6)) == {"seq": 1, "ok": False, "error": "not your turn"}
    assert s.operate(s.players[0], "JUMP", 1, None, dice())["ok"] is False
    assert s.version == 0


def test_bot_turn_for_bots_and_absent_humans():
    s = make_session()
    alice = s.players[0]
    assert s.bot_turn()  # Alice is not connected yet
    alice.present = True
    assert not s.bot_turn()
    s.operate(alice, "ROLL", 1, None, dice(3))  # no piece can move: try again
    s.operate(alice, "ROLL", 2, None, dice(3))
    s.operate(alice, "ROLL", 3, None, dice(3))  # third try: turn passes to the bot
    assert s.state.turn == 1 and s.bot_turn()


def test_bot_step_rolls_then_moves_with_the_bot_strategy():
    s = make_session()
    s.bot_step(dice(6))
    assert s.last == {"player": 0, "action": "roll", "value": 6, "seq": None}
    expected = choose_move(s.state)
    s.bot_step(dice())
    assert s.last == {"player": 0, "action": "move", "piece": expected, "seq": None}
    assert s.version == 2 and s.players[0].last_seq == 0  # bot steps have no seq


def test_finished_game_has_no_bot_turn():
    s = make_session()
    s.state = rules.GameState(pieces=((40, 41, 42, 43), (-1, -1, -1, -1)), phase=rules.FINISHED, winner=0)
    assert s.finished and not s.bot_turn()
    with pytest.raises(rules.RuleError):
        s.bot_step(dice(6))


def test_snapshot_round_trip_keeps_sequence_numbers_but_nobody_is_present():
    s = make_session()
    alice = s.players[0]
    alice.present = True
    s.operate(alice, "ROLL", 1, None, dice(6))
    restored = Session.from_snapshot(s.snapshot())
    assert restored.state == s.state and restored.version == 1 and restored.last == s.last
    assert restored.players[0].last_seq == 1 and restored.players[0].last_result == {"seq": 1, "ok": True}
    assert restored.players[0].token == "t0" and not restored.players[0].present
    # the duplicate is still recognised after a takeover
    assert restored.operate(restored.players[0], "ROLL", 1, None, dice()) == {"seq": 1, "ok": True}


def test_view_hides_tokens():
    view = make_session().view()
    assert view["phase"] == rules.AWAIT_ROLL and view["last"] is None
    assert all("token" not in p for p in view["players"])
    assert view["players"][0]["name"] == "Alice"
