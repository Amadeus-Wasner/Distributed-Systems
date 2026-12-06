import pytest

from ludo.client.cli import parse_args, render, user_text
from ludo.game import rules
from ludo.server.gamemaster import Session


def view(state=None, present=(True, True)):
    session = Session.new("g1", [
        {"player_id": 0, "name": "Alice", "color": "red", "human": True, "token": "a"},
        {"player_id": 1, "name": "Bot 2", "color": "blue", "human": False},
    ])
    for player, here in zip(session.players, present, strict=True):
        player.present = here
    if state is not None:
        session.state = state
    return session.view()


def test_render_new_game_for_the_player_on_turn():
    text = render(view(), me=0)
    assert "> red    Alice      1:yard 2:yard 3:yard 4:yard  you" in text
    assert "  blue   Bot 2" in text and text.splitlines()[1].endswith("bot")
    assert text.endswith("your turn: press Enter to roll")


def test_render_positions_legal_moves_and_absent_players():
    state = rules.GameState(pieces=((0, 5, 41, -1), (-1, -1, -1, 3)), phase=rules.AWAIT_MOVE, roll=2)
    text = render(view(state, present=(False, True)), me=0)
    assert "1:@00 2:@05 3:home2 4:yard  you absent" in text
    assert "4:@13" in text  # blue starts at field 10
    assert text.endswith("you rolled 2: move piece 1 / 2 / 3")  # 3 -> home4; 4 stays in the yard
    assert render(view(state), me=1).endswith("red Alice is playing")


def test_render_winner():
    state = rules.GameState(pieces=((40, 41, 42, 43), (-1,) * 4), phase=rules.FINISHED, winner=0)
    assert render(view(state), me=1).endswith("winner: red Alice")


def test_rejoin_needs_a_token_file():
    assert parse_args(["--name", "A", "--rejoin", "--token-file", "t.json"]).rejoin
    with pytest.raises(SystemExit):
        parse_args(["--rejoin"])


def test_pieces_are_numbered_1_to_4_for_the_player():
    state = rules.GameState(pieces=((5, -1, -1, -1), (-1,) * 4), turn=1)
    v = view(state)
    v["last"] = {"player": 0, "action": "move", "piece": 3, "seq": 4}
    assert render(v, me=0).splitlines()[0] == "Alice moved piece 4"
    assert user_text("piece 0 cannot move 6") == "piece 1 cannot move 6"
    assert user_text("not your turn") == "not your turn"
