"""Chaos: a client crashes in the middle of its turn and comes back with its token (spec §7.1, §9)."""

from tests.chaos.checks import check_game, finish
from tests.chaos.helpers import GAME, drive_to_move, start_ring


def test_client_crash_between_roll_and_move_bot_moves_with_the_roll_then_rejoin(cluster, clients, tmp_path):
    start_ring(cluster, 2, *GAME)
    token = str(tmp_path / "h.json")
    human = clients.start("H", bot=False, token_file=token)
    human.wait_for("lobby")
    other = clients.start("B")  # a bot client
    pid = human.wait_for("assigned", timeout=30)["player_id"]
    rolled = drive_to_move(human)
    version, roll = rolled["version"], rolled["state"]["roll"]
    last_seq = rolled["state"]["players"][pid]["last_seq"]

    mark = cluster.mark()
    human.stop()  # the client process dies: its connection to the GM breaks
    cluster.wait_for("player_absent", since=mark, where=lambda e: e["player"] == pid)
    # the GM's bot plays the open move of the absent player with the pending roll (no new roll)
    moved = other.wait_for("state", where=lambda m: m["version"] == version + 1)
    assert moved["state"]["last"] == {"player": pid, "action": "move", "piece": moved["state"]["last"]["piece"],
                                      "seq": None}
    assert check_game([human, other])[version]["roll"] == roll

    mark = cluster.mark()
    back = clients.start("H", token_file=token, rejoin=True)
    cluster.wait_for("player_present", since=mark, where=lambda e: e["player"] == pid)
    # the restarted client continues its sequence numbers: its next operation is executed
    other.wait_for("state", timeout=60, where=lambda m: (m["state"]["last"] or {}).get("player") == pid
                   and (m["state"]["last"]["seq"] or 0) > last_seq)
    finish([other, back], rolled["game_id"])
    check_game([human, other, back])
