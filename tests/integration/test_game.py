"""Lobby, game assignment along the ring and complete games (spec §6, §7.1)."""

from tests.harness import check_history

GAME = ("--game-size", "2")


def start_ring(cluster, size, *args):
    nodes = {cluster.start(None, *args) for _ in range(size)}
    cluster.wait_ring(nodes, leader=max(nodes))
    return nodes


def assert_finished(pair, game_id):
    for client in pair:
        client.wait_for("done", timeout=120)
        assert client.core.assignment["game_id"] == game_id
    final = pair[0].states()[-1]["state"]
    assert final["phase"] == "FINISHED" and final["winner"] in (0, 1)
    check_history(pair)


def test_two_games_run_at_once_to_a_winner(cluster, clients):
    nodes = start_ring(cluster, 3, *GAME)
    leader = max(nodes)
    first_pair = [clients.start("A"), clients.start("B")]
    first = cluster.wait_for("game_assigned", leader)
    second_pair = [clients.start("C"), clients.start("D")]
    second = cluster.wait_for("game_assigned", leader, where=lambda e: e["game_id"] != first["game_id"])

    assert first["gm"] == leader  # the leader hosts the first game itself
    assert second["gm"] in nodes - {leader}  # the second one goes to a free server along the ring
    assert cluster.find("offer_sent", leader, where=lambda e: e["game_id"] == second["game_id"])

    assert_finished(first_pair, first["game_id"])
    assert_finished(second_pair, second["game_id"])
    accepted = cluster.find("game_accepted", second["gm"], where=lambda e: e["game_id"] == second["game_id"])
    finished = cluster.find("game_finished", leader, where=lambda e: e["game_id"] == first["game_id"])
    assert accepted[0]["ts"] < finished[0]["ts"]  # both games were running at the same time


def test_lobby_waits_for_a_free_server(cluster, clients):
    args = (*GAME, "--offer-timeout", "1")
    first = cluster.start(None, *args)
    cluster.wait_ring({first}, leader=first)
    # Two clients that never move keep the only server busy with their game.
    idle = [clients.start("A", bot=False), clients.start("B", bot=False)]
    cluster.wait_for("game_assigned", first)
    for client in idle:
        client.wait_for("state")

    waiting = [clients.start("C"), clients.start("D")]
    for client in waiting:
        client.wait_for("lobby", where=lambda m: m["status"] == "waiting_for_server")
    second = cluster.start(None, *args)
    for client in waiting:
        assert client.wait_for("assigned")["gm"]["uuid"] == second
    cluster.wait_for("game_accepted", second)
    for client in waiting:
        client.wait_for("state")


def test_lobby_client_moves_to_the_new_leader_when_the_leader_stops(cluster, clients):
    nodes = start_ring(cluster, 3, *GAME, "--lobby-timeout", "60")
    old = max(nodes)
    waiting = clients.start("C")
    waiting.wait_for("lobby")
    cluster.wait_for("lobby_player", old, where=lambda e: e["name"] == "C")
    new = max(nodes - {old})
    cluster.suspend(old)  # silent, connections stay open: only the keepalive timeout notices it
    try:
        cluster.wait_for("lobby_player", new, where=lambda e: e["name"] == "C", timeout=30)
        clients.start("D")
        assert waiting.wait_for("assigned", timeout=30)["gm"]["uuid"] == new
        waiting.wait_for("state")
    finally:
        cluster.resume(old)
