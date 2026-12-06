"""Chaos: the leader is wrongly suspected while a client waits in its lobby (spec §1, §5.5, §6)."""

from tests.chaos.helpers import GAME, start_ring


def test_lobby_client_of_a_suspended_leader_still_gets_a_running_game(cluster, clients):
    nodes = start_ring(cluster, 3, *GAME, "--lobby-timeout", "1")
    leader = max(nodes)
    # client_timeout 6 s: the client stays connected through the suspension;
    # find_timeout 5 s: give up looking for a lost game quickly
    solo = clients.start("Solo", client_timeout=6.0, find_timeout=5.0)
    cluster.wait_for("lobby_player", leader, where=lambda e: e["name"] == "Solo")

    mark = cluster.mark()
    cluster.suspend(leader)  # the lobby timer expires while the leader is suspended
    try:
        rest = nodes - {leader}
        cluster.wait_ring(rest, leader=max(rest))  # the others excluded it and elected a new leader
    finally:
        cluster.resume(leader)
    cluster.wait_for("rejoin", leader, since=mark)

    # Spec §6 step 7 / §1: the lobby is not replicated, but a client must not lose its game
    # without a crash; it either plays the game it was assigned or joins the new leader's lobby.
    kind, _ = solo.wait_any(("state", "crashed"), timeout=40)
    assert kind == "state", (
        f"the client's game was lost: assigned by {cluster.find('game_assigned', since=mark)}, "
        f"client events {[k for k, _ in solo.events]}")
