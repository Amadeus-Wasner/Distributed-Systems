"""Chaos: several failures one after the other, and crashes during an election
(spec §1: at most one crash per detection window; §5.4, §5.6, §7.3)."""

import time

import pytest

from ludo.config import FAST
from tests.chaos.checks import finish
from tests.chaos.helpers import (
    GAME, assert_no_confirmed_state_lost, ring_order, start_game, start_ring, uid, wait_backed_up,
)


def test_two_games_on_two_servers_both_gms_crash_one_after_the_other(cluster, clients, watcher):
    nodes = start_ring(cluster, 4, *GAME)
    first, game1, gm1 = start_game(cluster, clients, ("A", "B"), progress=10, delay=0.1)
    second, game2, gm2 = start_game(cluster, clients, ("C", "D"), progress=10, delay=0.1)
    assert gm1 == max(nodes) and gm2 != gm1
    holder1 = cluster.status()[gm1]["right"]

    mark = cluster.mark()
    cluster.kill(gm1)
    takeover1 = cluster.wait_for("game_takeover", holder1, since=mark)
    rest = nodes - {gm1}
    cluster.wait_ring(rest, leader=max(rest))
    wait_backed_up(cluster, holder1, game1)  # the new GM replicates to its own right

    # crash the GM of the second game; if it took over the first game too, it hosts both
    hosts = {game1: holder1, game2: gm2}
    mark = cluster.mark()
    cluster.kill(gm2)
    takeovers = {game_id: cluster.wait_for("game_takeover", since=mark,
                                            where=lambda e, g=game_id: e["game_id"] == g)
                 for game_id, host in hosts.items() if host == gm2}
    rest -= {gm2}
    cluster.wait_ring(rest, leader=max(rest))

    finish(first, game1)
    finish(second, game2)
    assert_no_confirmed_state_lost(cluster, gm1, takeover1)
    for game_id, takeover in takeovers.items():
        assert_no_confirmed_state_lost(cluster, gm2, takeover)


@pytest.mark.parametrize("victim", ["joiner", "join_target"])
def test_crash_right_after_a_join_started_an_election(cluster, watcher, victim):
    """A server with the highest UUID joins and starts an election (trigger "new server joins");
    at once the joiner, or the leader that inserted it, crashes. The election message cannot
    come back; the election restarts on timeout or after the repair."""
    nodes = start_ring(cluster, 4)
    leader = max(nodes)
    mark = cluster.mark()
    joiner = cluster.start(uid("ffffffff"))
    cluster.wait_for("election_started", joiner, since=mark, where=lambda e: e["reason"] == "join")
    dead = joiner if victim == "joiner" else leader
    cluster.kill(dead)

    rest = (nodes | {joiner}) - {dead}
    cluster.wait_ring(rest, leader=max(rest), timeout=30)
    assert_stable(cluster, rest)


def test_crash_on_the_election_path_while_the_election_after_a_leader_crash_runs(cluster, watcher):
    """The leader crashes; while the detector repairs the ring and starts the election, the
    detector's right crashes too (one detection window later, not adjacent to the leader).
    The ELECTION message is lost with it; the election must still end with one leader."""
    nodes = start_ring(cluster, 5)
    leader = max(nodes)
    order = ring_order(cluster, leader)  # leader, detector, a, b, leader's left
    detector, victim = order[1], order[2]  # the first hop of the detector's ELECTION
    mark = cluster.mark()
    cluster.kill(leader)
    cluster.wait_for("heartbeat_timeout", detector, since=mark)
    cluster.kill(victim)

    rest = nodes - {leader, victim}
    cluster.wait_ring(rest, leader=max(rest), timeout=30)
    assert_stable(cluster, rest)


def assert_stable(cluster, members):
    """After convergence no election starts again (no message of a dead server circulates)."""
    mark = cluster.mark()
    time.sleep(2 * FAST.election_timeout)  # an absence can only be observed over some time
    assert cluster.find("election_started", since=mark) == []
    assert cluster.find("rejoin", since=mark) == []
    cluster.wait_ring(members, leader=max(members), timeout=1)


@pytest.mark.slow
def test_sequential_crashes_down_to_one_server_while_two_games_run(cluster, clients, watcher):
    """Five servers, two games; servers crash one after the other (each after the previous
    crash was repaired and the games are backed up again) until one server is left. It
    hosts both games, which still end correctly."""
    args = (*GAME, "--bot-delay", "0.15")
    nodes = start_ring(cluster, 5, *args)
    first, game1, gm1 = start_game(cluster, clients, ("A", "B"), progress=5, delay=0.15)
    second, game2, gm2 = start_game(cluster, clients, ("C", "D"), progress=5, delay=0.15)
    gms = {game1: gm1, game2: gm2}
    alive = set(nodes)
    # victims: the leader and GM of game 1, the GM of game 2, then whoever hosts a game
    for round_ in range(4):
        victim = gms[game1] if round_ % 2 == 0 else gms[game2]
        if victim not in alive or round_ == 3:
            victim = max(alive)
        mark = cluster.mark()
        cluster.kill(victim)
        alive.discard(victim)
        cluster.wait_ring(alive, leader=max(alive), timeout=30)
        for game_id, gm in list(gms.items()):
            if gm == victim and not _finished(cluster, game_id):
                takeover = cluster.wait_for("game_takeover", since=mark, where=lambda e, g=game_id: e["game_id"] == g)
                assert_no_confirmed_state_lost(cluster, victim, takeover)
                gms[game_id] = takeover["node"]
        for game_id, gm in gms.items():
            if not _finished(cluster, game_id):
                wait_backed_up(cluster, gm, game_id)
    assert len(alive) == 1
    finish(first, game1, timeout=240)
    finish(second, game2, timeout=240)


def _finished(cluster, game_id):
    return bool(cluster.find("game_finished", where=lambda e: e["game_id"] == game_id))
