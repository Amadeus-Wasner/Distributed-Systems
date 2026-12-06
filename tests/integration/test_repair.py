"""Crash failures of servers: detection by heartbeat timeout, ring repair, re-election,
and servers that were wrongly suspected (zombies)."""

import pytest


def start_ring(cluster, size):
    nodes = {cluster.start() for _ in range(size)}
    return nodes, cluster.wait_ring(nodes, leader=max(nodes))


def test_killing_the_leader_repairs_the_ring_and_elects_the_next_highest(cluster):
    nodes, status = start_ring(cluster, 4)
    leader = max(nodes)
    detector = status[leader]["right"]
    mark = cluster.mark()
    cluster.kill(leader)
    cluster.wait_for("ring_repaired", detector, since=mark, where=lambda e: leader in e["dead"])
    cluster.wait_for("election_started", detector, since=mark, where=lambda e: e["reason"] == "leader_failed")
    rest = nodes - {leader}
    cluster.wait_ring(rest, leader=max(rest))


def test_killing_a_member_repairs_the_ring_without_election(cluster):
    nodes, status = start_ring(cluster, 4)
    victim = min(nodes)
    detector = status[victim]["right"]
    mark = cluster.mark()
    cluster.kill(victim)
    repaired = cluster.wait_for("ring_repaired", detector, since=mark)
    assert repaired["dead"] == [victim]
    assert repaired["left"] == status[victim]["left"]
    cluster.wait_ring(nodes - {victim}, leader=max(nodes))
    assert cluster.find("election_started", since=mark) == []
    assert cluster.find("rejoin", since=mark) == []


def test_two_node_ring_shrinks_to_one(cluster):
    nodes, _ = start_ring(cluster, 2)
    leader, other = max(nodes), min(nodes)
    mark = cluster.mark()
    cluster.kill(leader)
    cluster.wait_for("ring_repaired", other, since=mark, where=lambda e: e["left"] == other)
    cluster.wait_ring({other}, leader=other)


def test_two_adjacent_crashes_are_repaired_by_the_probe_fallback(cluster):
    nodes, status = start_ring(cluster, 4)
    x = min(nodes)
    y = status[x]["left"]  # x's left: the detector's left2 crashes too
    detector = status[x]["right"]
    mark = cluster.mark()
    cluster.kill(x)
    cluster.kill(y)
    repaired = cluster.wait_for("ring_repaired", detector, since=mark)
    assert set(repaired["dead"]) == {x, y}
    assert repaired["left"] == status[y]["left"]
    rest = nodes - {x, y}
    cluster.wait_ring(rest, leader=max(rest))


@pytest.mark.parametrize("role", ["leader", "member"])
def test_suspended_server_is_excluded_and_rejoins_after_resume(cluster, role):
    nodes, status = start_ring(cluster, 4)
    zombie = max(nodes) if role == "leader" else min(nodes)
    detector = status[zombie]["right"]
    rest = nodes - {zombie}
    mark = cluster.mark()
    cluster.suspend(zombie)
    try:
        cluster.wait_for("ring_repaired", detector, since=mark, where=lambda e: zombie in e["dead"])
        cluster.wait_ring(rest, leader=max(rest))
    finally:
        cluster.resume(zombie)
    cluster.wait_for("rejoin", zombie, since=mark)
    cluster.wait_for("joined_ring", zombie, since=mark)
    cluster.wait_ring(nodes, leader=max(nodes))
    # the zombie's return did not make anybody else leave the ring
    assert {e["node"] for e in cluster.find("rejoin", since=mark)} == {zombie}
