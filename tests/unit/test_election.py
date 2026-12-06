"""LCR on simulated rings: one FIFO channel per node to its right neighbour,
messages delivered in a random interleaving, several concurrent initiators."""

import random
from collections import deque

import pytest

from ludo.server.election import LcrElection


def run_ring(ids, initiators, rng, starts_first=False):
    """Run LCR on a ring where node i sends to node (i + 1) % n. Returns (nodes, messages sent).

    Initiators start at random points of the run (or all at the beginning)."""
    n = len(ids)
    nodes = [LcrElection(uid) for uid in ids]
    channels = [deque() for _ in range(n)]  # channels[i]: FIFO from node i to node i + 1
    starts = list(initiators)
    rng.shuffle(starts)
    sent = 0
    while starts or any(channels):
        options = [i for i in range(n) if channels[i]] + (["start"] if starts else [])
        choice = "start" if starts and starts_first else rng.choice(options)
        if choice == "start":
            node = starts.pop()
            # a process initiates only if it neither takes part in an election nor knows its result
            busy = nodes[node].participant or nodes[node].leader is not None
            out = [] if busy else nodes[node].start()
        else:
            kind, uid = channels[choice].popleft()  # FIFO
            node = (choice + 1) % n
            out = nodes[node].on_election(uid) if kind == "ELECTION" else nodes[node].on_leader(uid)
        channels[node].extend(out)
        sent += len(out)
    return nodes, sent


def random_ids(rng, n):
    return ["%032x" % rng.getrandbits(128) for _ in range(n)]


@pytest.mark.parametrize("n", range(1, 13))
def test_random_rings_elect_the_maximum(n):
    rng = random.Random(n)
    for _ in range(100):
        ids = random_ids(rng, n)
        initiators = rng.sample(range(n), rng.randint(1, n))
        nodes, sent = run_ring(ids, initiators, rng)
        assert all(node.leader == max(ids) for node in nodes), "everyone agrees on the maximum"
        assert [node.my_id for node in nodes if node.leader == node.my_id] == [max(ids)], "exactly one leader"
        assert not any(node.participant for node in nodes)
        assert sent <= n * n + n


@pytest.mark.parametrize("n", [1, 2, 5, 12])
def test_worst_case_message_count(n):
    """IDs decreasing in message direction, all nodes initiate: n(n+1)/2 + n messages (lecture 12)."""
    ids = sorted(random_ids(random.Random(n), n), reverse=True)
    nodes, sent = run_ring(ids, range(n), random.Random(0), starts_first=True)
    assert all(node.leader == ids[0] for node in nodes)
    assert sent == n * (n + 1) // 2 + n


def test_single_initiator_in_increasing_ring():
    """Only the lowest node starts; IDs increase in message direction: each node replaces the ID."""
    ids = ["a", "b", "c", "d"]
    nodes, sent = run_ring(ids, [0], random.Random(0))
    assert all(node.leader == "d" for node in nodes)
    assert sent == 3 + 4 + 4  # a->b, b->c, c->d replaced; d travels around; LEADER around


def test_state_machine_rules():
    node = LcrElection("m")
    assert node.on_election("z") == [("ELECTION", "z")] and node.participant
    assert node.on_election("a") == []  # participant: discard lower ID
    node = LcrElection("m")
    assert node.on_election("a") == [("ELECTION", "m")] and node.participant
    assert node.on_election("m") == [("LEADER", "m")]
    assert (node.leader, node.participant) == ("m", False)
    assert node.on_leader("m") == []  # the announcement came back: stop
    other = LcrElection("b")
    other.start()
    assert other.on_leader("m") == [("LEADER", "m")]
    assert (other.leader, other.participant) == ("m", False)


def test_ring_of_one_elects_itself():
    node = LcrElection("x")
    assert node.start() == [("ELECTION", "x")]
    assert node.on_election("x") == [("LEADER", "x")]
    assert node.on_leader("x") == []
    assert node.leader == "x"
