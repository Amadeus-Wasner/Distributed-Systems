"""The chaos checks themselves: they accept a correct history and reject each kind of violation.
(Fast, no processes.)"""

from types import SimpleNamespace

import pytest

from ludo.game import rules
from tests.chaos.checks import check_game, leader_conflicts


class FakeClient:
    def __init__(self, name, pid, states, results=()):
        self.core = SimpleNamespace(name=name, player_id=pid)
        self._states = states
        self._results = list(results)

    def states(self):
        return self._states

    def find(self, kind, where=None):
        items = self._results if kind == "result" else []
        return [m for m in items if where is None or where(m)]


def players(seq0=0, seq1=0):
    return [{"player_id": 0, "name": "A", "color": "red", "human": True, "present": True, "last_seq": seq0},
            {"player_id": 1, "name": "B", "color": "blue", "human": True, "present": True, "last_seq": seq1}]


def msg(version, state, last, seqs=(0, 0), present=True):
    view = {**rules.to_dict(state), "players": players(*seqs), "last": last}
    for p in view["players"]:
        p["present"] = present
    return {"version": version, "state": view}


def good_history():
    s0 = rules.new_game(2)
    s1 = rules.apply_roll(s0, 6)
    s2 = rules.apply_move(s1, 0)
    return [msg(0, s0, None),
            msg(1, s1, {"player": 0, "action": "roll", "value": 6, "seq": 1}, (1, 0)),
            msg(2, s2, {"player": 0, "action": "move", "piece": 0, "seq": 2}, (2, 0))]


def test_a_correct_history_passes_even_if_the_new_gm_reports_other_presence():
    h = good_history()
    other = [h[0], {**h[1], "state": {**h[1]["state"], "players": players(1, 0)}}, h[2]]
    other[1]["state"]["players"][1]["present"] = False
    check_game([FakeClient("A", 0, h, [{"seq": 1, "ok": True}, {"seq": 2, "ok": True}]),
                FakeClient("B", 1, other)])


def test_a_version_decrease_is_found():
    h = good_history()
    with pytest.raises(AssertionError, match="version decrease"):
        check_game([FakeClient("A", 0, [h[0], h[2], h[1]])])


def test_two_states_with_one_version_are_found():
    h = good_history()
    forked = msg(1, rules.apply_roll(rules.new_game(2), 5), {"player": 0, "action": "roll", "value": 5, "seq": 1}, (1, 0))
    with pytest.raises(AssertionError, match="two different states"):
        check_game([FakeClient("A", 0, h), FakeClient("B", 1, [h[0], forked])])


def test_a_pending_roll_that_is_rolled_again_is_found():
    h = good_history()
    reroll = msg(2, rules.apply_roll(rules.new_game(2), 6), {"player": 0, "action": "roll", "value": 6, "seq": 2}, (2, 0))
    with pytest.raises(AssertionError, match="rolled again"):
        check_game([FakeClient("A", 0, [h[0], h[1], reroll])])


def test_an_operation_executed_twice_is_found():
    h = good_history()
    s3 = rules.apply_roll(rules.from_dict(h[2]["state"]), 6)
    twice = msg(3, s3, {"player": 0, "action": "roll", "value": 6, "seq": 1}, (1, 0))
    with pytest.raises(AssertionError, match="executed at versions"):
        check_game([FakeClient("A", 0, [*h, twice])])


def test_a_lost_confirmed_operation_is_found():
    h = good_history()
    with pytest.raises(AssertionError, match="confirmed seq 3"):
        check_game([FakeClient("A", 0, h, [{"seq": 3, "ok": True}])])


def ring(*nodes, leaders=None, participant=()):
    """Status of a consistent ring in the given order; `leaders`: node -> its leader pointer."""
    leaders = leaders or {}
    n = len(nodes)
    return {u: {"state": "in_ring", "left": nodes[i - 1], "right": nodes[(i + 1) % n],
                "leader": leaders.get(u, max(nodes)), "participant": u in participant}
            for i, u in enumerate(nodes)}


def test_two_leaders_in_one_converged_ring_are_found():
    assert leader_conflicts(ring("a", "b", "c")) == []
    assert leader_conflicts(ring("a", "b", "c", leaders={"a": "a"})) == [frozenset({"a", "c"})]
    # not converged: an election is running
    assert leader_conflicts(ring("a", "b", "c", leaders={"a": "a"}, participant=("b",))) == []
    # a zombie that still believes it is the leader is not part of the ring
    zombie = {"state": "in_ring", "left": "b", "right": "a", "leader": "z", "participant": False}
    assert leader_conflicts({"z": zombie, **ring("a", "b")}) == []
    # ... but the ring it points into is still checked
    assert leader_conflicts({"z": zombie, **ring("a", "b", leaders={"a": "a"})}) == [frozenset({"a", "b"})]
