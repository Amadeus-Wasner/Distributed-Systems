"""Safety properties checked by the chaos tests, derived from the spec (§5, §7, §13).

- `check_game`: what the clients of one game saw is one consistent history:
  versions never decrease per client, equal versions mean equal states, every
  step between two consecutive versions is exactly the action in `last`
  (so a pending roll is never rolled again), a player's `last_seq` changes
  only with that player's own operation, no (player, seq) is executed twice,
  and every operation a client got confirmed (RESULT ok) was executed.
- `RingWatcher`: samples STATUS in the background during a test and records
  every converged ring (a cycle of `right` pointers whose `left` pointers are
  the inverse, with no election running) in which more than one server
  considers itself the leader, if it persists over two samples.
"""

from __future__ import annotations

import threading
import time
from typing import Any

from ludo.game import rules
from tests.harness import Cluster, Status, TestClient


# ------------------------------------------------------------------ game history

def _public(state: dict[str, Any]) -> dict[str, Any]:
    """The part of a STATE that every GM must report identically (`present` is per GM)."""
    players = [{k: v for k, v in p.items() if k != "present"} for p in state["players"]]
    return {**state, "players": players}


def history(clients: list[TestClient]) -> dict[int, dict[str, Any]]:
    """version -> state, from everything the clients saw; asserts per-client order and agreement."""
    by_version: dict[int, dict[str, Any]] = {}
    for client in clients:
        versions = [s["version"] for s in client.states()]
        assert versions == sorted(versions), f"{client.core.name} saw a version decrease: {versions}"
        for msg in client.states():
            state = _public(msg["state"])
            seen = by_version.setdefault(msg["version"], state)
            assert seen == state, (f"two different states at version {msg['version']}:\n"
                                   f"{seen}\n{state}")
    return by_version


def check_game(clients: list[TestClient]) -> dict[int, dict[str, Any]]:
    """All safety properties of one game's history (see module docstring). Returns the history."""
    by_version = history(clients)
    executed: dict[tuple[int, int], int] = {}
    for version in sorted(by_version):
        state = by_version[version]
        last = state["last"]
        if last is not None and last["seq"] is not None:
            key = (last["player"], last["seq"])
            assert key not in executed, f"operation {key} executed at versions {executed[key]} and {version}"
            executed[key] = version
        before = by_version.get(version - 1)
        if before is None:
            continue
        # the step v-1 -> v is exactly the action in `last`
        expected = rules.from_dict(before)
        if last["action"] == "roll":
            assert before["phase"] == rules.AWAIT_ROLL, f"version {version}: rolled again in {before['phase']}"
            expected = rules.apply_roll(expected, last["value"])
        else:  # a move uses the pending roll of version v-1 (raises RuleError if illegal)
            expected = rules.apply_move(expected, last["piece"])
        want = rules.to_dict(expected)
        assert {k: state[k] for k in want} == want, f"invalid step to version {version}"
        # last_seq changes only for the player who acted, to the seq of the action
        for old, new in zip(before["players"], state["players"], strict=True):
            if last["seq"] is not None and new["player_id"] == last["player"]:
                assert new["last_seq"] == last["seq"], f"version {version}: last_seq not updated"
            else:
                assert new["last_seq"] == old["last_seq"], f"version {version}: last_seq of {old['name']} changed"
    # last_seq never decreases along the versions
    for pid in range(len(next(iter(by_version.values()))["players"])):
        seqs = [by_version[v]["players"][pid]["last_seq"] for v in sorted(by_version)]
        assert seqs == sorted(seqs), f"last_seq of player {pid} decreased: {seqs}"
    # every confirmed operation was executed (it is in the GM's at-most-once record)
    final = by_version[max(by_version)]
    for client in clients:
        pid = client.core.player_id
        for result in client.find("result", lambda m: m.get("ok")):
            assert final["players"][pid]["last_seq"] >= result["seq"], \
                f"{client.core.name}: confirmed seq {result['seq']} is not in the game"
            assert (pid, result["seq"]) in executed or _gap_before(by_version, pid, result["seq"]), \
                f"{client.core.name}: confirmed seq {result['seq']} never executed"
    return by_version


def _gap_before(by_version: dict[int, dict[str, Any]], pid: int, seq: int) -> bool:
    """True if no client saw the version that executed (pid, seq): it lies in a gap of
    the observed versions (e.g. confirmed while the clients were reconnecting)."""
    versions = sorted(by_version)
    for a, b in zip(versions, versions[1:], strict=False):
        if b > a + 1 and by_version[a]["players"][pid]["last_seq"] < seq <= by_version[b]["players"][pid]["last_seq"]:
            return True
    return False


def max_version(clients: list[TestClient]) -> int:
    return max((s["version"] for c in clients for s in c.states()), default=-1)


def finish(clients: list[TestClient], game_id: str, timeout: float = 180) -> dict[int, dict[str, Any]]:
    """Wait until every client has seen the end of the game, then check its history."""
    for client in clients:
        client.wait_for("done", timeout=timeout)
        assert client.core.assignment["game_id"] == game_id
        assert client.find("crashed") == []
    by_version = check_game(clients)
    final = by_version[max(by_version)]
    assert final["phase"] == rules.FINISHED and final["winner"] is not None
    return by_version


# ------------------------------------------------------------------ ring watcher

def leader_conflicts(status: Status) -> list[frozenset[str]]:
    """Converged rings in `status` in which more than one server claims to be the leader."""
    conflicts = []
    in_ring = {u: s for u, s in status.items() if s["state"] == "in_ring"}
    cycles: set[tuple[str, ...]] = set()
    for start in in_ring:
        path, node = [], start
        while node in in_ring and node not in path:
            path.append(node)
            node = in_ring[node]["right"]
        if node in path:  # nodes before the cycle (e.g. a zombie pointing into the ring) are not in it
            cycle = path[path.index(node):]
            cycles.add(tuple(cycle[cycle.index(min(cycle)):] + cycle[:cycle.index(min(cycle))]))
    for cycle in sorted(cycles):
        if any(in_ring[in_ring[u]["right"]]["left"] != u for u in cycle):
            continue  # the ring is being changed
        if any(in_ring[u]["participant"] for u in cycle):
            continue  # an election is running: not converged
        claims = frozenset(u for u in cycle if in_ring[u]["leader"] == u)
        if len(claims) > 1:
            conflicts.append(claims)
    return conflicts


class RingWatcher:
    """Samples STATUS in a background thread; `check()` fails if a split brain persisted."""

    def __init__(self, cluster: Cluster, interval: float = 0.2) -> None:
        self.cluster = cluster
        self.interval = interval
        self.samples = 0
        self.violations: list[tuple[float, frozenset[str]]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        previous: set[frozenset[str]] = set()
        while not self._stop.is_set():
            current = set(leader_conflicts(self.cluster.status(wait=0.3)))
            self.samples += 1
            for claims in current & previous:
                self.violations.append((time.time(), claims))
            previous = current
            self._stop.wait(self.interval)

    def check(self) -> None:
        self._stop.set()
        self._thread.join(5)
        assert self.samples > 0
        assert not self.violations, f"more than one leader in one ring: {self.violations[:3]}"
