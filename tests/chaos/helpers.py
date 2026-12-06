"""Building blocks of the chaos scenarios: rings, games, manual turns, replication checks."""

from __future__ import annotations

import time
import uuid
from typing import Any

from ludo.game import rules
from tests.harness import Cluster, TestClient

GAME = ("--game-size", "2")


def uid(prefix: str = "") -> str:
    """A node UUID starting with `prefix`, to fix its place in the UUID order."""
    return (prefix + uuid.uuid4().hex)[:32]


def start_ring(cluster: Cluster, size: int, *args: str) -> set[str]:
    nodes = {cluster.start(None, *args) for _ in range(size)}
    cluster.wait_ring(nodes, leader=max(nodes))
    return nodes


def ring_order(cluster: Cluster, start: str) -> list[str]:
    """The servers in `right` order, beginning with `start`."""
    status = cluster.status()
    order, node = [start], status[start]["right"]
    while node != start:
        order.append(node)
        node = status[node]["right"]
    return order


def start_game(cluster: Cluster, clients: Any, names: tuple[str, str], *,
               progress: int = 10, delay: float = 0.05) -> tuple[list[TestClient], str, str]:
    """Two bot clients play one game; returns (clients, game_id, gm) once the game has made
    `progress` changes and its backup holder holds it."""
    pair = [clients.start(names[0], delay=delay), clients.start(names[1], delay=delay)]
    assigned = [client.wait_for("assigned", timeout=30) for client in pair]
    assert assigned[0]["game_id"] == assigned[1]["game_id"]
    game_id, gm = assigned[0]["game_id"], assigned[0]["gm"]["uuid"]
    cluster.wait_for("backup_stored", where=lambda e: e["game_id"] == game_id and e["gm"] == gm)
    pair[0].wait_for("state", where=lambda m: m["version"] >= progress, timeout=60)
    return pair, game_id, gm


def replicated_versions(cluster: Cluster, gm: str, game_id: str, since: int = 0) -> list[int]:
    """Versions the GM confirmed (it emits `replicated` only after the BACKUP_ACK, spec §7.1)."""
    return [e["version"] for e in cluster.find("replicated", gm, since=since, where=lambda e: e["game_id"] == game_id)]


def assert_no_confirmed_state_lost(cluster: Cluster, old_gm: str, takeover: dict[str, Any]) -> None:
    """The new GM continues from at least the newest version the old GM confirmed (spec §7.1, §7.2)."""
    confirmed = replicated_versions(cluster, old_gm, takeover["game_id"])
    assert confirmed, "the old GM confirmed nothing"
    assert takeover["version"] >= max(confirmed), \
        f"takeover at version {takeover['version']}, but the old GM confirmed {max(confirmed)}"


def assert_confirmations_backed(cluster: Cluster, gm: str, game_id: str, since: int = 0) -> None:
    """Every version the GM confirmed with backup holder X was stored by X first (spec §7.1:
    confirm only after BACKUP_ACK; §7.2: the holder acknowledges the version it holds). Compares
    versions, not timestamps of different processes."""
    stored: dict[str, int] = {}
    for e in cluster.find("backup_stored", since=since, where=lambda e: e["game_id"] == game_id and e["gm"] == gm):
        stored[e["node"]] = max(stored.get(e["node"], -1), e["version"])
    for e in cluster.find("replicated", gm, since=since, where=lambda e: e["game_id"] == game_id):
        if e["backup"] is not None:
            assert stored.get(e["backup"], -1) >= e["version"],                 f"{gm[:8]} confirmed version {e['version']} with backup {e['backup'][:8]}, which never stored it"


def wait_backed_up(cluster: Cluster, gm: str, game_id: str, timeout: float = 20) -> str:
    """Wait until the GM's current right holds the game (or the GM is alone); returns the holder."""
    deadline = time.monotonic() + timeout
    while True:
        status = cluster.status()
        right = status.get(gm, {}).get("right")
        if right == gm:
            return gm
        if right is not None and game_id in status.get(right, {}).get("backups", []):
            return right
        assert time.monotonic() < deadline, f"game {game_id} of {gm[:8]} not backed up at {right}"


# ----------------------------------------------------------------- manual play

def core_state(client: TestClient) -> tuple[dict[str, Any] | None, int, dict[str, Any] | None]:
    core = client.core
    return client.call(lambda: (core.view, core.version, core.pending))


def drive_to_move(client: TestClient, timeout: float = 90) -> dict[str, Any]:
    """Play a manual client (bot=False): roll whenever it is its turn, until its roll was
    confirmed and it has to move. Returns that STATE message (as the client recorded it)."""
    deadline = time.monotonic() + timeout
    pid = client.core.player_id
    while time.monotonic() < deadline:
        view, version, pending = core_state(client)
        if view is not None and view["turn"] == pid and pending is None:
            if view["phase"] == rules.AWAIT_MOVE:
                return client.wait_for("state", where=lambda m: m["version"] == version)
            if view["phase"] == rules.AWAIT_ROLL:
                client.call(client.core.roll)
        time.sleep(0.02)  # polling only; no assertion depends on it
    raise AssertionError(f"{client.core.name} never had to move")


def wait_new(client: TestClient, kind: str, seen: int, timeout: float = 20) -> dict[str, Any]:
    """The first event of `kind` after the first `seen` ones."""
    client.wait_for(kind, where=lambda _: len(client.find(kind)) > seen, timeout=timeout)
    return client.find(kind)[seen]
