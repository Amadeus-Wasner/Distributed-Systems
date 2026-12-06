"""Primary-backup replication of games: crash of the GM and of the backup holder (spec §7.2, §7.3)."""

from tests.integration.test_game import GAME, assert_finished, start_ring

PROGRESS = 30  # kill a server only after the game has made this many changes


def start_game(cluster, clients):
    """A 3-server ring and a game of two bot clients; returns (clients, game_id, gm, backup holder)."""
    nodes = start_ring(cluster, 3, *GAME)
    pair = [clients.start("A"), clients.start("B")]
    assigned = cluster.wait_for("game_assigned", max(nodes))
    game_id, gm = assigned["game_id"], assigned["gm"]
    holder = cluster.status()[gm]["right"]
    cluster.wait_for("backup_stored", holder, where=lambda e: e["game_id"] == game_id)
    pair[0].wait_for("state", where=lambda m: m["version"] >= PROGRESS, timeout=60)
    return pair, game_id, gm, holder


def test_killing_the_gm_moves_the_game_to_its_backup_holder(cluster, clients):
    pair, game_id, gm, holder = start_game(cluster, clients)
    assert game_id in cluster.status()[holder]["backups"]
    mark = cluster.mark()
    cluster.kill(gm)

    takeover = cluster.wait_for("game_takeover", holder, since=mark)
    assert takeover["game_id"] == game_id and takeover["from"] == gm
    for client in pair:
        client.wait_for("reconnecting")
    assert_finished(pair, game_id)  # includes: versions never decrease, no move lost or doubled
    cluster.wait_for("game_finished", holder, since=mark)
    # the clients saw the game continue at the new GM from where it was
    seen_after = [s["version"] for s in pair[0].states() if s["version"] >= takeover["version"]]
    assert seen_after and seen_after[-1] > takeover["version"]


def test_killing_the_backup_holder_makes_the_gm_replicate_to_its_new_right(cluster, clients):
    pair, game_id, gm, holder = start_game(cluster, clients)
    new_holder = cluster.status()[holder]["right"]
    mark = cluster.mark()
    cluster.kill(holder)

    cluster.wait_for("backup_stored", new_holder, since=mark, where=lambda e: e["game_id"] == game_id)
    cluster.wait_for("replicated", gm, since=mark, where=lambda e: e["backup"] == new_holder)
    assert_finished(pair, game_id)
    assert cluster.find("game_takeover", since=mark) == []
    for client in pair:
        assert client.find("reconnecting") == []  # the GM was never lost
