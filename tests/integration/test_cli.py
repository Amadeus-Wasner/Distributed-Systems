"""The terminal client as a process: a full game of bot clients, and a crashed client
that is replaced by a bot and comes back with --rejoin (spec §7.1, §9)."""

from tests.harness import check_history
from tests.integration.test_game import GAME, start_ring

BOT = ("--bot", "--bot-delay", "0.05")


def test_cli_bot_clients_play_a_game_to_the_end(cluster):
    start_ring(cluster, 2, *GAME)
    alice = cluster.start_client("Alice", *BOT)
    bob = cluster.start_client("Bob", *BOT)
    cluster.wait_for("game_finished", timeout=120)
    assert alice.wait(30) == 0 and bob.wait(30) == 0
    for name in ("Alice", "Bob"):
        output = cluster.client_output(name)
        assert "you play" in output and "winner:" in output


def test_killed_client_is_played_by_a_bot_and_rejoins_with_its_token(cluster, clients, tmp_path):
    start_ring(cluster, 2, *GAME)
    token = str(tmp_path / "alice.json")
    cluster.start_client("Alice", *BOT, "--token-file", token)
    cluster.wait_for("lobby_player", where=lambda e: e["name"] == "Alice")
    bob = clients.start("Bob")
    bob.wait_for("state", where=lambda m: m["version"] >= 20, timeout=60)
    alice = 0  # Alice joined the lobby first

    mark = cluster.mark()
    cluster.kill("client-Alice")
    cluster.wait_for("player_absent", since=mark, where=lambda e: e["player"] == alice)
    seen = bob.states()[-1]["version"]
    # the GM's bot plays for Alice: an action of hers without a seq
    bob.wait_for("state", where=lambda m: m["version"] > seen and m["state"]["last"]["player"] == alice
                 and m["state"]["last"]["seq"] is None)

    mark = cluster.mark()
    rejoined = cluster.start_client("Alice", *BOT, "--token-file", token, "--rejoin")
    cluster.wait_for("player_present", since=mark, where=lambda e: e["player"] == alice)
    seen = bob.states()[-1]["version"]
    # Alice plays again herself, continuing her sequence numbers
    bob.wait_for("state", where=lambda m: m["version"] > seen and m["state"]["last"]["player"] == alice
                 and m["state"]["last"]["seq"] is not None)
    bob.wait_for("done", timeout=120)
    assert rejoined.wait(30) == 0
    check_history([bob])
