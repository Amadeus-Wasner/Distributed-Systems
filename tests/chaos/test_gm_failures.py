"""Chaos: the game master fails while its game runs (spec §5.4, §5.5, §7).

Every test checks the safety properties of `checks.check_game` on everything
the clients saw, that the new GM continued from the newest version the old GM
confirmed, and (with the `watcher` fixture) that no converged ring ever had two
leaders.
"""

import time

import pytest

from ludo.game import rules
from tests.chaos.checks import check_game, finish
from tests.chaos.helpers import (
    GAME, assert_confirmations_backed, assert_no_confirmed_state_lost, drive_to_move,
    replicated_versions, start_game, start_ring, uid, wait_backed_up, wait_new,
)


def test_leader_that_is_also_gm_crashes_election_and_takeover_at_once(cluster, clients, watcher):
    nodes = start_ring(cluster, 4, *GAME)
    leader = max(nodes)
    pair, game_id, gm = start_game(cluster, clients, ("A", "B"), progress=20)
    assert gm == leader  # the leader hosts the first game itself (spec §6 step 4)
    detector = cluster.status()[gm]["right"]

    mark = cluster.mark()
    cluster.kill(gm)
    takeover = cluster.wait_for("game_takeover", detector, since=mark)
    assert takeover["game_id"] == game_id and takeover["from"] == gm
    cluster.wait_for("election_started", detector, since=mark, where=lambda e: e["reason"] == "leader_failed")
    rest = nodes - {gm}
    cluster.wait_ring(rest, leader=max(rest))

    finish(pair, game_id)
    assert_no_confirmed_state_lost(cluster, gm, takeover)
    assert cluster.find("game_finished", since=mark, where=lambda e: e["game_id"] == game_id)[0]["node"] == detector
    assert cluster.find("rejoin", since=mark) == []


def test_gm_crash_between_roll_and_move_reuses_the_pending_roll(cluster, clients, watcher):
    # client_timeout 4 s: the new GM waits that long for the human before its bot plays for
    # him, which gives the client time to find the new GM (the client's timeout must not be shorter)
    nodes = start_ring(cluster, 3, *GAME, "--client-timeout", "4")
    human = clients.start("H", bot=False, client_timeout=4.0)  # the other seat gets a server bot
    gm = human.wait_for("assigned", timeout=30)["gm"]["uuid"]
    holder = cluster.status()[gm]["right"]
    rolled = drive_to_move(human)  # our roll is confirmed, the move is still open
    version, roll = rolled["version"], rolled["state"]["roll"]
    cluster.wait_for("backup_stored", holder, where=lambda e: e["version"] >= version)

    seen = len(human.states())
    mark = cluster.mark()
    cluster.kill(gm)
    takeover = cluster.wait_for("game_takeover", holder, since=mark)
    assert takeover["version"] == version  # nobody can act before our move
    human.wait_for("reconnecting")
    after = wait_new(human, "state", seen)  # the answer of the new GM to our JOIN_GAME
    assert after["version"] >= version
    if after["version"] == version:  # we are back before the new GM's bot plays for us
        assert after["state"]["phase"] == rules.AWAIT_MOVE and after["state"]["roll"] == roll
        results = len(human.find("result"))
        assert human.call(human.core.move, rules.legal_moves(rules.from_dict(after["state"]), roll)[0])
        assert wait_new(human, "result", results)["ok"]
    human.wait_for("state", where=lambda m: m["version"] >= version + 1)

    by_version = check_game([human])  # includes: the step version -> version+1 is a move with `roll`
    assert by_version[version + 1]["last"]["action"] == "move"
    assert by_version[version]["roll"] == roll
    assert_no_confirmed_state_lost(cluster, gm, takeover)
    cluster.wait_ring(nodes - {gm}, leader=max(nodes - {gm}))


def test_server_joins_during_a_game_then_the_gm_crashes(cluster, clients, watcher):
    nodes = start_ring(cluster, 3, *GAME)
    pair, game_id, gm = start_game(cluster, clients, ("A", "B"), progress=10)
    old_holder = cluster.status()[gm]["right"]

    mark = cluster.mark()
    newcomer = cluster.start(uid("00000000"), *GAME)  # lowest UUID: the GM stays the leader
    joined = cluster.wait_for("joined_ring", newcomer, since=mark)
    assert joined["left"] == gm  # a joiner is inserted after the leader, the GM's right changes
    # spec §5.2 step 6, §7.2: the GM re-replicates to its new right, the old holder drops the backup
    cluster.wait_for("backup_stored", newcomer, since=mark, where=lambda e: e["game_id"] == game_id)
    cluster.wait_for("replicated", gm, since=mark, where=lambda e: e["backup"] == newcomer)
    all_nodes = nodes | {newcomer}
    status = cluster.wait_ring(all_nodes, leader=gm)
    assert game_id not in status[old_holder]["backups"]

    mark = cluster.mark()
    cluster.kill(gm)
    takeover = cluster.wait_for("game_takeover", newcomer, since=mark)
    assert takeover["game_id"] == game_id
    rest = all_nodes - {gm}
    cluster.wait_ring(rest, leader=max(rest))
    finish(pair, game_id)
    assert_no_confirmed_state_lost(cluster, gm, takeover)


@pytest.mark.parametrize(("size", "resume"), [(3, "at_once"), (3, "later"), (2, "at_once")])
def test_suspended_gm_is_taken_over_and_the_zombie_confirms_nothing(cluster, clients, watcher, size, resume):
    """`at_once`: resume right after the takeover, while the clients may still be connected to
    the zombie (client_timeout); `later`: after the game has gone on at the new GM."""
    nodes = start_ring(cluster, size, *GAME)
    pair, game_id, gm = start_game(cluster, clients, ("A", "B"), progress=20)
    holder = cluster.status()[gm]["right"]

    mark = cluster.mark()
    cluster.suspend(gm)
    try:
        takeover = cluster.wait_for("game_takeover", holder, since=mark)
        if resume == "later":
            for client in pair:
                client.wait_for("state", where=lambda m: m["version"] > takeover["version"] + 5)
    finally:
        cluster.resume(gm)
    cluster.wait_for("rejoin", gm, since=mark)
    finish(pair, game_id)

    # spec §5.5: the zombie gets no version acknowledged that the new GM does not have. It may
    # still process an acknowledgement its holder sent before the takeover (that version is in
    # the backup), so the check is per version, not by time: everything the old GM ever
    # confirmed is at most the takeover version, and was stored by the holder it named.
    assert_no_confirmed_state_lost(cluster, gm, takeover)
    assert_confirmations_backed(cluster, gm, game_id)
    after_suspend = replicated_versions(cluster, gm, game_id, since=mark)
    assert all(v <= takeover["version"] for v in after_suspend),         f"the zombie confirmed {after_suspend}, beyond the takeover at {takeover['version']}"
    finished = cluster.find("game_finished", where=lambda e: e["game_id"] == game_id)
    assert {e["node"] for e in finished} == {holder}  # the clients ended up at the new GM
    cluster.wait_ring(nodes, leader=max(nodes))  # the zombie rejoined and is the highest UUID again
    assert {e["node"] for e in cluster.find("rejoin", since=mark)} == {gm}


def test_backup_holder_crashes_then_the_gm_right_after_re_replication(cluster, clients, watcher):
    nodes = start_ring(cluster, 4, *GAME)
    pair, game_id, gm = start_game(cluster, clients, ("A", "B"), progress=10)
    status = cluster.status()
    holder = status[gm]["right"]
    next_holder = status[holder]["right"]

    mark = cluster.mark()
    cluster.kill(holder)
    cluster.wait_for("ring_repaired", next_holder, since=mark, where=lambda e: e["dead"] == [holder])
    cluster.wait_for("backup_stored", next_holder, since=mark, where=lambda e: e["game_id"] == game_id)
    cluster.wait_for("replicated", gm, since=mark, where=lambda e: e["backup"] == next_holder)
    assert cluster.find("game_takeover", since=mark) == []

    mark = cluster.mark()
    cluster.kill(gm)  # its new backup holder has not even learned its left2 yet
    takeover = cluster.wait_for("game_takeover", next_holder, since=mark)
    assert takeover["game_id"] == game_id
    rest = nodes - {holder, gm}
    cluster.wait_ring(rest, leader=max(rest))
    finish(pair, game_id)
    assert_no_confirmed_state_lost(cluster, gm, takeover)


def test_suspended_backup_holder_is_replaced_and_the_game_goes_on(cluster, clients, watcher):
    """A zombie backup holder: the GM must not count its late acknowledgements (spec §7.2)."""
    nodes = start_ring(cluster, 3, *GAME)
    pair, game_id, gm = start_game(cluster, clients, ("A", "B"), progress=10)
    status = cluster.status()
    holder = status[gm]["right"]
    next_holder = status[holder]["right"]

    mark = cluster.mark()
    cluster.suspend(holder)
    try:
        cluster.wait_for("ring_repaired", next_holder, since=mark, where=lambda e: holder in e["dead"])
        cluster.wait_for("replicated", gm, since=mark, where=lambda e: e["backup"] == next_holder)
    finally:
        cluster.resume(holder)
    cluster.wait_for("rejoin", holder, since=mark)
    finish(pair, game_id)
    assert cluster.find("game_takeover", since=mark) == []
    # In the GM's own event order (one process, so no clock comparison): once its right is the
    # new holder, no confirmation counts the zombie, until the zombie may become its right again
    # after rejoining. And every confirmation was stored by the holder it names.
    own = cluster.events_of(gm, since=mark)
    assert any(e["event"] == "neighbours" and e["right"] == next_holder for e in own)
    right = holder
    for e in own:
        if e["event"] == "neighbours":
            right = e["right"]
        elif e["event"] == "replicated" and e["game_id"] == game_id and right == next_holder:
            assert e["backup"] == next_holder, f"confirmation of version {e['version']} counted the zombie"
    assert_confirmations_backed(cluster, gm, game_id)
    cluster.wait_ring(nodes, leader=max(nodes))


def test_burst_of_joins_during_a_game_then_the_gm_crashes(cluster, clients, watcher):
    """Three servers start at the same time while a game runs (R-1): they all join next to
    the leader, which is the GM, so its right changes several times in a row."""
    nodes = start_ring(cluster, 2, *GAME)
    pair, game_id, gm = start_game(cluster, clients, ("A", "B"), progress=10)
    mark = cluster.mark()
    joiners = {cluster.start(uid("0000000" + str(i)), *GAME) for i in range(3)}  # below the GM
    all_nodes = nodes | joiners
    status = cluster.wait_ring(all_nodes, leader=gm, timeout=30)
    holder = wait_backed_up(cluster, gm, game_id)
    assert holder == status[gm]["right"]
    # only the GM's current right holds the game (spec §7.2: stale backups are dropped)
    assert [u for u, s in cluster.status().items() if game_id in s["backups"]] == [holder]

    mark = cluster.mark()
    cluster.kill(gm)
    takeover = cluster.wait_for("game_takeover", holder, since=mark)
    rest = all_nodes - {gm}
    cluster.wait_ring(rest, leader=max(rest))
    finish(pair, game_id)
    assert_no_confirmed_state_lost(cluster, gm, takeover)


def test_operation_executed_but_not_confirmed_before_the_gm_crash_is_not_executed_again(cluster, clients, watcher):
    """The GM executes a ROLL and its backup holder stores it, but the GM crashes before it
    processes the BACKUP_ACK: the client never got a confirmation. The holder takes over with
    the change, and the client's re-sent ROLL (same seq) is answered as a duplicate (§7.1, §7.3).

    How the precondition is established: the holder is suspended (it is slow, not suspected:
    hb_timeout is raised to 4 s for this test), the client rolls, then the GM is suspended too
    and the holder resumed. The holder's `backup_stored` of the new version proves that the GM
    executed the roll and replicated it; the GM, still suspended, cannot have confirmed it. Then
    the GM is killed. If the holder never stores the version, the test fails with a message
    saying the scenario was not set up (instead of testing something else)."""
    timing = ("--hb-timeout", "4", "--client-timeout", "4")
    nodes = start_ring(cluster, 3, *GAME, *timing)
    human = clients.start("H", bot=False, client_timeout=4.0)
    assigned = human.wait_for("assigned", timeout=30)
    gm, pid = assigned["gm"]["uuid"], assigned["player_id"]
    holder = cluster.status()[gm]["right"]
    start = human.wait_for("state")  # version 0: seat 0 (us, first in the lobby) has to roll
    assert start["state"]["turn"] == pid and start["state"]["phase"] == rules.AWAIT_ROLL
    version = start["version"] + 1

    mark = cluster.mark()
    cluster.suspend(holder)
    try:
        assert human.call(human.core.roll)
        # Give the GM time to execute the roll and send the backup into the holder's socket.
        # Not an assertion: the precondition is checked below with the holder's own event.
        time.sleep(1.0)
        cluster.suspend(gm)
    finally:
        cluster.resume(holder)
    try:
        cluster.wait_for("backup_stored", holder, since=mark, timeout=10,
                         where=lambda e: e["game_id"] == assigned["game_id"] and e["version"] == version)
    except AssertionError as exc:
        raise AssertionError("scenario not established: the holder never stored the executed roll "
                             f"(version {version}) before the GM was stopped") from exc
    assert replicated_versions(cluster, gm, assigned["game_id"], since=mark) == []  # GM confirmed nothing
    cluster.kill(gm)  # it never processes the holder's BACKUP_ACK
    assert human.find("result") == []  # the client never got a confirmation

    takeover = cluster.wait_for("game_takeover", holder, since=mark, timeout=30)
    assert takeover["version"] == version  # the unconfirmed roll survived in the backup
    result = human.wait_for("result", timeout=30)  # the answer to the re-sent ROLL
    assert result["ok"] and result["seq"] == 1
    human.wait_for("state", where=lambda m: m["version"] >= version)

    by_version = check_game([human])  # the roll (pid, 1) is in the history exactly once
    rolls = [v for v, s in by_version.items() if (s["last"] or {}).get("seq") == 1]
    assert rolls == [version]
    assert cluster.find("rejoin", since=mark) == []
    cluster.wait_ring(nodes - {gm}, leader=max(nodes - {gm}), timeout=30)
