import pytest


@pytest.mark.parametrize("size", [3, 5])
def test_servers_agree_on_the_maximum_uuid_as_leader(cluster, size):
    nodes = {cluster.start() for _ in range(size)}
    cluster.wait_ring(nodes, leader=max(nodes))


@pytest.mark.parametrize("joiner", ["0" * 32, "f" * 32], ids=["lowest", "highest"])
def test_joining_server_triggers_an_election(cluster, joiner):
    nodes = {cluster.start() for _ in range(3)}
    cluster.wait_ring(nodes, leader=max(nodes))
    mark = cluster.mark()
    cluster.start(joiner)
    cluster.wait_for("election_started", joiner, since=mark, where=lambda e: e["reason"] == "join")
    everyone = nodes | {joiner}
    cluster.wait_ring(everyone, leader=max(everyone))
    changed = {e["node"] for e in cluster.find("leader_elected", since=mark, where=lambda e: e["leader"] == joiner)}
    assert changed == (everyone if joiner == max(everyone) else set())
