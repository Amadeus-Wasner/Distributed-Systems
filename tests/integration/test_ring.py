import pytest


@pytest.mark.parametrize("size", [3, 5])
def test_servers_started_together_form_one_consistent_ring(cluster, size):
    nodes = {cluster.start() for _ in range(size)}
    status = cluster.wait_ring(nodes)
    founders = [e["node"] for e in cluster.find("ring_founded")]
    assert len(founders) == 1, "exactly one server founds the ring"
    assert {s["leader"] for s in status.values()} == {founders[0]}


def test_late_server_joins_the_existing_ring(cluster):
    first = {cluster.start(), cluster.start()}
    cluster.wait_ring(first)
    late = cluster.start()
    joined = cluster.wait_for("joined_ring", late)
    assert joined["left"] in first
    status = cluster.wait_ring(first | {late})
    assert cluster.find("ring_founded", late) == []
    assert len({s["leader"] for s in status.values()}) == 1
