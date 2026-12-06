def test_single_server_founds_a_one_node_ring(cluster):
    node = cluster.start()
    cluster.wait_for("ring_founded", node)
    cluster.wait_for("leader_elected", node, where=lambda e: e["leader"] == node)
    status = cluster.wait_ring({node}, leader=node)
    assert status[node]["left"] == status[node]["right"] == node


def test_clusters_with_different_names_do_not_see_each_other(cluster, tmp_path):
    from tests.harness import Cluster

    other = Cluster(tmp_path)
    other.port = cluster.port  # same discovery port, different cluster name
    try:
        a = cluster.start()
        b = other.start()
        cluster.wait_for("ring_founded", a)
        other.wait_for("ring_founded", b)
        assert set(cluster.status()) == {a}
        assert set(other.status()) == {b}
    finally:
        other.close()
