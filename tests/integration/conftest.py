import pytest

from tests.harness import Clients, Cluster


@pytest.fixture
def cluster(tmp_path):
    """A fresh cluster per test; all its processes are killed at the end, also on failure."""
    c = Cluster(tmp_path)
    try:
        yield c
    finally:
        c.close()


@pytest.fixture
def clients(cluster):
    """In-process clients of the test's cluster; all are stopped at the end."""
    c = Clients(cluster)
    try:
        yield c
    finally:
        c.close()
