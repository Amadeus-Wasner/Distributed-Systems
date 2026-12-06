import pytest

from tests.harness import Cluster


@pytest.fixture
def cluster(tmp_path):
    """A fresh cluster per test; all its processes are killed at the end, also on failure."""
    c = Cluster(tmp_path)
    try:
        yield c
    finally:
        c.close()
