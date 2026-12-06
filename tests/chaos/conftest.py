import pytest

from tests.chaos.checks import RingWatcher
from tests.integration.conftest import clients, cluster  # noqa: F401  (fixtures)


@pytest.fixture
def watcher(cluster):  # noqa: F811
    """Watches the whole test for a split brain: more than one leader in one converged ring."""
    w = RingWatcher(cluster)
    try:
        yield w
    finally:
        w.check()
