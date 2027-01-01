import pytest

from winslow_django.store import DatabaseStateStore


@pytest.fixture
def store(transactional_db):
    """The store writes on its own threads, so its rows need a real commit."""
    return DatabaseStateStore(None)
