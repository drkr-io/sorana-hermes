from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from hermes_stub import Hermes


@pytest.fixture
def hermes(tmp_path: Path) -> Iterator[Hermes]:
    """Stub Hermes modules, installed for the test only."""
    stub = Hermes(tmp_path / "hermes-data")
    stub.install()
    try:
        yield stub
    finally:
        stub.uninstall()
