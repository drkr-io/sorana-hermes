"""A pytest plugin (loaded with ``-p plugin_root``) that collects the
repository root as a plain directory.

The root is the Hermes plugin package: Hermes loads its ``__init__.py``
with relative imports, which fail when pytest imports it standalone as a
test package. Tests load it through ``hermes_stub.load_plugin`` instead.
"""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def pytest_collect_directory(path: Path, parent: pytest.Collector) -> pytest.Collector | None:
    if path == ROOT:
        return pytest.Dir.from_parent(parent, path=path)
    return None
