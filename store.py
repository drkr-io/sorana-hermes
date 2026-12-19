"""The plugin's resume state, kept across gateway restarts.

Sorana keeps a Session through its grace window while no Agent is
connected; when the gateway comes back, the plugin resumes it. The last
handled seq of each Session lives in sorana_client's ``FileStore``
(``seqs.json``); this file (``calls.json``) keeps what the plugin needs to
carry the call on: its Matrix room and thread, its Hermes session keys,
the Turns it already dispatched, and the first-turn note.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class CallRecord:
    room_id: str
    caller: str = ""
    thread_root: str = ""
    # Hermes session keys of the call's thread and of the DM it started from.
    thread_key: str = ""
    dm_key: str = ""
    # The first-turn note, until the first turn has taken it.
    opening: str = ""
    # Turn ID -> committed transcript revision already handed to Hermes.
    dispatched: dict[str, int] = field(default_factory=dict)


class CallStore:
    """``calls.json``: Session ID -> CallRecord, rewritten atomically."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        self._calls: dict[str, CallRecord] = {}
        try:
            raw: dict[str, Any] = json.loads(self.path.read_text())
        except FileNotFoundError:
            raw = {}
        for sid, rec in raw.get("calls", {}).items():
            fields = {k: v for k, v in rec.items() if k in CallRecord.__dataclass_fields__}
            self._calls[sid] = CallRecord(**fields)

    def get(self, session_id: str) -> CallRecord | None:
        return self._calls.get(session_id)

    def put(self, session_id: str, record: CallRecord) -> None:
        self._calls[session_id] = record
        self._save()

    def save(self) -> None:
        """Writes the records after an in-place change."""
        self._save()

    def remove(self, session_id: str) -> None:
        if self._calls.pop(session_id, None) is not None:
            self._save()

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data = json.dumps({"calls": {sid: asdict(r) for sid, r in self._calls.items()}}, indent=1)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".calls-")
        try:
            with os.fdopen(fd, "w") as f:
                f.write(data)
            os.replace(tmp, self.path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
