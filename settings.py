"""The plugin's settings: ``plugins.entries.sorana-hermes.settings`` in Hermes's config."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .ring_hours import RingHours


@dataclass(frozen=True)
class Settings:
    socket: str = ""
    address: str = ""
    ca_file: str = ""
    cert_file: str = ""
    key_file: str = ""
    server_name: str = ""
    greeting: str = "Hey! What's up?"
    language: str = ""
    call_user: str = ""
    ring_hours: RingHours = field(default_factory=lambda: RingHours.parse("09:00", "22:00", "UTC"))
    snapshot_turns: int = 6
    snapshot_tokens: int = 2000
    backchannel_kinds: tuple[str, ...] = ()

    @classmethod
    def load(cls, get: Callable[[str, Any], Any]) -> Settings:
        """Reads every setting through ``get(key, default)``, which is
        ``ctx.get_config``; raises ValueError for a value it cannot use."""
        d = cls()

        def text(key: str, default: str) -> str:
            return str(get(key, default) or "").strip()

        def number(key: str, default: int) -> int:
            value = int(get(key, default))
            if value < 0:
                raise ValueError(f"{key} must not be negative")
            return value

        mtls = {k: text(k, "") for k in ("address", "ca_file", "cert_file", "key_file")}
        if mtls["address"] and not all(mtls.values()):
            raise ValueError("address needs ca_file, cert_file and key_file")
        return cls(
            socket=text("socket", d.socket),
            server_name=text("server_name", d.server_name),
            greeting=str(get("greeting", d.greeting) or "").strip(),
            language=text("language", d.language),
            call_user=text("call_user", d.call_user),
            ring_hours=RingHours.parse(
                text("ring_hours_start", "09:00"),
                text("ring_hours_end", "22:00"),
                text("ring_hours_timezone", "UTC"),
            ),
            snapshot_turns=number("snapshot_turns", d.snapshot_turns),
            snapshot_tokens=number("snapshot_tokens", d.snapshot_tokens),
            backchannel_kinds=tuple(k.strip() for k in text("backchannel_kinds", "").split(",") if k.strip()),
            **mtls,
        )
