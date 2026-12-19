"""Ring hours, settings and the model-only notes."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from hermes_stub import load_plugin
from sorana_client import v1

load_plugin()
from hermes_plugins.sorana_hermes import snapshot  # noqa: E402
from hermes_plugins.sorana_hermes.ring_hours import RingHours  # noqa: E402
from hermes_plugins.sorana_hermes.settings import Settings  # noqa: E402


def at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, 15, hour, minute, tzinfo=UTC)


def test_ring_hours_in_their_time_zone() -> None:
    hours = RingHours.parse("09:00", "22:00", "America/New_York")  # UTC-5 in January
    assert hours.refusal(at(14)) is None  # 09:00 local
    refused = hours.refusal(at(13, 59))
    assert refused is not None
    assert "08:59 in America/New_York" in refused
    assert hours.refusal(at(13, 59), user_request="wake me at 9") is None


def test_ring_hours_across_midnight() -> None:
    hours = RingHours.parse("22:00", "02:00", "UTC")
    assert hours.refusal(at(23)) is None
    assert hours.refusal(at(1, 59)) is None
    assert hours.refusal(at(2)) is not None


def test_settings_from_plugin_config() -> None:
    config = {"call_user": "@user:example.org", "ring_hours_timezone": "Europe/Paris", "snapshot_turns": 3}
    s = Settings.load(lambda key, default: config.get(key, default))
    assert s.call_user == "@user:example.org"
    assert s.ring_hours.zone.key == "Europe/Paris"
    assert s.snapshot_turns == 3
    assert s.greeting == "Hey! What's up?"
    with pytest.raises(ValueError, match="ca_file"):
        Settings.load(lambda key, default: {"address": "sorana:7443"}.get(key, default))


def msg(role: str, content: object) -> dict[str, object]:
    return {"role": role, "content": content}


def test_snapshot_takes_the_last_turns_without_tool_traffic() -> None:
    transcript = [
        msg("user", "zero"),
        msg("assistant", "one"),
        msg("user", "second"),
        {"role": "assistant", "content": None, "tool_calls": [{"id": "x"}]},
        msg("tool", "tool output"),
        msg("assistant", [{"type": "text", "text": "two"}]),
        msg("user", "third"),
        msg("assistant", "three"),
    ]
    snap = snapshot.dm_snapshot(transcript, turns=2, tokens=2000)
    assert snap.endswith("User: second\nAssistant: two\nUser: third\nAssistant: three")
    assert "zero" not in snap
    assert "tool output" not in snap


def test_snapshot_drops_oldest_lines_over_budget() -> None:
    transcript = [msg("user", "a" * 30), msg("assistant", "b" * 30), msg("user", "recent")]
    snap = snapshot.dm_snapshot(transcript, turns=6, tokens=14)  # 56 characters: the last two lines
    assert "a" * 30 not in snap
    assert snap.endswith("Assistant: " + "b" * 30 + "\nUser: recent")


def test_snapshot_prefers_the_newest_compaction_summary() -> None:
    transcript = [
        msg("user", "[CONTEXT COMPACTION] old summary"),
        msg("user", "[CONTEXT COMPACTION] new summary"),
        msg("user", "after"),
        msg("assistant", "reply"),
    ]
    snap = snapshot.dm_snapshot(transcript, turns=6, tokens=2000)
    assert "new summary" in snap
    assert "old summary" not in snap
    assert "after" not in snap


def test_heard_notes() -> None:
    report = v1.DeliveryReport(
        heard_prefix="It will rain ",
        unheard_remainder="tomorrow afternoon.",
        confidence=v1.HEARD_CONFIDENCE_TIMESTAMPED,
    )
    note = snapshot.heard_note("It will rain tomorrow afternoon.", report)
    assert "«It will rain»" in note
    assert "«tomorrow afternoon.»" in note
    assert "word timings" in note
    assert "heard none" in snapshot.heard_note("Hello.", None)
