"""Model-only context for a call: the DM snapshot and heard-text notes.

Both reach the model through ``pre_llm_call``, which appends them to the
turn's user message for the model only; the user's text stays as said.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from sorana_client import v1

#: Rough characters per token, for the snapshot budget.
CHARS_PER_TOKEN = 4

_COMPACTION_PREFIXES = ("[CONTEXT COMPACTION", "[CONTEXT SUMMARY]")


def message_text(message: dict[str, Any]) -> str:
    """The text of an OpenAI-format message; non-text parts are skipped."""
    content = message.get("content")
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts = [p.get("text", "") for p in content if isinstance(p, dict) and p.get("type") == "text"]
        return "\n".join(p for p in parts if p).strip()
    return ""


def is_compaction_summary(message: dict[str, Any]) -> bool:
    try:
        from session_rules.turns import is_compaction_summary_message
    except ImportError:
        return message_text(message).startswith(_COMPACTION_PREFIXES)
    return bool(is_compaction_summary_message(message))


def dm_snapshot(transcript: Sequence[dict[str, Any]], *, turns: int, tokens: int) -> str:
    """What the call's first turn is told about the DM conversation: its
    newest compaction summary if it has one, otherwise its last ``turns``
    turns, oldest dropped first to stay within ``tokens``. Empty when there
    is nothing to tell."""
    budget = tokens * CHARS_PER_TOKEN
    if budget <= 0:
        return ""
    for message in reversed(transcript):
        if is_compaction_summary(message):
            summary = message_text(message)
            if len(summary) > budget:
                summary = summary[: budget - 1] + "…"
            return "Summary of your conversation with the user in the Matrix DM so far:\n" + summary
    lines = _recent_turns(transcript, turns)
    kept: list[str] = []
    used = 0
    for line in reversed(lines):
        if used + len(line) + 1 > budget:
            break
        kept.append(line)
        used += len(line) + 1
    if not kept:
        return ""
    kept.reverse()
    return "The latest turns of your conversation with the user in the Matrix DM (oldest first):\n" + "\n".join(kept)


def _recent_turns(transcript: Sequence[dict[str, Any]], turns: int) -> list[str]:
    """``User:``/``Assistant:`` lines of the last ``turns`` user turns,
    without tool traffic."""
    if turns <= 0:
        return []
    starts = [i for i, m in enumerate(transcript) if m.get("role") == "user" and message_text(m)]
    if not starts:
        return []
    lines = []
    for m in transcript[starts[-turns] if len(starts) >= turns else starts[0] :]:
        role = m.get("role")
        text = message_text(m)
        if not text or role not in ("user", "assistant"):
            continue
        lines.append(f"{'User' if role == 'user' else 'Assistant'}: {text}")
    return lines


LIVE_CALL_CONTEXT = (
    "[Voice call: You're on a live voice call. Your reply is spoken aloud. "
    "For everyday conversation, don't overthink it. Answer promptly in one or two short, "
    "natural sentences, then leave room for the caller. Lead with the answer, not a preamble. "
    "Match their language and tone. If they interrupt or correct you, follow their latest words. "
    "If you misheard something important, ask one brief question. Avoid Markdown and long lists. "
    "Take time to verify facts or actions when needed; never guess just to be fast.]"
)


_CONFIDENCE = {
    v1.HEARD_CONFIDENCE_COMPLETE: "certain",
    v1.HEARD_CONFIDENCE_TIMESTAMPED: "from word timings",
    v1.HEARD_CONFIDENCE_INTERPOLATED: "estimated",
}


def heard_note(text: str, report: v1.DeliveryReport | None) -> str:
    """The note telling the model how much of a spoken reply the user heard.
    ``text`` is what was sent to Sorana; without a Delivery report none of
    its audio was published."""
    if report is None:
        return f"[Voice call: the user heard none of your reply «{_clip(text)}»; it was cut off before it was spoken.]"
    how = _CONFIDENCE.get(report.confidence, "estimated")
    if not report.heard_prefix:
        return f"[Voice call: the user heard none of your reply «{_clip(text)}» ({how}).]"
    return (
        f"[Voice call: the user heard only the start of your reply ({how}): «{report.heard_prefix.strip()}». "
        f"They did not hear: «{_clip(report.unheard_remainder.strip())}».]"
    )


#: |z| from which a prosody feature counts as standing out, and as strongly so.
PROSODY_Z = 1.0
PROSODY_Z_STRONG = 2.0

# Feature -> (words when above the call's baseline, words when below).
_PROSODY_WORDS = {
    v1.PROSODY_FEATURE_KIND_RATE: ("faster", "slower"),
    v1.PROSODY_FEATURE_KIND_ENERGY_MEAN: ("louder", "quieter"),
    v1.PROSODY_FEATURE_KIND_PITCH_MEAN: ("higher-pitched", "lower-pitched"),
    v1.PROSODY_FEATURE_KIND_PITCH_SD: ("with livelier intonation", "with flatter intonation"),
    v1.PROSODY_FEATURE_KIND_PAUSE_RATIO: ("more hesitantly, with more pauses", "more fluently, with fewer pauses"),
}


def prosody_note(obs: v1.AcousticObservation) -> str:
    """The note on how the user's voice in a turn differed from earlier in
    the call; empty when nothing stands out or there is no baseline yet."""
    said = []
    for f in obs.features:
        words = _PROSODY_WORDS.get(f.kind)
        if words is None or not f.HasField("z") or abs(f.z) < PROSODY_Z:
            continue
        said.append(("much " if abs(f.z) >= PROSODY_Z_STRONG else "") + words[0 if f.z > 0 else 1])
    if not said:
        return ""
    return (
        "[Voice call: compared with earlier in this call, the user spoke "
        f"{', '.join(said)} in this turn. Measured from the audio, not certain; "
        "let it inform your tone, don't mention it.]"
    )


def notes_context(notes: Iterable[str]) -> str:
    return "\n".join(notes)


def _clip(text: str, limit: int = 400) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"
