"""Inline TTS tags the model writes, turned into Sorana Expressions.

The model keeps writing the tags today's voice prompts teach it: Orpheus
``<laugh>``, ``<sigh>`` and the like, and Higgs ``<|emotion:joy|>``,
``<|style:whispering|>``, ``<|prosody:pause|>`` and ``<|sfx:laughter|>``.
Sorana takes plain text plus zero-width Expressions at code-point offsets,
so spoken text loses its tags and gains Expressions, and Matrix text loses
them (``strip_tags``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from sorana_client import v1

NONVERBAL = ("laugh", "chuckle", "sigh", "gasp", "groan", "yawn", "cough", "sniffle")
# Higgs sound effects that name a Sorana non-verbal value.
_SFX = {"laughter": "laugh", "laughing": "laugh", "sighing": "sigh", "coughing": "cough", "yawning": "yawn"}

_BODY = r"[^<>|\n]*"
_ORPHEUS = "(?:" + "|".join(NONVERBAL) + ")"
# Every proper prefix of an Orpheus tag after "<": "l", "lau", "laugh" (still waiting for ">").
_ORPHEUS_PREFIX = (
    "(?:" + "|".join(sorted({t[:i] for t in NONVERBAL for i in range(1, len(t) + 1)}, key=len, reverse=True)) + ")"
)
_ANY = rf"(?:<\|{_BODY}\|>|<{_ORPHEUS}>)"
TAG = re.compile(_ANY)
# A tag at a line start takes the spaces after it, any other tag the spaces before it:
# "Hi <|sfx:laughter|> there" -> "Hi there", "<|emotion:joy|> Hello" -> "Hello".
_SHOWN_TAG = re.compile(rf"(?m)^{_ANY}[ \t]*|[ \t]*{_ANY}")
# The start of a tag that the next delta may finish: "<", "<|emo", "<|emotion:joy|".
_TAG_START_AT_END = re.compile(rf"<(?:\|{_BODY}\|?|{_ORPHEUS_PREFIX})?\Z")
_OPEN_TAG_AT_END = re.compile(rf"[ \t]*<(?:\|{_BODY}\|?|{_ORPHEUS_PREFIX})\Z")


def strip_tags(text: str) -> str:
    """``text`` as shown in Matrix: every tag removed, and an unfinished one
    at the very end (a streaming edit cut mid-tag)."""
    return _OPEN_TAG_AT_END.sub("", _SHOWN_TAG.sub("", text))


def expression(tag: str) -> tuple[int, str] | None:
    """The (kind, value) a complete tag stands for; None for a tag Sorana
    has no Expression for, which is dropped."""
    if not tag.startswith("<|"):
        return v1.EXPRESSION_KIND_NONVERBAL, tag[1:-1]
    name, _, value = tag[2:-2].partition(":")
    name, value = name.strip().lower(), value.strip()
    if name == "emotion" and value:
        return v1.EXPRESSION_KIND_EMOTION, value
    if name == "style" and value:
        return v1.EXPRESSION_KIND_STYLE, value
    if name == "prosody" and value.lower() == "pause":
        return v1.EXPRESSION_KIND_PAUSE, ""
    if name == "sfx":
        value = value.lower()
        value = _SFX.get(value, value)
        if value in NONVERBAL:
            return v1.EXPRESSION_KIND_NONVERBAL, value
    return None


@dataclass
class Spoken:
    """One step of spoken text: ``text`` with Expressions whose offsets are
    relative to its start, as ``ResponseWriter.write`` takes them."""

    text: str
    expressions: list[v1.Expression]


class SpeechText:
    """Turns a streamed reply into spoken text and Expressions.

    A tag split across deltas waits for the delta that completes it. The
    spaces a tag leaves doubled are dropped, so "Hi <laugh> there" speaks
    "Hi there" with a laugh before "there". Expressions are carried until
    text follows them: the engine takes Expressions only with new text, so
    a tag at the very end of a reply is dropped.
    """

    def __init__(self) -> None:
        self._held = ""
        self._pending: list[tuple[int, str]] = []
        self._ends_in_space = True  # nothing spoken yet: a leading tag's spaces go
        self._skip_space = False  # the last thing seen was a tag after a space

    def feed(self, delta: str) -> Spoken:
        text = self._held + delta
        m = _TAG_START_AT_END.search(text)
        cut = m.start() if m else len(text)
        self._held = text[cut:]
        return self._convert(text[:cut])

    def flush(self) -> Spoken:
        """The rest at the end of the reply: an unfinished Higgs tag is
        dropped, anything else held is text."""
        held, self._held = self._held, ""
        return self._convert("" if held.startswith("<|") else held)

    def _convert(self, text: str) -> Spoken:
        out: list[str] = []
        exprs: list[v1.Expression] = []
        length = 0
        pos = 0
        for m in [*TAG.finditer(text), None]:
            piece = text[pos : m.start()] if m is not None else text[pos:]
            if self._skip_space:
                # The space before the tag already went out: drop the one after.
                piece = piece.lstrip(" \t")
            if piece:
                self._skip_space = False
                exprs.extend(v1.Expression(kind=k, value=v, offset=length) for k, v in self._pending)
                self._pending.clear()
                out.append(piece)
                length += len(piece)
                self._ends_in_space = piece[-1] in " \t\n"
            if m is None:
                break
            pos = m.end()
            found = expression(m.group())
            if found is not None:
                self._pending.append(found)
            self._skip_space = self._ends_in_space
        return Spoken("".join(out), exprs)
