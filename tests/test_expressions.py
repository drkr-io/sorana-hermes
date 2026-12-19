from __future__ import annotations

import pytest
from hermes_stub import load_plugin
from sorana_client import v1

load_plugin()
from hermes_plugins.sorana_hermes.expressions import SpeechText, strip_tags  # noqa: E402


def speak(*deltas: str) -> tuple[str, list[tuple[int, str, int]]]:
    """The whole spoken text and its Expressions as (kind, value, offset)."""
    s = SpeechText()
    text = ""
    exprs = []
    for step in [*(s.feed(d) for d in deltas), s.flush()]:
        exprs += [(e.kind, e.value, len(text) + e.offset) for e in step.expressions]
        text += step.text
    return text, exprs


def test_orpheus_tag_split_across_deltas_becomes_a_nonverbal() -> None:
    text, exprs = speak("Ha <la", "ugh> that is funny.")
    assert text == "Ha that is funny."
    assert exprs == [(v1.EXPRESSION_KIND_NONVERBAL, "laugh", 3)]


def test_higgs_tags_map_to_kinds_and_leave_no_double_spaces() -> None:
    text, exprs = speak("<|emotion:joy|> Hello <|prosody:pause|> there, <|style:whispering|>friend.")
    assert text == "Hello there, friend."
    assert exprs == [
        (v1.EXPRESSION_KIND_EMOTION, "joy", 0),
        (v1.EXPRESSION_KIND_PAUSE, "", 6),
        (v1.EXPRESSION_KIND_STYLE, "whispering", 13),
    ]


def test_sfx_laughter_is_a_laugh_and_unknown_tags_vanish() -> None:
    text, exprs = speak("Oh <|sfx:laughter|> no <|sfx:thunder|> way <|frobnicate|>!")
    assert text == "Oh no way !"
    assert exprs == [(v1.EXPRESSION_KIND_NONVERBAL, "laugh", 3)]


@pytest.mark.parametrize(
    ("deltas", "want"),
    [
        (("1 <", " 2"), "1 < 2"),  # a lone "<" is text
        (("so <", "la"), "so <la"),  # an unfinished Orpheus tag at the end is text
        (("cut <|emo",), "cut "),  # an unfinished Higgs tag at the end is dropped
    ],
)
def test_held_text_is_released(deltas: tuple[str, ...], want: str) -> None:
    assert speak(*deltas)[0] == want


def test_trailing_tag_has_no_text_to_attach_to() -> None:
    assert speak("Done. <sigh>") == ("Done. ", [])


def test_strip_tags_for_matrix() -> None:
    assert strip_tags("Hi <|sfx:laughter|> there <laugh>") == "Hi there"
    assert strip_tags("<|emotion:joy|> Hello\n<sigh> Fine.") == "Hello\nFine."
    assert strip_tags("Okay <|emo") == "Okay"
    assert strip_tags("a < b") == "a < b"
