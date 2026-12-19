"""A Turn Sorana reopens after the plugin dispatched it, against the stub
Hermes and a fake Session: the reply that reaches the user answers the
Turn's final words, and the Hermes session keeps taking messages."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from typing import Any

import pytest
from hermes_stub import (
    GatewayRunner,
    Hermes,
    MatrixAdapter,
    MessageEvent,
    PluginContext,
    SessionSource,
    SessionStore,
    load_plugin,
)
from sorana_client import v1

ROOM = "!dm:example.org"
USER = "@user:example.org"


class FakeWriter:
    def __init__(self, response_id: str) -> None:
        self.response_id = response_id
        self.text = ""
        self.finished = False
        self.cancelled = False

    async def start(self) -> None:
        pass

    async def write(self, text: str, expressions: Iterable[v1.Expression] = ()) -> None:
        self.text += text

    async def done(self) -> None:
        self.finished = True

    async def cancel(self) -> None:
        self.finished = self.cancelled = True


class FakeSession:
    id = "s1"
    dial = None

    def __init__(self) -> None:
        self.writers: list[FakeWriter] = []

    def response(self, turn_id: str = "") -> FakeWriter:
        writer = FakeWriter(f"r{len(self.writers) + 1}")
        self.writers.append(writer)
        return writer

    def spoken(self) -> list[str]:
        return [w.text.strip() for w in self.writers if w.finished and not w.cancelled and w.text.strip()]


async def until(ok: Callable[[], Any], timeout: float = 10) -> Any:
    async with asyncio.timeout(timeout):
        while not (result := ok()):
            await asyncio.sleep(0.02)
        return result


@pytest.mark.parametrize("stop_grace", [3.0, 0.1], ids=["setup ends first", "setup cancelled"])
async def test_turn_reopened_during_setup(hermes: Hermes, stop_grace: float) -> None:
    # Hermes needs a while to set a turn up; the Turn reopens meanwhile. The
    # interrupted setup either finishes within Hermes's stop grace, and its
    # turn runs on, or is cancelled.
    runner = GatewayRunner(SessionStore(), lambda text: f"About {text}.", setup_delay=0.3)
    runner.stop_grace = stop_grace
    adapter = runner.adapter = MatrixAdapter(runner)
    plugin = load_plugin()
    runner.ctx = PluginContext({"socket": "/nonexistent/agent.sock", "greeting": ""})
    plugin.register(runner.ctx)
    bridge = plugin._bridge()
    bridge.adapter, bridge.loop = adapter, asyncio.get_running_loop()
    session = FakeSession()
    await bridge.on_started(session, v1.SessionStarted(metadata={"matrix.room_id": ROOM, "matrix.caller": USER}))

    await bridge.on_committed(session, v1.TurnTranscript(turn_id="t1", revision=1, text="the weather"))
    await bridge.on_reopened(session, v1.TurnReopened(turn_id="t1", revision=1))
    await bridge.on_committed(session, v1.TurnTranscript(turn_id="t1", revision=2, text="the weather tomorrow"))

    # Only the answer to the final words is spoken and posted.
    await until(lambda: session.spoken())
    await until(lambda: all(t.task is not None and t.task.done() for t in runner.turns))
    await asyncio.sleep(0.5)
    assert session.spoken() == ["About the weather tomorrow."]
    replies = [c["body"] for _, c in adapter.sent if c["body"].startswith("About")]
    assert replies == ["About the weather tomorrow."]
    # The Turn's transcript is one notice, edited to its final words.
    first, edit = [i for i, (_, c) in enumerate(adapter.sent) if "🎙️" in c["body"]]
    assert adapter.sent[first][1]["body"] == "🎙️ the weather"
    assert adapter.sent[edit][1]["m.new_content"]["body"] == "🎙️ the weather tomorrow"
    assert adapter.sent[edit][1]["m.relates_to"] == {"rel_type": "m.replace", "event_id": adapter.sent_ids[first]}

    # The session still takes messages: one typed in the thread is answered and spoken.
    [root] = adapter.threads
    await adapter.handle_message(MessageEvent("the weekend", SessionSource(ROOM, USER, thread_id=root), "$typed"))
    await until(lambda: "About the weekend." in session.spoken())
    await bridge.close()
