"""The bridge against an in-process fake engine that offers call.dial: the
ring tool, and a barge-in that Hermes folds into the running turn."""

from __future__ import annotations

import asyncio
import contextlib
import tempfile
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from hermes_stub import GatewayRunner, Hermes, MatrixAdapter, PluginContext, SessionStore, load_plugin
from sorana_client import v1

ROOM = "!dm:example.org"
USER = "@user:example.org"
STORY = " ".join(f"word{i}" for i in range(60)) + "."
REPLIES = {"tell me a story": STORY, "stop, a short one": "Once upon a time, the end."}


@dataclass
class Conn:
    """One Connect stream, from the engine's side."""

    context: grpc.aio.ServicerContext
    received: asyncio.Queue[v1.AgentMessage] = field(default_factory=asyncio.Queue)
    seen: list[v1.AgentMessage] = field(default_factory=list)  # everything received

    async def send(self, session_id: str, seq: int, **payload: Any) -> None:
        await self.context.write(v1.EngineMessage(session_id=session_id, seq=seq, **payload))

    async def recv(self, kind: str, timeout: float = 5) -> v1.AgentMessage:
        """The next message carrying ``kind``, skipping others."""
        async with asyncio.timeout(timeout):
            while True:
                m = await self.received.get()
                if m.WhichOneof("payload") == kind:
                    return m


class FakeEngine(v1.AgentServicer):
    """Acknowledges Hello with call.dial and hands the stream to the test."""

    def __init__(self) -> None:
        self.conns: asyncio.Queue[Conn] = asyncio.Queue()
        self.done = asyncio.Event()

    async def Connect(self, request_iterator: object, context: grpc.aio.ServicerContext) -> None:
        assert (await context.read()).HasField("hello")
        await context.write(v1.EngineMessage(hello_ack=v1.HelloAck(features=["resume", "call.dial"])))
        conn = Conn(context)

        async def pump() -> None:
            while (m := await context.read()) is not grpc.aio.EOF:
                conn.seen.append(m)
                conn.received.put_nowait(m)

        reader = asyncio.create_task(pump())
        self.conns.put_nowait(conn)
        try:
            await self.done.wait()
        finally:
            reader.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reader


@pytest.fixture
async def engine(hermes: Hermes) -> AsyncIterator[tuple[Any, Conn]]:
    """A running bridge connected to a fake engine; yields both."""
    with tempfile.TemporaryDirectory(prefix="sh-") as tmp:
        sock = Path(tmp) / "agent.sock"
        server = grpc.aio.server()
        fake = FakeEngine()
        v1.add_AgentServicer_to_server(fake, server)
        server.add_insecure_port(f"unix:{sock}")
        await server.start()
        plugin = load_plugin()
        runner = GatewayRunner(SessionStore(), lambda text: REPLIES.get(text, "Okay."), delta_delay=0.05)
        runner.ctx = PluginContext({"socket": str(sock), "call_user": USER})
        plugin.register(runner.ctx)
        bridge = plugin._bridge()
        adapter = runner.adapter = MatrixAdapter(runner)
        bridge.attach(adapter)
        conn = await asyncio.wait_for(fake.conns.get(), 5)
        await bridge.client.wait_connected(5)
        try:
            yield bridge, conn
        finally:
            fake.done.set()
            await bridge.close()
            await server.stop(None)


async def dial(bridge: Any, conn: Conn, outcome: int, session_id: str = "", message: str = "") -> dict[str, str]:
    """Rings through the bridge; the engine answers with ``outcome``."""
    ring = asyncio.create_task(bridge.ring("Hi, it's me.", "You (the assistant) just phoned the user."))
    m = await conn.recv("call_dial")
    assert m.session_id == ""
    assert m.call_dial.matrix_user == USER
    result = v1.CallDialResult(idempotency_key=m.call_dial.idempotency_key, outcome=outcome, message=message)
    await conn.send(session_id, 0, call_dial_result=result)
    return await asyncio.wait_for(ring, 5)


async def test_ringing_then_answered_speaks_the_opening(engine: tuple[Any, Conn]) -> None:
    bridge, conn = engine
    assert await dial(bridge, conn, v1.CALL_DIAL_OUTCOME_RINGING, "s-dial") == {"status": "ringing"}
    # While it rings, the assistant does not ring again.
    assert await bridge.ring("Hello?", "") == {"status": "already_in_call"}

    await conn.send("s-dial", 1, session_started=v1.SessionStarted(metadata={"matrix.room_id": ROOM}))
    start = await conn.recv("response_start")
    assert start.session_id == "s-dial"
    assert start.response_start.turn_id == ""
    delta = await conn.recv("response_delta")
    assert delta.response_delta.text == "Hi, it's me."
    record = bridge.store.get("s-dial")
    assert record.room_id == ROOM
    assert record.opening == "You (the assistant) just phoned the user."
    assert bridge.adapter.threads


async def test_refused(engine: tuple[Any, Conn]) -> None:
    bridge, conn = engine
    got = await dial(bridge, conn, v1.CALL_DIAL_OUTCOME_REFUSED, message="outside the allow-list")
    assert got == {"status": "refused", "error": "outside the allow-list"}
    assert not bridge.calls


async def test_already_in_call(engine: tuple[Any, Conn]) -> None:
    bridge, conn = engine
    assert await dial(bridge, conn, v1.CALL_DIAL_OUTCOME_ALREADY_IN_CALL) == {"status": "already_in_call"}


async def test_ring_timeout_frees_the_ring_tool(engine: tuple[Any, Conn]) -> None:
    bridge, conn = engine
    assert await dial(bridge, conn, v1.CALL_DIAL_OUTCOME_RINGING, "s-dial") == {"status": "ringing"}
    ending = v1.SessionState(state=v1.SESSION_STATE_KIND_ENDING, reason=v1.SESSION_STATE_REASON_RING_TIMEOUT)
    await conn.send("s-dial", 0, session_state=ending)
    async with asyncio.timeout(5):
        while bridge._ringing:
            await asyncio.sleep(0.01)
    assert not bridge.calls
    # Unanswered, the user can be rung again; nothing of the first call is spoken.
    assert await dial(bridge, conn, v1.CALL_DIAL_OUTCOME_RINGING, "s-dial-2") == {"status": "ringing"}
    assert conn.received.empty()


async def commit(conn: Conn, seq: int, turn_id: str, text: str) -> None:
    """Sorana commits a user Turn in Session s1."""
    t = v1.TurnTranscript(turn_id=turn_id, revision=1, text=text, committed=True)
    await conn.send("s1", seq, turn_transcript=t)


async def spoken(conn: Conn, turn_id: str) -> str:
    """The text of the next Response for ``turn_id``, through its done."""
    while (m := await conn.recv("response_start")).response_start.turn_id != turn_id:
        pass
    response_id, text = m.response_start.response_id, ""
    async with asyncio.timeout(10):
        while True:
            m = await conn.received.get()
            if m.HasField("response_delta") and m.response_delta.response_id == response_id:
                text += m.response_delta.text
            elif m.HasField("response_done") and m.response_done.response_id == response_id:
                return text


async def test_barge_in_redirecting_the_running_turn_speaks_its_answer(engine: tuple[Any, Conn]) -> None:
    bridge, conn = engine
    runner = bridge.adapter.gateway
    await conn.send("s1", 1, session_started=v1.SessionStarted(metadata={"matrix.room_id": ROOM}))
    await commit(conn, 2, "u1", "tell me a story")
    while (m := await conn.recv("response_start")).response_start.turn_id != "u1":
        pass
    story = m.response_start.response_id
    await conn.recv("response_delta")

    # The user talks over the story while Hermes still generates it: Hermes
    # redirects the running turn, reusing its iteration for the new words.
    await commit(conn, 3, "u2", "stop, a short one")
    assert (await spoken(conn, "u2")).strip() == "Once upon a time, the end."
    [turn] = runner.turns
    assert turn.redirects == ["stop, a short one"]
    # The cut story is withdrawn, not finished.
    assert any(m.response_cancel.response_id == story for m in conn.seen if m.HasField("response_cancel"))
    assert not any(m.response_done.response_id == story for m in conn.seen if m.HasField("response_done"))


async def test_redirect_before_first_word_ignores_late_text(
    engine: tuple[Any, Conn], monkeypatch: pytest.MonkeyPatch
) -> None:
    bridge, conn = engine
    runner = bridge.adapter.gateway

    def stream(turn: Any, sid: str) -> None:
        # Force the ordering where an old delta crosses the end hook on its
        # separate worker. Both requests have the same hook identity.
        key = (sid, turn.turn_id, 1)
        bridge.call_soon(bridge.on_stream_end, *key, "", False)
        bridge.call_soon(bridge.on_delta, *key, "stale")
        bridge.call_soon(bridge.on_stream_end, *key, "Replacement.", True)
        bridge.call_soon(bridge.on_stream_end, *key, "Replacement.", True)
        bridge.call_soon(bridge.on_delta, *key, "late")

    monkeypatch.setattr(runner, "_stream", stream)
    await conn.send("s1", 1, session_started=v1.SessionStarted(metadata={"matrix.room_id": ROOM}))
    await commit(conn, 2, "u1", "tell me a story")
    assert await spoken(conn, "u1") == "Replacement."
    await commit(conn, 3, "u2", "again")
    assert await spoken(conn, "u2") == "Replacement."
    assert [m.response_start.turn_id for m in conn.seen if m.response_start.turn_id] == ["u1", "u2"]
