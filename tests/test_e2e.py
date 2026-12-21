"""The plugin end to end: a real Sorana daemon, a stub Hermes.

The daemon runs the fake transport and providers. Its fake ASR script makes
every fake:// Session speak two lines about four seconds apart, and the fake
TTS speaks 60 ms per character, so a long reply to the first line is still
playing when the second interrupts it. These tests build the daemon with Go;
they are skipped without Go or an engine checkout (../sorana, or
$SORANA_ENGINE_DIR). $SORANA_BIN names a prebuilt daemon instead.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import sorana_client
from hermes_stub import GatewayRunner, Hermes, MatrixAdapter, PluginContext, SessionStore, load_plugin
from sorana_client import v1

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parent.parent
ENGINE = Path(os.environ.get("SORANA_ENGINE_DIR", ROOT.parent / "sorana"))
SCRIPT = ["hello there", "how are you"]
ROOM = "!dm:example.org"
USER = "@user:example.org"
DM_KEY = f"agent:main:matrix:dm:{ROOM}"
LONG_REPLY = (
    "Ha <laugh> hello to you too! I was just sitting here thinking about all the little things "
    "we could talk about today, and there are quite a few of them, so take your pick."
)


@pytest.fixture(scope="session")
def sorana_bin(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if prebuilt := os.environ.get("SORANA_BIN"):
        return Path(prebuilt)
    if shutil.which("go") is None:
        pytest.skip("go is not installed")
    if not (ENGINE / "cmd" / "sorana").is_dir():
        pytest.skip(f"no engine checkout at {ENGINE}")
    out = tmp_path_factory.mktemp("bin") / "sorana"
    subprocess.run(
        ["go", "build", "-o", str(out), "./cmd/sorana"],
        cwd=ENGINE,
        env={**os.environ, "CGO_ENABLED": "0"},
        check=True,
    )
    return out


@pytest.fixture
def workdir() -> Iterator[Path]:
    # Short, so the socket path stays under the sun_path limit.
    with tempfile.TemporaryDirectory(prefix="sh-") as tmp:
        yield Path(tmp)


@contextlib.asynccontextmanager
async def daemon(sorana: Path, workdir: Path) -> AsyncIterator[Path]:
    """Runs the daemon on a socket in workdir; yields the socket path."""
    run = workdir / "run"
    run.mkdir(mode=0o700)
    sock = run / "agent.sock"
    config = workdir / "config.yaml"
    config.write_text(
        f"socket: {{path: {sock}}}\n"
        "sessions: {grace: 30s}\n"
        "agent: hermes\n"
        "principals:\n"
        f"  - {{name: hermes, unix_uid: {os.getuid()}, scopes: [agent, call-control]}}\n"
        "providers:\n"
        f"  asr: {{kind: fake, script: {json.dumps(SCRIPT)}}}\n"
        "  tts: {kind: fake, sample_rate: 48000}\n"
    )
    log = (workdir / "daemon.log").open("wb")
    proc = await asyncio.create_subprocess_exec(
        str(sorana), "serve", "-config", str(config), stdout=log, stderr=subprocess.STDOUT
    )
    try:
        async with asyncio.timeout(10):
            while not sock.exists():
                assert proc.returncode is None, (workdir / "daemon.log").read_text()
                await asyncio.sleep(0.02)
        yield sock
    finally:
        if proc.returncode is None:
            proc.send_signal(signal.SIGTERM)
            try:
                async with asyncio.timeout(10):
                    await proc.wait()
            except TimeoutError:
                proc.kill()
                await proc.wait()
        log.close()


class Gateway:
    """One gateway process: the plugin loaded into a stub Hermes, its Matrix
    adapter connected, its Sorana client running."""

    def __init__(self, sock: Path, store: SessionStore, reply: Callable[[str], str]) -> None:
        self.settings = {"socket": str(sock), "greeting": "Hi there!", "call_user": USER}
        self.runner = GatewayRunner(store, reply)
        self.adapter = MatrixAdapter(self.runner)
        self.runner.adapter = self.adapter
        self.plugin = self.load()
        for factory in self.runner.ctx.platform_handlers["matrix"]:  # type: ignore[union-attr]
            factory(None, self.adapter)
        self.bridge = self.plugin._bridge()
        self.states: list[v1.ResponseState] = []
        on_state = self.bridge.on_response_state

        async def record(session: sorana_client.Session, m: v1.ResponseState) -> None:
            self.states.append(m)
            await on_state(session, m)

        self.bridge.on_response_state = record

    def load(self) -> Any:
        """Loads (or hot-reloads) the plugin and registers it."""
        plugin = load_plugin()
        self.runner.ctx = PluginContext(self.settings)
        plugin.register(self.runner.ctx)
        return plugin

    async def connected(self) -> None:
        await until(lambda: self.bridge.client is not None)
        await self.bridge.client.wait_connected(10)

    def notice(self, text: str) -> dict[str, Any] | None:
        return next((n for n in self.adapter.notices() if n["body"] == f"🎙️ {text}"), None)

    def ended(self, *kinds: int) -> list[v1.ResponseState]:
        return [s for s in self.states if s.state in kinds]

    async def stop(self) -> None:
        """The gateway process goes away without ending the call."""
        await self.bridge.close()
        for turn in self.runner.turns:
            turn.stop.set()
            if turn.task is not None:
                await turn.task
        sys.modules.pop("_sorana_hermes_state", None)


async def until(ok: Callable[[], Any], timeout: float = 30) -> Any:
    async with asyncio.timeout(timeout):
        while not (result := ok()):
            await asyncio.sleep(0.05)
        return result


async def attach(sock: Path) -> str:
    async with sorana_client.unix_channel(sock) as channel:
        return await sorana_client.CallControl(channel).attach(
            sorana_client.fake_join(), metadata={"matrix.room_id": ROOM, "matrix.caller": USER}, timeout=10
        )


async def detach(sock: Path, sid: str) -> None:
    async with sorana_client.unix_channel(sock) as channel:
        await sorana_client.CallControl(channel).detach(sid, timeout=10)


def dm_store() -> SessionStore:
    store = SessionStore()
    dm = store.ensure(DM_KEY)
    store.transcripts[dm] = [
        {"role": "user", "content": "Remember to buy oat milk."},
        {"role": "assistant", "content": "Noted: oat milk."},
    ]
    return store


def reply(text: str) -> str:
    return LONG_REPLY if text == "hello there" else "I am fine, thanks."


async def test_call_converses_through_hermes(hermes: Hermes, sorana_bin: Path, workdir: Path) -> None:
    async with daemon(sorana_bin, workdir) as sock:
        gw = Gateway(sock, dm_store(), reply)
        await gw.connected()

        # The ring tool needs Sorana's call.dial, which a daemon without Matrix lacks.
        rung = json.loads(await asyncio.to_thread(gw.plugin._ring, {"opening": "Hi!", "user_request": "call me"}))
        assert rung == {"status": "error", "error": "dialling is not supported by this Sorana"}
        assert not gw.runner.ctx.tools["matrix_call_ring"]["check_fn"]()

        sid = await attach(sock)

        # The first committed Turn goes to Hermes as a message in the call's thread.
        first = await until(lambda: gw.notice("hello there"))
        [root] = gw.adapter.threads
        assert first["m.relates_to"]["event_id"] == root
        turn1 = (await until(lambda: gw.runner.turns))[0]
        assert turn1.text == "hello there"
        assert turn1.session_key == f"{DM_KEY}:{root}"
        # Its first turn sees the greeting and a snapshot of the DM.
        await until(lambda: turn1.context)
        assert "live voice call" in turn1.context
        assert "The user just called you" in turn1.context
        assert "Hi there!" in turn1.context
        assert "oat milk" in turn1.context

        # A plugin update hot-reloads the package mid-call: the running bridge carries on.
        bridge = gw.bridge
        gw.plugin = gw.load()
        assert gw.plugin._bridge() is bridge

        # The second line interrupts the long reply; Hermes's next turn learns what was heard.
        await until(lambda: gw.notice("how are you"))
        turn2 = (await until(lambda: len(gw.runner.turns) >= 2 and gw.runner.turns))[1]
        assert turn2.session_key == turn1.session_key
        await until(lambda: gw.ended(v1.RESPONSE_STATE_KIND_COMPLETED) and turn2.finished)
        assert gw.ended(v1.RESPONSE_STATE_KIND_INTERRUPTED, v1.RESPONSE_STATE_KIND_CANCELLED)
        assert "[Voice call: the user heard" in turn2.context, turn2.context
        assert "hello to you too" in turn2.context
        assert "<laugh>" not in turn2.context
        assert "oat milk" not in turn2.context
        assert "live voice call" in turn2.context

        # Hermes's Matrix text in the call's thread is a notice, without voice tags.
        text = [c for _, c in gw.adapter.sent if c["body"].startswith("Ha ")]
        assert text
        assert text[0]["msgtype"] == "m.notice"
        assert "<laugh>" not in text[0]["body"]
        # Text in the DM's main timeline keeps notifying during the call.
        await gw.adapter._send_room_message(ROOM, {"msgtype": "m.text", "body": "outside the call"})
        assert gw.adapter.sent[-1][1]["msgtype"] == "m.text"

        # The resume state names the call's room, thread and Hermes session.
        data = bridge.data_dir
        call = json.loads((data / "calls.json").read_text())["calls"][sid]
        assert call["room_id"] == ROOM
        assert call["thread_root"] == root
        assert call["thread_key"] == turn1.session_key
        assert call["dm_key"] == DM_KEY
        assert json.loads((data / "seqs.json").read_text())["sessions"][sid] > 0

        await detach(sock, sid)
        await until(lambda: sid not in bridge.calls)
        assert json.loads((data / "calls.json").read_text())["calls"] == {}
        await gw.stop()


async def test_call_survives_a_gateway_restart(hermes: Hermes, sorana_bin: Path, workdir: Path) -> None:
    store = dm_store()
    async with daemon(sorana_bin, workdir) as sock:
        first = Gateway(sock, store, lambda text: "Hello!")
        await first.connected()
        sid = await attach(sock)
        await until(lambda: first.runner.turns)
        [root] = first.adapter.threads
        thread_key = first.runner.turns[0].session_key
        await first.stop()

        # A new gateway process resumes the Session from the stored state and
        # carries the call on in the same thread and Hermes session.
        second = Gateway(sock, store, lambda text: "Fine, thanks.")
        await second.connected()
        notice = await until(lambda: second.notice("how are you"))
        assert notice["m.relates_to"]["event_id"] == root
        assert second.adapter.threads == []
        turn = (await until(lambda: second.runner.turns))[0]
        assert turn.session_key == thread_key
        await until(lambda: second.ended(v1.RESPONSE_STATE_KIND_COMPLETED))
        assert "live voice call" in turn.context
        assert "The user just called you" not in turn.context  # the first turn already had it

        await detach(sock, sid)
        await until(lambda: sid not in second.bridge.calls)
        await second.stop()
