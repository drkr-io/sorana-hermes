"""Sorana's acoustic observations reach the model as a note on how the
user sounded, and the backchannel setting becomes a Reaction policy."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable

from hermes_stub import GatewayRunner, Hermes, MatrixAdapter, PluginContext, SessionStore, load_plugin
from sorana_client import v1
from test_reopen import ROOM, USER, FakeSession, until

load_plugin()
from hermes_plugins.sorana_hermes import snapshot  # noqa: E402


class PolicySession(FakeSession):
    def __init__(self) -> None:
        super().__init__()
        self.policies: list[list[str]] = []

    async def reaction_policy(self, kinds: Iterable[str], *, intensity: float = 0.5) -> None:
        self.policies.append(list(kinds))


def observation(turn: str, revision: int = 1, **z: float) -> v1.AcousticObservation:
    kinds = {"rate": v1.PROSODY_FEATURE_KIND_RATE, "energy": v1.PROSODY_FEATURE_KIND_ENERGY_MEAN}
    features = [v1.ProsodyFeature(kind=kinds[k], value=1.0, z=v) for k, v in z.items()]
    features.append(v1.ProsodyFeature(kind=v1.PROSODY_FEATURE_KIND_PITCH_MEAN, value=3.0))  # no baseline: no z
    return v1.AcousticObservation(turn_id=turn, revision=revision, features=features)


async def test_observation_after_dispatch_reaches_the_model(hermes: Hermes) -> None:
    runner = GatewayRunner(SessionStore(), lambda text: f"About {text}.", setup_delay=0.1)
    runner.adapter = MatrixAdapter(runner)
    plugin = load_plugin()
    runner.ctx = PluginContext({"socket": "/nonexistent/agent.sock", "greeting": "", "backchannel_kinds": "ack, mhm"})
    plugin.register(runner.ctx)
    bridge = plugin._bridge()
    bridge.adapter, bridge.loop = runner.adapter, asyncio.get_running_loop()
    session = PolicySession()
    await bridge.on_started(session, v1.SessionStarted(metadata={"matrix.room_id": ROOM, "matrix.caller": USER}))
    assert session.policies == [["ack", "mhm"]]

    # The first Turn's observation carries no z-scores yet: no note.
    await bridge.on_committed(session, v1.TurnTranscript(turn_id="t1", revision=1, text="hello"))
    await bridge.on_observation(session, observation("t1"))
    await until(lambda: runner.turns and runner.turns[0].task is not None and runner.turns[0].task.done())
    assert "Voice call: compared" not in runner.turns[0].context

    # The second Turn's observation arrives after Hermes starts the turn;
    # the turn waits for it.
    await bridge.on_committed(session, v1.TurnTranscript(turn_id="t2", revision=1, text="guess what"))

    async def late() -> None:
        await asyncio.sleep(0.15)
        await bridge.on_observation(session, observation("t2", rate=1.4, energy=-2.5))

    task = asyncio.create_task(late())
    await until(lambda: len(runner.turns) == 2 and runner.turns[1].task is not None and runner.turns[1].task.done())
    await task
    assert "the user spoke faster, much quieter in this turn" in runner.turns[1].context
    await bridge.close()


def test_prosody_note_needs_a_standout_feature() -> None:
    assert snapshot.prosody_note(observation("t", rate=0.4, energy=-0.9)) == ""
    assert "slower" in snapshot.prosody_note(observation("t", rate=-1.2))
