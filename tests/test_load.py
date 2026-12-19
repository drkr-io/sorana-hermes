"""Load-time checks, hot reload and the speaking rules of a lane."""

from __future__ import annotations

import logging
import sys
from typing import Any

import pytest
from hermes_stub import GatewayRunner, Hermes, MatrixAdapter, PluginContext, SessionStore, load_plugin


def test_loads_on_a_matching_hermes(hermes: Hermes) -> None:
    plugin = load_plugin()
    ctx = PluginContext({"call_user": "@user:example.org"})
    plugin.register(ctx)
    assert set(ctx.hooks) == {"pre_gateway_dispatch", "pre_llm_call", "on_stream_delta", "on_stream_end"}
    assert "matrix" in ctx.platform_handlers
    assert "matrix_call_ring" in ctx.tools


def _attach_problems(plugin: Any, caplog: pytest.LogCaptureFixture) -> str:
    """Connects a Matrix adapter; returns the error it logged, asserting
    the bridge stayed off."""
    with caplog.at_level(logging.ERROR, "sorana_hermes"):
        plugin._attach(None, MatrixAdapter(GatewayRunner(SessionStore(), lambda _text: "")))
    assert plugin._bridge().adapter is None
    return caplog.text


def test_loads_without_importing_the_gateway(hermes: Hermes, monkeypatch: pytest.MonkeyPatch) -> None:
    # Hermes loads plugins on worker threads while the gateway may still be
    # starting; loading must not depend on importing it.
    monkeypatch.setitem(sys.modules, "gateway.run", None)
    monkeypatch.setitem(sys.modules, "gateway.session", None)
    plugin = load_plugin()
    ctx = PluginContext({})
    plugin.register(ctx)
    assert "matrix" in ctx.platform_handlers


def test_busy_mode_other_than_interrupt_keeps_calls_off(hermes: Hermes, caplog: pytest.LogCaptureFixture) -> None:
    GatewayRunner.busy_mode = "queue"
    plugin = load_plugin()
    plugin.register(PluginContext({}))
    assert "voice calls are off: display.busy_input_mode is 'queue'" in _attach_problems(plugin, caplog)


@pytest.mark.parametrize(
    ("plugins", "loaded", "refused"),
    [
        ({"enabled": ["matrix-call"]}, (), True),
        ({"enabled": ["matrix-call"], "disabled": ["matrix-call"]}, (), False),
        ({}, ("matrix-call",), True),
    ],
)
def test_refuses_while_matrix_call_is_enabled(
    hermes: Hermes, plugins: dict[str, list[str]], loaded: tuple[str, ...], refused: bool
) -> None:
    hermes.config = {"plugins": plugins}
    plugin = load_plugin()
    ctx = PluginContext({}, plugins=loaded)
    if refused:
        with pytest.raises(RuntimeError, match="matrix-call plugin is enabled"):
            plugin.register(ctx)
    else:
        plugin.register(ctx)


def test_missing_or_changed_private_api_keeps_calls_off(hermes: Hermes, caplog: pytest.LogCaptureFixture) -> None:
    class Runner(GatewayRunner):
        def _interrupt_running_turn(self, key: str, *, reason: str) -> int:  # type: ignore[override]
            return 0

    Runner._session_key_for_source = None  # type: ignore[assignment,method-assign]
    hermes.modules["gateway.run"].GatewayRunner = Runner  # type: ignore[attr-defined]
    hermes.modules["gateway.session"].SessionStore = type("SessionStore", (), {})  # type: ignore[attr-defined]
    plugin = load_plugin()
    plugin.register(PluginContext({}))
    message = _attach_problems(plugin, caplog)
    assert "GatewayRunner._interrupt_running_turn takes (key, reason)" in message
    assert "GatewayRunner._session_key_for_source is missing" in message
    assert "SessionStore.peek_session_id is missing" in message
    assert "SessionStore.load_transcript is missing" in message


def test_untested_version_only_warns(hermes: Hermes, caplog: pytest.LogCaptureFixture) -> None:
    hermes.version = "0.99.0"
    plugin = load_plugin()
    with caplog.at_level(logging.WARNING, "sorana_hermes"):
        plugin.register(PluginContext({}))
    assert "running on 0.99.0" in caplog.text


def test_hot_reload_keeps_the_running_bridge(hermes: Hermes) -> None:
    first = load_plugin()
    first.register(PluginContext({}))
    bridge = first._bridge()
    assert bridge is not None
    ctx = PluginContext({})
    second = load_plugin()
    assert second is not first
    second.register(ctx)
    assert second._bridge() is bridge
    assert ctx.hooks["on_stream_delta"] == [second._on_stream_delta]


def test_a_lane_speaks_only_turns_it_dispatched(hermes: Hermes) -> None:
    load_plugin()
    from hermes_plugins.sorana_hermes.bridge import Lane

    lane = Lane("thread")
    assert not lane.is_current("review")  # nothing dispatched: a background turn
    lane.due = "sorana-t1"
    assert lane.is_current("h1")
    assert lane.sorana_turn == "sorana-t1"
    assert not lane.is_current("review")  # never later either
    lane.due = "sorana-t2"
    assert lane.is_current("h2")
    assert not lane.is_current("h1")  # late output of the superseded turn
