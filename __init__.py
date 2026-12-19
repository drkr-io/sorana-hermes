"""Hermes plugin: real-time voice calls with Hermes over Matrix, through Sorana.

Sorana answers the Matrix call, handles audio, turn-taking, speech
recognition and synthesis, and connects to this plugin as its Agent. The
plugin turns each committed user Turn into a message in the call's Matrix
thread, which Hermes answers like any other message, and streams Hermes's
reply back to Sorana to be spoken. See README.md.
"""

from __future__ import annotations

import json
import logging
import sys
import types
from pathlib import Path
from typing import Any

from .bridge import Bridge, now
from .compat import check_load, gateway_problems
from .settings import Settings

log = logging.getLogger("sorana_hermes")

PLUGIN_NAME = "sorana-hermes"

# A plugin install or update hot-reloads this package inside the running
# gateway. The live bridge (Sorana connection, calls, pending replies) must
# survive that, so it lives outside the package: a reloaded copy finds it
# and keeps using it instead of opening a second Agent connection, which
# would replace the first. New code takes effect at the next gateway restart.
_state = sys.modules.setdefault("_sorana_hermes_state", types.ModuleType("_sorana_hermes_state"))


def _bridge() -> Bridge | None:
    return getattr(_state, "bridge", None)


def _data_dir() -> Path:
    from plugins.plugin_storage import plugin_data_dir

    return Path(plugin_data_dir(PLUGIN_NAME))


def _not_the_reply(ctx: Any) -> str:
    """Why the stream hook running now is not the reply of its conversation:
    a detached fork (the self-improvement review, /btw) or a delegated
    child; "" when it is the reply."""
    if origin := ctx.fork_origin():
        return str(origin)
    return "delegated child" if ctx.in_delegated_child() else ""


def _attach(native: Any, adapter: Any) -> None:
    """The Matrix adapter connected: start the bridge next to it, unless
    the gateway lacks something voice calls need."""
    bridge = _bridge()
    if bridge is None:
        return
    if problems := gateway_problems(adapter):
        log.error("sorana-hermes: voice calls are off: %s", "; ".join(problems))
        return
    bridge.attach(adapter)


def _pre_dispatch(event: Any = None, gateway: Any = None, session_store: Any = None, **_kw: Any) -> None:
    bridge = _bridge()
    if bridge is not None and event is not None and gateway is not None:
        bridge.call_soon(bridge.on_dispatch, event, gateway, session_store)
    return None


def _turn_message_id() -> str:
    """The message ID of the message the Hermes turn running on this thread
    answers; the gateway runs the agent in a copy of the turn's context."""
    try:
        from gateway.session_context import _SESSION_TURN_EVENT
    except ImportError:
        return ""
    return str(getattr(_SESSION_TURN_EVENT.get(), "message_id", "") or "")


def _pre_llm_call(session_id: str = "", turn_id: str = "", **_kw: Any) -> dict[str, str] | None:
    bridge = _bridge()
    if bridge is None or not session_id or bridge.loop is None:
        return None
    message_id = _turn_message_id()
    try:
        context = bridge.run_on_loop(lambda: bridge.context_for(session_id, turn_id, message_id), timeout=20)
    except Exception:
        log.exception("sorana-hermes: building the call context failed")
        return None
    return {"context": context} if context else None


def _on_stream_delta(**kw: Any) -> None:
    bridge = _bridge()
    if bridge is None or kw.get("kind", "text") != "text" or bridge.not_the_reply():
        return
    bridge.call_soon(
        bridge.on_delta,
        kw.get("session_id", ""),
        kw.get("turn_id", ""),
        int(kw.get("iteration", 0) or 0),
        kw.get("delta", "") or "",
    )


def _on_stream_end(**kw: Any) -> None:
    bridge = _bridge()
    if bridge is None or bridge.not_the_reply():
        return
    bridge.call_soon(
        bridge.on_stream_end,
        kw.get("session_id", ""),
        kw.get("turn_id", ""),
        int(kw.get("iteration", 0) or 0),
        kw.get("final_text") or "",
        bool(kw.get("finished")),
    )


def _ring_schema(settings: Settings) -> dict[str, Any]:
    hours = settings.ring_hours
    return {
        "name": "matrix_call_ring",
        "description": (
            "Phone the user: ring them with a voice call in their Matrix DM. Use when they asked to be "
            "called, or something is urgent enough to interrupt them. Returns once it is ringing; when "
            "they answer you speak `opening`, then the conversation continues by voice. Ring hours are "
            f"{hours.start:%H:%M}-{hours.end:%H:%M} {hours.zone.key}; outside them a call is refused unless "
            "the user explicitly asked to be called at this time (`user_request`)."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "opening": {
                    "type": "string",
                    "description": "What you say first when they pick up (one or two short spoken sentences).",
                },
                "reason": {
                    "type": "string",
                    "description": "Why you are calling, with any context the call will need (not spoken).",
                },
                "user_request": {
                    "type": "string",
                    "description": (
                        "Only when the user explicitly asked to be called at this time (e.g. a wake-up call): "
                        "their request, quoted. Leave empty otherwise; never fill it in for urgency."
                    ),
                },
            },
            "required": ["opening"],
        },
    }


def _ring(args: dict[str, Any], **_kw: Any) -> str:
    bridge = _bridge()
    if bridge is None or bridge.loop is None:
        return json.dumps({"status": "error", "error": "voice calls are not running"})
    opening = str(args.get("opening") or "").strip()
    if not opening:
        return json.dumps({"status": "error", "error": "opening is required"})
    reason = str(args.get("reason") or "").strip()
    if refused := bridge.settings.ring_hours.refusal(now(), str(args.get("user_request") or "")):
        log.info("sorana-hermes: %s", refused)
        return json.dumps({"status": "refused", "error": refused})
    note = f"You (the assistant) just phoned the user and opened with: \u201c{opening}\u201d."
    if reason:
        note += f" Reason for the call: {reason}"
    try:
        result = bridge.run_on_loop(lambda: bridge.ring(opening, note), timeout=60)
    except Exception as e:
        log.exception("sorana-hermes: ringing failed")
        return json.dumps({"status": "error", "error": str(e) or type(e).__name__})
    return json.dumps(result)


def _ring_available() -> bool:
    bridge = _bridge()
    client = bridge.client if bridge is not None else None
    return bool(bridge and bridge.settings.call_user and client is not None and "call.dial" in client.features)


def register(ctx: Any) -> None:
    """Hermes entry point. Refuses to load (raises) when the plugin context
    lacks an API the plugin needs or the old matrix-call plugin is enabled.
    The gateway's APIs and busy mode are checked when the Matrix adapter
    connects (see compat)."""
    check_load(ctx)
    settings = Settings.load(ctx.get_config)
    bridge = _bridge()
    if bridge is None:
        bridge = _state.bridge = Bridge(settings, _data_dir())
    else:
        log.info("sorana-hermes: reloaded; the running bridge carries on (changes apply at the next restart)")
    bridge.not_the_reply = lambda: _not_the_reply(ctx)
    ctx.register_platform_handler("matrix", _attach)
    ctx.register_hook("pre_gateway_dispatch", _pre_dispatch)
    ctx.register_hook("pre_llm_call", _pre_llm_call)
    ctx.register_hook("on_stream_delta", _on_stream_delta)
    ctx.register_hook("on_stream_end", _on_stream_end)
    ctx.register_tool(
        name="matrix_call_ring",
        toolset="sorana_voice",
        schema=_ring_schema(bridge.settings),
        handler=_ring,
        check_fn=_ring_available,
        description="Phone the user with a voice call",
        emoji="📞",
    )
