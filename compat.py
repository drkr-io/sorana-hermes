"""What the plugin needs from Hermes, checked when it loads and when the
Matrix adapter connects.

The plugin uses Hermes's supported hooks plus a fixed list of private APIs
(see README). Private APIs change without notice, so each one is checked
here, rather than failing in the middle of a call: the plugin refuses to
load when its own context or config rules it out, and leaves voice calls
off when a gateway or Matrix adapter API is missing or has changed shape.

The gateway checks wait for the adapter to connect, so loading the plugin
never imports the gateway: Hermes loads plugins on worker threads under a
load deadline, while the gateway itself may still be starting.
"""

from __future__ import annotations

import inspect
import logging
from collections.abc import Callable
from typing import Any

log = logging.getLogger("sorana_hermes")

#: Hermes releases this plugin was tested with.
TESTED_HERMES_VERSIONS: tuple[str, ...] = ("1.0.2",)

#: The voice plugin this one replaces; both must never answer calls.
OLD_PLUGIN = "matrix-call"

# Private APIs, with the parameters the plugin passes.
MATRIX_ADAPTER_APIS: dict[str, tuple[str, ...]] = {
    "create_handoff_thread": ("parent_chat_id", "name"),
    "_build_inbound_event": ("room_id", "sender", "event_id", "body", "source_content", "relates_to"),
    "handle_message": ("event",),
    "_send_room_message": ("chat_id", "msg_content"),
    "format_message": ("content",),
}
GATEWAY_APIS: dict[str, tuple[str, ...]] = {
    "_session_key_for_source": ("source",),
    "_interrupt_running_turn": ("session_key", "interrupt_reason", "invalidation_reason"),
    "_drop_turn_slot": ("session_key", "run_generation"),
    "async_session_store": (),
    "_load_busy_input_mode": (),
    "_effective_busy_input_mode": ("source",),
}
SESSION_STORE_APIS: dict[str, tuple[str, ...]] = {
    "lookup_by_session_key": ("session_key",),
    "load_transcript": ("session_id",),
    "peek_session_id": ("session_key",),
}
PLUGIN_CONTEXT_APIS: dict[str, tuple[str, ...]] = {
    "fork_origin": (),
    "in_delegated_child": (),
}


class LoadRefused(RuntimeError):
    """The plugin must not load in this Hermes; the message says why."""


def api_problems(owner: Any, label: str, apis: dict[str, tuple[str, ...]]) -> list[str]:
    """Problems with ``owner`` (a class or an instance) against ``apis``."""
    problems = []
    for name, params in apis.items():
        attr = inspect.getattr_static(owner, name, None)
        if attr is None:
            problems.append(f"{label}.{name} is missing")
            continue
        if not params or isinstance(attr, property):
            continue
        fn = getattr(owner, name)
        try:
            have = inspect.signature(fn).parameters
        except (TypeError, ValueError):
            continue
        if any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in have.values()):
            continue
        names = [n for n in have if n != "self"]
        if names[: len(params)] != list(params) and not set(params) <= set(names):
            problems.append(f"{label}.{name} takes ({', '.join(names)}), not ({', '.join(params)})")
    return problems


def old_plugin_enabled(config: dict[str, Any], has_plugin: Callable[[str], bool]) -> bool:
    """Whether the old voice plugin is loaded, or enabled in the config."""
    if has_plugin(OLD_PLUGIN):
        return True
    plugins = config.get("plugins") or {}
    enabled = plugins.get("enabled") or []
    disabled = plugins.get("disabled") or []
    return OLD_PLUGIN in enabled and OLD_PLUGIN not in disabled


def hermes_version() -> str:
    try:
        from hermes_cli.version_info import get_version_info

        return get_version_info().base_version.removeprefix("v")
    except Exception:
        return "unknown"


def gateway_problems(adapter: Any) -> list[str]:
    """Everything in the running gateway that keeps voice calls from
    working; empty when they may start. ``adapter`` is the connected Matrix
    adapter. Call it only once the gateway is up (see the module doc)."""
    problems = api_problems(type(adapter), "MatrixAdapter", MATRIX_ADAPTER_APIS)
    try:
        from gateway.run import GatewayRunner
        from gateway.run_turn_setup_guard import cancel_preagent_setup  # noqa: F401
        from gateway.session import SessionStore
        from gateway.session_context import _SESSION_TURN_EVENT  # noqa: F401
    except ImportError as e:
        return [*problems, f"cannot import the Hermes gateway: {e}"]
    problems += api_problems(GatewayRunner, "GatewayRunner", GATEWAY_APIS)
    problems += api_problems(SessionStore, "SessionStore", SESSION_STORE_APIS)
    if hasattr(GatewayRunner, "_load_busy_input_mode"):
        mode = GatewayRunner._load_busy_input_mode()
        if mode != "interrupt":
            problems.append(
                f"display.busy_input_mode is {mode!r}: spoken barge-in needs 'interrupt' "
                "(or unset HERMES_GATEWAY_BUSY_INPUT_MODE)"
            )
    return problems


def load_problems(ctx: Any) -> list[str]:
    """What keeps the plugin from loading in this Hermes; empty when it may
    load. ``ctx`` is the PluginContext. Gateway APIs are checked later, by
    :func:`gateway_problems`."""
    problems = api_problems(type(ctx), "PluginContext", PLUGIN_CONTEXT_APIS)
    try:
        from hermes_cli.config import load_config_readonly

        config = load_config_readonly() or {}
    except ImportError as e:
        problems.append(f"cannot read the Hermes config: {e}")
        config = {}
    if old_plugin_enabled(config, ctx.has_plugin):
        problems.append(f"the {OLD_PLUGIN} plugin is enabled; disable it before enabling this one")
    version = hermes_version()
    if version not in TESTED_HERMES_VERSIONS:
        log.warning("sorana-hermes: tested with Hermes %s, running on %s", ", ".join(TESTED_HERMES_VERSIONS), version)
    return problems


def check_load(ctx: Any) -> None:
    """Raises LoadRefused unless the plugin may load."""
    problems = load_problems(ctx)
    if problems:
        raise LoadRefused("sorana-hermes refuses to load: " + "; ".join(problems))
