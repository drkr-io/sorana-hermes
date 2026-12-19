"""A stub of the parts of Hermes the plugin uses, mirroring Hermes Agent
v1.0.2 (NousResearch/hermes-agent at 750c82d8c6ea29fe0d431cd71d4baef86692eb64).

It installs fake ``gateway``, ``hermes_cli``, ``plugins`` and Matrix adapter
modules, and runs agent turns the way that gateway does:

- ``pre_gateway_dispatch`` on the event loop at ingress;
- ``pre_llm_call`` on the agent thread, once per turn;
- stream hooks on one worker thread per callback;
- busy input in interrupt mode: a new message in a session whose model
  request is streaming redirects the running turn (same turn ID, next
  iteration); otherwise it stops the running turn and queues the message
  as the next turn;
- run generations: an interrupt bumps the session's generation, and a
  turn's finalizer releases the session and starts the next queued message
  only while its own generation is current. A turn still in its pre-agent
  setup cannot be interrupted; once stale it runs on, and its reply is
  discarded.

Comments cite ``path:line`` at that commit for what each piece mimics.
"""

from __future__ import annotations

import asyncio
import contextvars
import importlib.util
import itertools
import queue
import sys
import threading
import time
import types
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = "hermes_plugins.sorana_hermes"
STUB_MODULES = (
    "gateway",
    "gateway.run",
    "gateway.run_turn_setup_guard",
    "gateway.session",
    "gateway.session_context",
    "hermes_cli",
    "hermes_cli.config",
    "hermes_cli.version_info",
    "plugins",
    "plugins.plugin_storage",
    "plugins.platforms",
    "plugins.platforms.matrix",
    "plugins.platforms.matrix.adapter",
)
# hermes_cli/middleware.py:16, added to every hook payload
# (hermes_cli/plugins_dispatch.py:699, agent/plugin_stream_hooks.py:68).
SCHEMA_VERSION = "hermes.observer.v1"
# gateway/session_context.py:55, bound to the MessageEvent of the turn running.
TURN_EVENT: contextvars.ContextVar[Any] = contextvars.ContextVar("HERMES_SESSION_TURN_EVENT", default=None)


def load_plugin() -> types.ModuleType:
    """Imports the repository root as a directory plugin, as Hermes does,
    evicting a previous copy first (a hot reload)."""
    for name in [n for n in sys.modules if n == PACKAGE or n.startswith(PACKAGE + ".")]:
        del sys.modules[name]
    parent = sys.modules.setdefault("hermes_plugins", types.ModuleType("hermes_plugins"))
    parent.__path__ = []  # type: ignore[attr-defined]
    spec = importlib.util.spec_from_file_location(PACKAGE, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)])
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[PACKAGE] = module
    spec.loader.exec_module(module)
    return module


@dataclass
class SessionSource:  # gateway/session.py:71
    chat_id: str
    user_id: str = ""
    platform: str = "matrix"
    thread_id: str | None = None


@dataclass
class MessageEvent:  # as plugins/platforms/matrix/adapter.py:2023 builds it
    text: str
    source: SessionSource
    message_id: str


class SessionStore:  # gateway/session.py:864
    """Session keys to session IDs, and OpenAI-format transcripts."""

    def __init__(self) -> None:
        self.ids: dict[str, str] = {}
        self.transcripts: dict[str, list[dict[str, Any]]] = {}
        self._n = itertools.count(1)

    def ensure(self, session_key: str) -> str:
        if session_key not in self.ids:
            self.ids[session_key] = f"sess-{next(self._n)}"
        return self.ids[session_key]

    def lookup_by_session_key(self, session_key: str) -> Any:  # gateway/session.py:1567
        sid = self.ids.get(session_key)
        return types.SimpleNamespace(session_id=sid) if sid else None

    def peek_session_id(self, session_key: str) -> str | None:  # gateway/session.py:1575
        return self.ids.get(session_key)

    def load_transcript(self, session_id: str) -> list[dict[str, Any]]:  # gateway/session_transcript.py:660
        return list(self.transcripts.get(session_id, []))


class PluginContext:  # hermes_cli/plugins_context.py
    """The PluginContext calls the plugin makes, with their v1.0.2 signatures."""

    def __init__(self, settings: dict[str, Any], plugins: tuple[str, ...] = ()) -> None:
        self.settings = settings
        self.plugins = plugins
        self.hooks: dict[str, list[Callable[..., Any]]] = {}
        self.platform_handlers: dict[str, list[Callable[..., Any]]] = {}
        self.tools: dict[str, dict[str, Any]] = {}
        self.fork = ""  # what fork_origin() reports for the code running now

    def has_plugin(self, plugin_id: str) -> bool:  # :59
        return plugin_id in self.plugins

    def get_config(self, key: str, default: Any = None) -> Any:  # :80
        return self.settings.get(key, default)

    def register_tool(  # :302
        self,
        name: str,
        toolset: str,
        schema: dict[str, Any],
        handler: Callable[..., Any],
        check_fn: Callable[..., Any] | None = None,
        requires_env: list[str] | None = None,
        is_async: bool = False,
        description: str = "",
        emoji: str = "",
        override: bool = False,
        default_platforms: tuple[str, ...] | list[str] = (),
    ) -> None:
        self.tools[name] = {
            "toolset": toolset,
            "schema": schema,
            "handler": handler,
            "check_fn": check_fn,
            "description": description,
            "emoji": emoji,
        }

    def in_delegated_child(self, *, include_subprocesses: bool = False) -> bool:  # :489
        return False

    def fork_origin(self) -> str:  # :495
        return self.fork

    def register_platform_handler(self, platform: str, factory: Callable[..., Any]) -> None:  # :728
        self.platform_handlers.setdefault(platform, []).append(factory)

    def register_hook(self, hook_name: str, callback: Callable[..., Any], *, hold_stream: bool = False) -> None:  # :841
        self.hooks.setdefault(hook_name, []).append(callback)


class StreamHooks:
    """agent/plugin_stream_hooks.py: each stream hook callback gets its own
    queue and daemon worker thread (:60-80, :133-145), so a callback never
    runs on the token path and ``on_stream_delta`` and ``on_stream_end`` run
    on different threads."""

    def __init__(self, callbacks: Callable[[str], list[Callable[..., Any]]]) -> None:
        self.callbacks = callbacks
        self.workers: dict[tuple[str, int], queue.SimpleQueue[dict[str, Any]]] = {}
        self.lock = threading.Lock()

    def enqueue(self, hook_name: str, **payload: Any) -> None:
        payload.setdefault("telemetry_schema_version", SCHEMA_VERSION)
        for callback in self.callbacks(hook_name):
            with self.lock:
                q = self.workers.get((hook_name, id(callback)))
                if q is None:
                    q = self.workers[(hook_name, id(callback))] = queue.SimpleQueue()
                    threading.Thread(target=self._work, args=(callback, q), daemon=True).start()
            q.put(payload)

    @staticmethod
    def _work(callback: Callable[..., Any], q: queue.SimpleQueue[dict[str, Any]]) -> None:
        while True:
            callback(**q.get())


@dataclass
class Turn:
    session_key: str
    text: str
    turn_id: str = ""
    context: str = ""
    reply: str = ""
    redirects: list[str] = field(default_factory=list)  # corrections applied to the turn
    finished: bool = False
    generation: int = 0  # the session's run generation when the turn started
    agent_ready: bool = False  # past the pre-agent setup, promoted to the session's slot
    in_setup: bool = True  # in the pre-agent setup
    setup_stopped: bool = False  # the pre-agent setup was cancelled
    model_active: bool = False  # a model request is streaming (agent/turn_api_call.py:137)
    stop: threading.Event = field(default_factory=threading.Event)
    pending_redirect: queue.SimpleQueue[str] = field(default_factory=queue.SimpleQueue)
    task: asyncio.Task[None] | None = None


def cancel_preagent_setup(runner: GatewayRunner, session_key: str) -> bool:  # gateway/run_turn_setup_guard.py:102
    """Ends the session's turn if it is still in its setup ``stop_grace`` from now."""
    turn = runner.running.get(session_key)
    if turn is None or not turn.in_setup:
        return False

    def cancel() -> None:
        if turn.in_setup:
            turn.setup_stopped = True

    asyncio.get_running_loop().call_later(runner.stop_grace, cancel)
    return True


class GatewayRunner:  # gateway/run.py
    busy_mode = "interrupt"

    def __init__(
        self,
        store: SessionStore,
        reply: Callable[[str], str],
        delta_delay: float = 0.02,
        setup_delay: float = 0.0,
    ) -> None:
        self.session_store = store
        self.ctx: PluginContext | None = None
        self.adapter: MatrixAdapter | None = None
        self.reply = reply
        self.delta_delay = delta_delay
        self.setup_delay = setup_delay  # the pre-agent setup of each turn
        self.stop_grace = 3.0  # gateway/run_turn_setup_guard.py:28
        self.turns: list[Turn] = []
        self.running: dict[str, Turn] = {}  # each session's slot
        self.generations: dict[str, int] = {}
        self.queued: dict[str, list[MessageEvent]] = {}
        self.interrupts: list[tuple[str, str]] = []
        self.stream_hooks = StreamHooks(self.hooks)

    @classmethod
    def _load_busy_input_mode(cls) -> str:  # gateway/run_config_loaders.py:446
        return cls.busy_mode

    def _effective_busy_input_mode(self, source: SessionSource) -> str:  # gateway/run_config_loaders.py:566
        return self._load_busy_input_mode()

    def _session_key_for_source(self, source: SessionSource) -> str:  # gateway/run.py:3350
        key = f"agent:main:matrix:dm:{source.chat_id}"
        return f"{key}:{source.thread_id}" if source.thread_id else key

    @property
    def async_session_store(self) -> SessionStore:  # gateway/run.py:3544
        return self.session_store

    def _interrupt_running_turn(  # gateway/run_agent_cache.py:508
        self, session_key: str, *, interrupt_reason: str, invalidation_reason: str, tool_reason: str | None = None
    ) -> int:
        """Interrupts the slot's agent, if the turn has one yet, and bumps the
        run generation; it leaves the slot to the caller (:532)."""
        self.interrupts.append((session_key, interrupt_reason))
        if (turn := self.running.get(session_key)) and turn.agent_ready:
            turn.stop.set()
        generation = self.generations[session_key] = self.generations.get(session_key, 0) + 1
        return generation

    def _drop_turn_slot(self, session_key: str, *, run_generation: int | None = None) -> None:  # run_agent_cache.py:338
        if run_generation is None or self.generations.get(session_key, 0) == run_generation:
            self.running.pop(session_key, None)

    def _release(self, turn: Turn) -> None:
        """The turn's finalizer releases only its own generation
        (gateway/run_inbound.py:1480), then the next queued message runs."""
        key = turn.session_key
        if self.generations.get(key, 0) != turn.generation:
            return
        if self.running.get(key) is turn:
            del self.running[key]
        if queued := self.queued.get(key):
            self._start(key, queued.pop(0))

    def hooks(self, name: str) -> list[Callable[..., Any]]:
        assert self.ctx is not None
        return list(self.ctx.hooks.get(name, []))

    async def handle(self, event: MessageEvent) -> None:
        """The adapter's message handler: ingress hook, then busy handling or a
        new agent turn."""
        # gateway/run_inbound_hooks.py:144-148, through ainvoke_hook (hermes_cli/plugins_dispatch.py:686).
        for hook in self.hooks("pre_gateway_dispatch"):
            result = hook(
                event=event,
                gateway=self,
                session_store=self.session_store,
                telemetry_schema_version=SCHEMA_VERSION,
            )
            if asyncio.iscoroutine(result):
                await result
        key = self._session_key_for_source(event.source)
        previous = self.running.get(key)
        if previous is not None:
            # Interrupt mode redirects a plain-text message into the running turn
            # while its model request streams (gateway/run_busy.py:893-899,
            # agent/interrupt_control.py:383-433) ...
            if previous.model_active and not previous.stop.is_set():
                previous.pending_redirect.put(event.text)
                return
            # ... otherwise it interrupts the turn's agent, if it has one yet,
            # and queues the message as the next one (gateway/run_busy.py:1139-1149).
            if previous.agent_ready:
                previous.stop.set()
            self.queued.setdefault(key, []).append(event)
            return
        self._start(key, event)

    def _start(self, key: str, event: MessageEvent) -> None:
        turn = Turn(key, event.text, generation=self.generations.get(key, 0))
        self.turns.append(turn)
        self.running[key] = turn
        turn.task = asyncio.create_task(self._run(turn, event))

    async def _run(self, turn: Turn, event: MessageEvent) -> None:
        TURN_EVENT.set(event)
        # The pre-agent setup (gateway/run_turn_setup_guard.py); a turn that
        # went stale meanwhile skips the agent promotion (gateway/run_turn.py:1113)
        # but still runs.
        await asyncio.sleep(self.setup_delay)
        turn.in_setup = False
        if turn.setup_stopped:
            self._release(turn)
            return
        turn.agent_ready = self.generations.get(turn.session_key, 0) == turn.generation
        sid = self.session_store.ensure(turn.session_key)
        turn.turn_id = f"t-{self.turns.index(turn) + 1}-{sid}"
        transcript = self.session_store.transcripts.setdefault(sid, [])
        first = not transcript
        # agent/turn_context.py:947-959, on the agent thread.
        contexts = await asyncio.to_thread(
            lambda: [
                h(
                    session_id=sid,
                    task_id=sid,
                    turn_id=turn.turn_id,
                    user_message=turn.text,
                    conversation_history=list(transcript),
                    is_first_turn=first,
                    model="stub",
                    platform="matrix",
                    parent_session_id="",
                    sender_id=event.source.user_id,
                    telemetry_schema_version=SCHEMA_VERSION,
                )
                for h in self.hooks("pre_llm_call")
            ]
        )
        turn.context = "\n".join(c["context"] if isinstance(c, dict) else c for c in contexts if c)
        turn.reply = self.reply(turn.text)
        await asyncio.to_thread(self._stream, turn, sid)
        # A stale turn's result is discarded (gateway/run_turn_persistence.py:966).
        current = self.generations.get(turn.session_key, 0) == turn.generation
        if current:
            transcript.append({"role": "user", "content": turn.text})
            transcript += [{"role": "user", "content": t} for t in turn.redirects]
            transcript.append({"role": "assistant", "content": turn.reply})
        if turn.finished and current and self.adapter is not None:
            body = self.adapter.format_message(turn.reply)
            content: dict[str, Any] = {"msgtype": "m.text", "body": body}
            if event.source.thread_id:
                content["m.relates_to"] = {"rel_type": "m.thread", "event_id": event.source.thread_id}
            await self.adapter._send_room_message(event.source.chat_id, content)
        self._release(turn)

    def _stream(self, turn: Turn, sid: str) -> None:
        """The turn's model requests, streaming word by word on this agent
        thread. A redirect cancels the request and the next iteration answers
        the correction (agent/turn_iteration_prep.py:372-408)."""
        iteration, needs_break = 1, False
        while True:
            # agent/stream_delivery.py:414-421
            base = {"turn_id": turn.turn_id, "iteration": iteration, "session_id": sid}
            base |= {"model": "stub", "provider": "stub", "surface": "matrix"}
            redirected = False
            turn.model_active = True
            self.stream_hooks.enqueue("on_stream_start", **base)
            for i, word in enumerate(turn.reply.split(" ")):
                if turn.stop.is_set():
                    break
                if not turn.pending_redirect.empty():
                    redirected = True
                    break
                delta = word if i == 0 else " " + word
                if i == 0 and needs_break:  # agent/stream_delivery.py:437-442
                    delta = "\n\n" + delta
                self.stream_hooks.enqueue("on_stream_delta", **base, delta=delta, kind="text")
                time.sleep(self.delta_delay)
            turn.model_active = False
            if redirected:
                # The cancelled request ends with its error (agent/chat_completion_helpers.py:2418-2420).
                self.stream_hooks.enqueue("on_stream_end", **base, final_text="", finished=False, error="redirected")
                correction = turn.pending_redirect.get()
                turn.redirects.append(correction)
                turn.reply = self.reply(correction)
                iteration, needs_break = iteration + 1, True
                continue
            turn.finished = not turn.stop.is_set()
            # agent/chat_completion_helpers.py:2422-2424 (finished) or :2418-2420 (interrupted)
            final = turn.reply if turn.finished else ""
            error = None if turn.finished else "interrupted"
            self.stream_hooks.enqueue("on_stream_end", **base, final_text=final, finished=turn.finished, error=error)
            return


class MatrixAdapter:  # plugins/platforms/matrix/adapter.py:624
    """Hermes's Matrix adapter, recording what it sends."""

    def __init__(self, gateway: GatewayRunner) -> None:
        self.gateway = gateway
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.sent_ids: list[str] = []  # the event ID of each of ``sent``
        self.threads: list[str] = []
        self._ids = itertools.count(1)

    async def _send_room_message(self, chat_id: str, msg_content: dict[str, Any]) -> str:  # :1255
        self.sent.append((chat_id, msg_content))
        self.sent_ids.append(f"$ev{next(self._ids)}-{id(self)}")
        return self.sent_ids[-1]

    async def create_handoff_thread(self, parent_chat_id: str, name: str) -> str | None:  # :1261
        root = await self._send_room_message(parent_chat_id, {"msgtype": "m.text", "body": name})
        self.threads.append(root)
        return root

    def format_message(self, content: str) -> str:  # :1604
        return content

    async def _build_inbound_event(  # :2002
        self,
        room_id: str,
        sender: str,
        event_id: str,
        body: str,
        source_content: dict[str, Any],
        relates_to: dict[str, Any],
        ctx: tuple[Any, ...] | None = None,
        **extra: Any,
    ) -> MessageEvent | None:
        thread = relates_to.get("event_id") if relates_to.get("rel_type") == "m.thread" else None
        return MessageEvent(body, SessionSource(room_id, sender, thread_id=thread), event_id)

    async def handle_message(self, event: MessageEvent) -> None:  # gateway/platforms/base.py:3784
        await self.gateway.handle(event)

    def notices(self) -> list[dict[str, Any]]:
        return [c for _, c in self.sent if c.get("msgtype") == "m.notice"]


class Hermes:
    """The installed stub modules and their knobs."""

    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.config: dict[str, Any] = {}
        self.version = "1.0.2"
        self.modules: dict[str, types.ModuleType] = {}
        for name in STUB_MODULES:
            self.modules[name] = types.ModuleType(name)
            self.modules[name].__path__ = []  # type: ignore[attr-defined]
        m = self.modules
        m["gateway.run"].GatewayRunner = GatewayRunner  # type: ignore[attr-defined]
        m["gateway.session"].SessionStore = SessionStore  # type: ignore[attr-defined]
        m["gateway.session"].SessionSource = SessionSource  # type: ignore[attr-defined]
        m["gateway.session_context"]._SESSION_TURN_EVENT = TURN_EVENT  # type: ignore[attr-defined]
        m["gateway.run_turn_setup_guard"].cancel_preagent_setup = cancel_preagent_setup  # type: ignore[attr-defined]
        # hermes_cli/config.py:1807
        m["hermes_cli.config"].load_config_readonly = lambda: self.config  # type: ignore[attr-defined]
        # hermes_cli/version_info.py:305
        m["hermes_cli.version_info"].get_version_info = lambda: types.SimpleNamespace(  # type: ignore[attr-defined]
            base_version=self.version
        )
        # plugins/plugin_storage.py:27
        m["plugins.plugin_storage"].plugin_data_dir = lambda name: data_dir / name  # type: ignore[attr-defined]
        m["plugins.platforms.matrix.adapter"].MatrixAdapter = MatrixAdapter  # type: ignore[attr-defined]

    def install(self) -> None:
        sys.modules.update(self.modules)

    def uninstall(self) -> None:
        for name in STUB_MODULES:
            sys.modules.pop(name, None)
        for name in [n for n in sys.modules if n == PACKAGE or n.startswith(PACKAGE + ".")]:
            del sys.modules[name]
        state = sys.modules.pop("_sorana_hermes_state", None)
        GatewayRunner.busy_mode = "interrupt"
        del state
