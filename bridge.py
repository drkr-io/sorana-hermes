"""The voice bridge: Sorana Sessions in, Hermes turns and spoken replies out.

One ``Bridge`` per gateway process holds the Sorana client and the live
calls. Everything that touches its state runs on the gateway's event loop:
Hermes's stream hooks and ``pre_llm_call`` run on worker threads and hand
their work over to the loop.

A call has two lanes, each a Hermes session whose replies are spoken:

- the thread lane: the call's Matrix thread, where every committed user
  Turn is posted as a 🎙️ notice and dispatched to Hermes as a message; its
  replies are solicited Responses carrying the Sorana Turn ID;
- the DM lane: the DM itself, where what the user types during the call is
  answered as usual, and the reply is also spoken, unsolicited.

A lane speaks only the Hermes turn started by the latest message dispatched
in it, so background output (the self-improvement review, /btw forks,
cron) and late output of a superseded turn stay silent.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import sorana_client
from sorana_client import v1

from . import snapshot
from .expressions import SpeechText, Spoken, strip_tags
from .settings import Settings
from .store import CallRecord, CallStore

log = logging.getLogger("sorana_hermes")

THREAD_NAME = "📞 Voice call"
#: How long on_stream_end waits for deltas still in flight on other hook threads.
END_SETTLE_S = 0.3
#: How long the ring tool waits for Sorana's answer to call.dial.
DIAL_TIMEOUT_S = 30.0
#: How long a Hermes turn waits for its Turn's acoustic observation, once the
#: call has had one: Sorana sends it shortly after the commit.
OBSERVATION_WAIT_S = 0.5

_TERMINAL = frozenset(
    {
        v1.RESPONSE_STATE_KIND_COMPLETED,
        v1.RESPONSE_STATE_KIND_CANCELLED,
        v1.RESPONSE_STATE_KIND_EXPIRED,
        v1.RESPONSE_STATE_KIND_INTERRUPTED,
    }
)
# Responses that end without new user words: the Hermes turn behind them is stopped.
_STOP_TURN = frozenset({v1.RESPONSE_END_REASON_TTL, v1.RESPONSE_END_REASON_HANGUP})
# Endings the model is not told about: it withdrew the reply itself, or the call is over.
_NO_NOTE = frozenset({v1.RESPONSE_END_REASON_AGENT_CANCEL, v1.RESPONSE_END_REASON_HANGUP})


@dataclasses.dataclass(eq=False)
class Reply:
    """One spoken Sorana Response: one Hermes (turn, iteration), or a greeting."""

    lane: Lane
    key: tuple[str, int] | None
    writer: sorana_client.ResponseWriter
    speech: SpeechText = dataclasses.field(default_factory=SpeechText)
    fed: str = ""  # raw text fed from the stream, tags included
    stream_done: bool = False  # Hermes finished streaming it
    terminal: bool = False  # Sorana reported a terminal state


class Lane:
    """A Hermes session whose replies a call speaks."""

    def __init__(self, kind: str, key: str = "") -> None:
        self.kind = kind
        self.key = key  # Hermes session key
        self.session_id = ""  # Hermes session ID, resolved from the key
        self.turn = ""  # the Hermes turn speaking
        # The Sorana Turn ID ("" for a typed message) of a message dispatched in
        # the lane whose Hermes turn has not streamed yet; None when none is due.
        self.due: str | None = None
        self.sorana_turn = ""  # the Sorana Turn the speaking Hermes turn answers
        self.past_turns: set[str] = set()
        self.runs: dict[str, str] = {}  # Hermes turn ID -> message ID of the message it answers
        self.done_keys: set[tuple[str, int]] = set()
        self.unfinished: set[tuple[str, int]] = set()
        self.reply: Reply | None = None
        self.notes: dict[str, str] = {}  # response ID -> heard note for the next turn

    def is_current(self, turn_id: str) -> bool:
        """Only the turn of the latest message dispatched in the lane speaks.
        A new turn takes over only while a dispatch is due; a turn nobody
        sent a message for stays silent, as does late output of an older one."""
        if turn_id == self.turn:
            return True
        if turn_id in self.past_turns:
            return False
        if self.due is None:
            self.past_turns.add(turn_id)
            log.info(
                "sorana-hermes: Hermes turn %s in the %s lane answers no dispatched message; silent", turn_id, self.kind
            )
            return False
        if self.turn:
            self.past_turns.add(self.turn)
        self.turn, self.sorana_turn, self.due = turn_id, self.due, None
        return True


class Call:
    """A live Session with a Matrix room."""

    def __init__(self, bridge: Bridge, session: sorana_client.Session, record: CallRecord) -> None:
        self.bridge = bridge
        self.session = session
        self.record = record
        self.thread_lane = Lane("thread", record.thread_key)
        self.dm_lane = Lane("dm", record.dm_key)
        self.thread: asyncio.Future[str] | None = None
        self.replies: dict[str, Reply] = {}  # live Responses by ID
        self.reported: dict[str, Reply] = {}  # ended Responses waiting for a Delivery report
        self.pending_events: dict[str, str] = {}  # Matrix event ID -> Sorana Turn ID
        self.events: dict[str, str] = {}  # Sorana Turn ID -> message ID of its last dispatch
        self.withdrawn: set[str] = set()  # message IDs dispatched for Turns Sorana reopened
        self.notices: dict[str, str] = {}  # Sorana Turn ID -> event ID of its 🎙️ notice
        self.observations: dict[str, v1.AcousticObservation] = {}  # by Sorana Turn ID
        self._observed = asyncio.Event()
        self.observed_any = False  # Sorana sends acoustic observations in this call
        self.ended = False
        self._ops: asyncio.Queue[Callable[[], Awaitable[None]] | None] = asyncio.Queue()
        self._worker = asyncio.create_task(self._work(), name=f"sorana-hermes-{session.id}")

    @property
    def lanes(self) -> tuple[Lane, Lane]:
        return self.thread_lane, self.dm_lane

    def enqueue(self, op: Callable[[], Awaitable[None]]) -> None:
        """Runs ``op`` after every op enqueued before it: sends to Sorana keep
        the order Hermes streamed in."""
        self._ops.put_nowait(op)

    async def _work(self) -> None:
        while (op := await self._ops.get()) is not None:
            try:
                await op()
            except sorana_client.NotConnectedError as e:
                log.warning("sorana-hermes: not connected to Sorana, dropped a send: %s", e)
            except Exception:
                log.exception("sorana-hermes: sending to Sorana failed")

    async def stop(self) -> None:
        self._ops.put_nowait(None)
        with contextlib.suppress(asyncio.CancelledError):
            await self._worker

    def observe(self, m: v1.AcousticObservation) -> None:
        self.observations[m.turn_id] = m
        self.observed_any = True
        self._observed.set()

    async def observation(self, turn_id: str, revision: int, wait: float) -> v1.AcousticObservation | None:
        """The acoustic observation of ``turn_id`` at ``revision`` or later,
        waiting up to ``wait`` seconds: Sorana sends it shortly after the
        commit."""
        loop = asyncio.get_running_loop()
        end = loop.time() + wait
        while (m := self.observations.get(turn_id)) is None or m.revision < revision:
            left = end - loop.time()
            if left <= 0:
                return None
            self._observed.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._observed.wait(), left)
        return m

    def thread_root(self) -> asyncio.Future[str]:
        """The call's Matrix thread root; posts it on first use."""
        if self.thread is None:
            if self.record.thread_root:
                self.thread = asyncio.get_running_loop().create_future()
                self.thread.set_result(self.record.thread_root)
            else:
                self.thread = asyncio.ensure_future(self._post_thread())
        return self.thread

    async def _post_thread(self) -> str:
        adapter = self.bridge.adapter
        try:
            root = await adapter.create_handoff_thread(self.record.room_id, THREAD_NAME) if adapter else None
        except Exception:
            log.exception("sorana-hermes: posting the call thread in %s failed", self.record.room_id)
            root = None
        if not root:
            log.warning("sorana-hermes: no call thread in %s; the call's turns go to the DM", self.record.room_id)
        self.record.thread_root = root or ""
        self.bridge.store.save()
        return self.record.thread_root

    # Replies.

    def start_reply(self, lane: Lane, key: tuple[str, int] | None, turn_id: str) -> Reply:
        writer = self.session.response(turn_id=turn_id)
        log.info(
            "sorana-hermes: Response %s for Turn %r from Hermes turn %s in the %s lane",
            writer.response_id,
            turn_id,
            key,
            lane.kind,
        )
        reply = Reply(lane, key, writer)
        self.replies[writer.response_id] = reply
        self.enqueue(writer.start)
        return reply

    def write(self, reply: Reply, spoken: Spoken) -> None:
        if not spoken.text and not spoken.expressions:
            return

        async def op() -> None:
            if not reply.terminal and not reply.writer.finished:
                await reply.writer.write(spoken.text, spoken.expressions)

        self.enqueue(op)

    def finish(self, reply: Reply) -> None:
        """Ends the Response: its text is complete."""
        reply.stream_done = True
        self.write(reply, reply.speech.flush())

        async def op() -> None:
            if not reply.terminal and not reply.writer.finished:
                await reply.writer.done()

        self.enqueue(op)

    def cancel(self, reply: Reply) -> None:
        reply.stream_done = True

        async def op() -> None:
            if not reply.terminal:
                await reply.writer.cancel()

        self.enqueue(op)

    def say(self, text: str) -> None:
        """Speaks ``text`` as an unsolicited Response."""
        reply = self.start_reply(self.thread_lane, None, "")
        reply.fed = text
        self.write(reply, reply.speech.feed(text))
        self.finish(reply)


class Bridge:
    def __init__(self, settings: Settings, data_dir: Path) -> None:
        self.settings = settings
        self.data_dir = data_dir
        self.store = CallStore(data_dir / "calls.json")
        self.seqs = sorana_client.FileStore(data_dir / "seqs.json")
        self.loop: asyncio.AbstractEventLoop | None = None
        self.adapter: Any = None
        self.gateway: Any = None
        self.session_store: Any = None
        self.client: sorana_client.Client | None = None
        self.calls: dict[str, Call] = {}  # by Session ID
        self._task: asyncio.Task[None] | None = None
        # Ringing dials, by idempotency key, with the opening line and the
        # first-turn note for when the user answers.
        self._ringing: dict[str, tuple[sorana_client.Dial, str, str]] = {}
        self._watchers: set[asyncio.Task[None]] = set()
        self._foreign: set[str] = set()  # Hermes session IDs known to belong to no call
        self._busy_warned = False
        # Why the stream hook running now is not the reply of its
        # conversation (a fork); "" when it is. Set by the plugin.
        self.not_the_reply: Callable[[], str] = lambda: ""

    # Lifecycle.

    def attach(self, adapter: Any) -> None:
        """The Matrix adapter connected: starts the Sorana client once per
        process and routes Matrix text through the call rules."""
        self.adapter = adapter
        self.loop = asyncio.get_running_loop()
        _wrap_adapter(adapter, self)
        if self._task is None or self._task.done():
            self._task = self.loop.create_task(self._run(), name="sorana-hermes-client")

    def _channel(self) -> Any:
        s = self.settings
        if s.address:
            return sorana_client.mtls_channel(
                s.address,
                ca_file=s.ca_file,
                cert_file=s.cert_file,
                key_file=s.key_file,
                server_name=s.server_name or None,
            )
        return sorana_client.unix_channel(s.socket or None)

    async def _run(self) -> None:
        channel = self._channel()
        client = self.client = sorana_client.Client(
            channel,
            lambda session: CallHandler(self, session),
            store=self.seqs,
            client_name="sorana-hermes",
        )
        watcher = asyncio.create_task(self._check_features(client))
        try:
            await client.run()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("sorana-hermes: the Sorana connection failed for good; voice calls are off")
        finally:
            watcher.cancel()
            await channel.close()

    async def _check_features(self, client: sorana_client.Client) -> None:
        await client.wait_connected()
        ack = client.hello_ack
        features = set(ack.features) if ack else set()
        if "resume" not in features:
            log.warning("sorana-hermes: Sorana does not offer resume; calls end when the gateway restarts")
        if "call.dial" not in features:
            log.info("sorana-hermes: Sorana offers no call.dial (Matrix not configured?); the ring tool is off")

    async def close(self) -> None:
        """Disconnects without ending calls: Sorana keeps them through its
        grace window, and the next gateway process resumes them."""
        for watcher in list(self._watchers):
            watcher.cancel()
        self._ringing.clear()
        if self.client is not None:
            await self.client.close()
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        for call in list(self.calls.values()):
            await call.stop()
        self.calls.clear()

    # Thread hand-over: anything from a hook thread runs on the loop.

    def call_soon(self, fn: Callable[..., Any], *args: Any) -> None:
        loop = self.loop
        if loop is None or loop.is_closed():
            return
        if _running_loop() is loop:
            fn(*args)
        else:
            loop.call_soon_threadsafe(fn, *args)

    def run_on_loop(self, coro: Callable[[], Awaitable[Any]], timeout: float) -> Any:
        """Runs ``coro()`` on the loop from another thread and waits for it."""
        loop = self.loop
        if loop is None or loop.is_closed():
            return None
        if _running_loop() is loop:
            raise RuntimeError("run_on_loop called on the gateway loop")
        return asyncio.run_coroutine_threadsafe(coro(), loop).result(timeout)  # type: ignore[arg-type]

    # Sorana Sessions.

    def active_calls(self) -> list[Call]:
        return [c for c in self.calls.values() if not c.ended]

    def call_threads(self) -> set[tuple[str, str]]:
        """The (room, thread root) of each active call with a thread."""
        return {(c.record.room_id, c.record.thread_root) for c in self.active_calls() if c.record.thread_root}

    async def on_ring(self, session: sorana_client.Session, ring: v1.CallRing) -> None:
        if any(c.session.id != session.id for c in self.active_calls()):
            log.info("sorana-hermes: rejecting a call from %s: another call is active", ring.caller)
            await session.reject()
            return
        await session.accept(self.settings.language)

    async def on_started(self, session: sorana_client.Session, started: v1.SessionStarted) -> None:
        if session.id in self.calls:
            return  # replayed after a resume
        room = started.metadata.get("matrix.room_id", "")
        if not room:
            log.warning("sorana-hermes: Session %s has no Matrix room; hanging up", session.id)
            await session.hangup()
            return
        caller = started.metadata.get("matrix.caller", "") or next(iter(started.participants), "")
        dial = session.dial
        ringing = self._ringing.pop(dial.idempotency_key, None) if dial is not None else None
        if ringing is not None:
            _, spoken, note = ringing
        else:
            spoken = self.settings.greeting
            note = (
                f"The user just called you; you (the assistant) picked up and said: \u201c{spoken}\u201d."
                if spoken
                else "The user just called you."
            )
        record = CallRecord(room_id=room, caller=caller, opening=note)
        self.store.put(session.id, record)
        call = self.calls[session.id] = Call(self, session, record)
        call.thread_root()
        if self.settings.backchannel_kinds:
            await session.reaction_policy(self.settings.backchannel_kinds)
        if spoken:
            call.say(spoken)

    async def on_resume(self, session: sorana_client.Session) -> None:
        if session.id in self.calls:
            return
        record = self.store.get(session.id)
        if record is None:
            return  # not started yet when the gateway went down
        log.info("sorana-hermes: resuming the call in %s", record.room_id)
        self.calls[session.id] = Call(self, session, record)

    async def on_committed(self, session: sorana_client.Session, t: v1.TurnTranscript) -> None:
        call = self.calls.get(session.id)
        text = t.text.strip()
        if call is None or call.ended or not text:
            return
        if call.record.dispatched.get(t.turn_id, 0) >= t.revision:
            return  # replayed after a restart: Hermes has it
        root = await call.thread_root()
        adapter = self.adapter
        if adapter is None:
            log.warning("sorana-hermes: no Matrix adapter; dropping a turn")
            return
        room = call.record.room_id
        content: dict[str, Any] = {"msgtype": "m.text", "body": text}
        notice: dict[str, Any] = {"msgtype": "m.notice", "body": f"🎙️ {text}"}
        relates_to: dict[str, Any] = {}
        if root:
            relates_to = {"rel_type": "m.thread", "event_id": root}
            content["m.relates_to"] = relates_to
            notice["m.relates_to"] = {**relates_to, "is_falling_back": True, "m.in_reply_to": {"event_id": root}}
        if original := call.notices.get(t.turn_id):
            # A reopened Turn committed again: its notice is edited, not repeated.
            notice = {
                "msgtype": "m.notice",
                "body": f"* {notice['body']}",
                "m.new_content": {"msgtype": "m.notice", "body": notice["body"]},
                "m.relates_to": {"rel_type": "m.replace", "event_id": original},
            }
        # Posted by Hermes's own account, so it never comes back as input.
        event_id = await adapter._send_room_message(room, notice)
        call.notices.setdefault(t.turn_id, event_id)
        event = await adapter._build_inbound_event(room, call.record.caller, event_id, text, content, relates_to)
        if event is None:
            log.warning("sorana-hermes: the Matrix adapter refused the transcript event in %s", room)
            return
        call.record.dispatched[t.turn_id] = t.revision
        self.store.save()
        lane = call.thread_lane if root else call.dm_lane
        message_id = str(getattr(event, "message_id", "") or event_id)
        call.pending_events[message_id] = t.turn_id
        call.events[t.turn_id] = message_id
        lane.due = t.turn_id
        self._foreign.clear()
        await adapter.handle_message(event)

    async def on_observation(self, session: sorana_client.Session, m: v1.AcousticObservation) -> None:
        call = self.calls.get(session.id)
        if call is not None and not call.ended:
            call.observe(m)

    async def on_reopened(self, session: sorana_client.Session, m: v1.TurnReopened) -> None:
        call = self.calls.get(session.id)
        if call is None or call.record.dispatched.pop(m.turn_id, None) is None:
            return
        self.store.save()
        if message_id := call.events.pop(m.turn_id, None):
            call.withdrawn.add(message_id)
            for lane in call.lanes:
                lane.past_turns.update(tid for tid, mid in lane.runs.items() if mid == message_id)
        for lane in call.lanes:
            if lane.due == m.turn_id:
                # Hermes may already have folded it into the running turn.
                lane.due = None
            elif lane.sorana_turn != m.turn_id or not lane.turn:
                continue
            if lane.turn:
                lane.past_turns.add(lane.turn)
                lane.turn = ""
            if lane.reply is not None:
                lane.done_keys.add(lane.reply.key or ("", 0))
                call.cancel(lane.reply)
                lane.reply = None
            self._interrupt(lane, "the user kept speaking")

    async def on_response_state(self, session: sorana_client.Session, m: v1.ResponseState) -> None:
        call = self.calls.get(session.id)
        if call is None or m.state not in _TERMINAL:
            return
        reply = call.replies.pop(m.response_id, None)
        if reply is None:
            return
        reply.terminal = True
        lane = reply.lane
        if lane.reply is reply:
            if reply.key is not None:
                lane.done_keys.add(reply.key)
            lane.reply = None
            if not reply.stream_done and m.reason in _STOP_TURN:
                self._interrupt(lane, "the spoken reply ended")
        if m.state != v1.RESPONSE_STATE_KIND_COMPLETED and m.reason not in _NO_NOTE and reply.writer.text:
            lane.notes[m.response_id] = snapshot.heard_note(reply.writer.text, None)
            call.reported[m.response_id] = reply

    async def on_delivery_report(self, session: sorana_client.Session, m: v1.DeliveryReport) -> None:
        call = self.calls.get(session.id)
        reply = call.reported.pop(m.response_id, None) if call else None
        if reply is not None and m.response_id in reply.lane.notes:
            reply.lane.notes[m.response_id] = snapshot.heard_note(reply.writer.text, m)

    async def on_end(self, session: sorana_client.Session) -> None:
        call = self.calls.pop(session.id, None)
        self.store.remove(session.id)
        if call is None:
            return
        call.ended = True
        for lane in call.lanes:
            if lane.due is not None or (lane.reply is not None and not lane.reply.stream_done):
                self._interrupt(lane, "the call ended")
        await call.stop()

    def _interrupt(self, lane: Lane, why: str) -> None:
        """Stops the lane's running Hermes turn."""
        gateway = self.gateway
        if gateway is None or not lane.key:
            return
        try:
            from gateway.run_turn_setup_guard import cancel_preagent_setup

            generation = gateway._interrupt_running_turn(
                lane.key,
                interrupt_reason=f"voice call: {why}",
                invalidation_reason="sorana_voice",
                tool_reason="sorana-hermes",
            )
            # The rest of /stop (_interrupt_and_clear_session): a turn still
            # in its pre-agent setup has no agent to interrupt, so its setup
            # is ended; and the interrupted turn's finalizer releases only its
            # own, now stale, generation, so without dropping the slot the
            # session stays busy and queues every later message for good.
            cancel_preagent_setup(gateway, lane.key)
            gateway._drop_turn_slot(lane.key, run_generation=generation)
        except Exception:
            log.exception("sorana-hermes: interrupting the Hermes turn failed")

    # Dialling.

    async def ring(self, opening: str, note: str) -> dict[str, str]:
        """Rings the configured user through Sorana's call.dial."""
        if not self.settings.call_user:
            return {"status": "error", "error": "no call_user is configured"}
        if self.active_calls() or self._ringing:
            return {"status": "already_in_call"}
        client = self.client
        if client is None or not client.connected:
            return {"status": "error", "error": "not connected to Sorana"}
        if "call.dial" not in client.features:
            return {"status": "error", "error": "dialling is not supported by this Sorana"}
        try:
            dial = await client.dial(
                matrix_user=self.settings.call_user,
                language=self.settings.language,
                idempotency_key=f"ring-{uuid.uuid4().hex}",
                timeout=DIAL_TIMEOUT_S,
            )
        except TimeoutError:
            return {"status": "error", "error": "Sorana did not answer the dial"}
        except sorana_client.SoranaError as e:
            return {"status": "error", "error": str(e) or type(e).__name__}
        outcome, message = dial.outcome, dial.result.message
        if outcome == v1.CALL_DIAL_OUTCOME_RINGING:
            self._ringing[dial.idempotency_key] = (dial, opening, note)
            watcher = asyncio.create_task(self._watch(dial))
            self._watchers.add(watcher)
            watcher.add_done_callback(self._watchers.discard)
            return {"status": "ringing"}
        if outcome == v1.CALL_DIAL_OUTCOME_ALREADY_IN_CALL:
            return {"status": "already_in_call"}
        if outcome == v1.CALL_DIAL_OUTCOME_REFUSED:
            return {"status": "refused", "error": message or "Sorana refused the call"}
        return {"status": "error", "error": message or "dialling failed"}

    async def _watch(self, dial: sorana_client.Dial) -> None:
        """Forgets a ringing dial the user did not answer."""
        try:
            answer = await dial.wait()
        except sorana_client.DialLostError as e:
            answer = e
        if isinstance(answer, sorana_client.Session):
            return  # on_started took its opening
        self._ringing.pop(dial.idempotency_key, None)
        why = answer if isinstance(answer, Exception) else v1.SessionStateReason.Name(answer)
        log.info("sorana-hermes: the call to %s was not answered: %s", self.settings.call_user, why)

    # Hermes hooks, on the loop.

    def on_dispatch(self, event: Any, gateway: Any, session_store: Any) -> None:
        """pre_gateway_dispatch: learns the Hermes session keys of the call's
        lanes and which lane the message makes due."""
        self.gateway = gateway
        if session_store is not None:
            self.session_store = session_store
        source = getattr(event, "source", None)
        room = getattr(source, "chat_id", None)
        call = next((c for c in self.active_calls() if c.record.room_id == room), None)
        if call is None or source is None:
            return
        self._foreign.clear()
        key = gateway._session_key_for_source(source)
        if not self._busy_warned and (mode := gateway._effective_busy_input_mode(source)) != "interrupt":
            # /busy changes the mode at runtime; the load check saw interrupt.
            self._busy_warned = True
            log.warning("sorana-hermes: busy input mode is %r; spoken barge-in needs 'interrupt'", mode)
        message_id = str(getattr(event, "message_id", "") or "")
        thread_id = getattr(source, "thread_id", None)
        if message_id in call.pending_events:
            # A transcript the bridge dispatched; its lane is already due.
            turn = call.pending_events.pop(message_id)
            lane = call.thread_lane if thread_id else call.dm_lane
            if lane.due is None:
                lane.due = turn
        elif thread_id and thread_id == call.record.thread_root:
            lane = call.thread_lane
            lane.due = ""
        elif not thread_id:
            lane = call.dm_lane
            lane.due = ""
        else:
            return  # another thread of the DM
        if lane.key != key:
            lane.key, lane.session_id = key, ""
        call.record.thread_key = call.thread_lane.key
        if not call.record.dm_key:
            call.record.dm_key = (
                key if not thread_id else gateway._session_key_for_source(dataclasses.replace(source, thread_id=None))
            )
            call.dm_lane.key = call.dm_lane.key or call.record.dm_key
        self.store.save()

    def lane_for(self, session_id: str) -> tuple[Call, Lane] | None:
        """The call lane whose Hermes session is ``session_id``. Each lane's
        session ID is read from its key every time: Hermes gives a key a new
        session when it resets or splits one."""
        if not session_id:
            return None
        store = self.session_store
        calls = self.active_calls()
        for call in calls:
            for lane in call.lanes:
                if store is not None and lane.key:
                    lane.session_id = store.peek_session_id(lane.key) or lane.session_id
                if lane.session_id == session_id:
                    return call, lane
        if calls and session_id not in self._foreign:
            self._foreign.add(session_id)
            log.info(
                "sorana-hermes: Hermes session %s is in no call lane (lanes: %s)",
                session_id,
                [(lane.kind, lane.session_id) for call in calls for lane in call.lanes],
            )
        return None

    def on_delta(self, session_id: str, turn_id: str, iteration: int, delta: str) -> None:
        found = self.lane_for(session_id)
        if found is None or not delta:
            return
        call, lane = found
        key = (turn_id, iteration)
        if key in lane.done_keys or key in lane.unfinished or not lane.is_current(turn_id):
            return
        reply = self._reply_for(call, lane, key)
        if reply is None:
            log.info("sorana-hermes: Hermes turn %s iteration %d is behind a later one; silent", turn_id, iteration)
            return
        reply.fed += delta
        call.write(reply, reply.speech.feed(delta))

    def on_stream_end(self, session_id: str, turn_id: str, iteration: int, final_text: str, finished: bool) -> None:
        found = self.lane_for(session_id)
        if found is None:
            return
        call, lane = found
        key = (turn_id, iteration)
        if not finished:
            # Hermes can refund the iteration and retry with the same key.
            # Delta and end hooks run on separate workers: late cancelled text
            # is indistinguishable from retry deltas. Trust only the next
            # successful end's complete text for this key.
            log.info("sorana-hermes: Hermes turn %s ended unfinished in the %s lane", turn_id, lane.kind)
            lane.unfinished.add(key)
            if lane.reply is not None and lane.reply.key == key:
                call.cancel(lane.reply)
                lane.reply = None
            return
        if key in lane.unfinished:
            self._finish_reply(call, lane, key, final_text)
            return
        assert self.loop is not None
        self.loop.call_later(END_SETTLE_S, self._finish_reply, call, lane, key, final_text)

    def _finish_reply(self, call: Call, lane: Lane, key: tuple[str, int], final_text: str) -> None:
        if call.ended or key in lane.done_keys:
            return
        if not final_text and (lane.reply is None or lane.reply.key != key):
            # Tool-only iteration: no speech and no reason to consume a pending turn.
            lane.done_keys.add(key)
            return
        if not lane.is_current(key[0]):
            return
        reply = self._reply_for(call, lane, key)
        lane.done_keys.add(key)
        if reply is None:
            return
        # Hermes prefixes the first delta after a tool call or a redirect with a
        # paragraph break that the final text lacks.
        fed = reply.fed.lstrip("\n")
        if final_text.startswith(fed):
            call.write(reply, reply.speech.feed(final_text[len(fed) :]))
        elif final_text:
            log.info("sorana-hermes: the final reply differs from what streamed; speaking what streamed")
        call.finish(reply)
        lane.reply = None

    def _reply_for(self, call: Call, lane: Lane, key: tuple[str, int]) -> Reply | None:
        """The Response streaming ``key``; None when a later iteration of the
        turn already speaks. A new iteration of the same turn (text after a
        tool call) completes the previous one first; a new turn withdraws the
        old turn's Response."""
        reply = lane.reply
        if reply is not None and reply.key == key:
            return reply
        # Hermes's interrupt busy mode redirects or steers a running turn with
        # a new message instead of starting a turn, so a new iteration of the
        # current turn while a message is due answers that message.
        redirected = lane.due is not None
        if reply is not None and reply.key is not None:
            if reply.key[0] == key[0] and reply.key[1] > key[1]:
                return None
            lane.done_keys.add(reply.key)
            if reply.key[0] == key[0] and not redirected:
                call.finish(reply)
            else:
                call.cancel(reply)
        if redirected:
            lane.sorana_turn, lane.due = lane.due, None
        lane.reply = call.start_reply(lane, key, lane.sorana_turn)
        return lane.reply

    async def context_for(self, session_id: str, turn_id: str = "", message_id: str = "") -> str:
        """pre_llm_call: live speaking guidance, first-turn DM context and delivery notes.
        ``message_id`` is that of the message the Hermes turn answers."""
        found = self.lane_for(session_id)
        if found is None:
            return ""
        call, lane = found
        withdrawn = bool(message_id) and message_id in call.withdrawn
        log.info(
            "sorana-hermes: Hermes turn %s in the %s lane answers %s%s",
            turn_id,
            lane.kind,
            message_id or "an unknown message",
            " (withdrawn)" if withdrawn else "",
        )
        if withdrawn:
            # Its Turn reopened while Hermes was still setting the turn up,
            # where an interrupt cannot reach it. It runs on, unheard; the
            # Turn's next dispatch answers.
            if turn_id:
                lane.past_turns.add(turn_id)
            return ""
        if message_id and turn_id:
            lane.runs[turn_id] = message_id
        # Hermes discards pre_llm_call context after each turn.
        parts = [snapshot.LIVE_CALL_CONTEXT]
        if lane is call.thread_lane and call.record.opening:
            parts.append(call.record.opening)
            call.record.opening = ""
            self.store.save()
            if snap := await asyncio.to_thread(self._dm_snapshot, call.record.dm_key):
                parts.append(snap)
        if lane.notes:
            parts.append(snapshot.notes_context(lane.notes.values()))
            lane.notes.clear()
        turn = next((t for t, m in call.events.items() if m == message_id), None) if message_id else None
        if turn is not None:
            wait = OBSERVATION_WAIT_S if call.observed_any else 0.0
            obs = await call.observation(turn, call.record.dispatched.get(turn, 0), wait)
            call.observations.pop(turn, None)
            if obs is not None and (note := snapshot.prosody_note(obs)):
                parts.append(note)
        return "\n\n".join(parts)

    def _dm_snapshot(self, dm_key: str) -> str:
        store = self.session_store
        if store is None or not dm_key:
            return ""
        try:
            dm_session = store.peek_session_id(dm_key)
            transcript = store.load_transcript(dm_session) if dm_session else []
        except Exception:
            log.exception("sorana-hermes: reading the DM transcript failed")
            return ""
        return snapshot.dm_snapshot(
            transcript, turns=self.settings.snapshot_turns, tokens=self.settings.snapshot_tokens
        )


class CallHandler(sorana_client.SessionHandler):
    """Hands one Session's messages to the bridge."""

    def __init__(self, bridge: Bridge, session: sorana_client.Session) -> None:
        super().__init__(session)
        self.bridge = bridge

    async def on_call_ring(self, m: v1.CallRing) -> None:
        await self.bridge.on_ring(self.session, m)

    async def on_started(self, m: v1.SessionStarted) -> None:
        await self.bridge.on_started(self.session, m)

    async def on_resume(self) -> None:
        await self.bridge.on_resume(self.session)

    async def on_transcript(self, m: v1.TurnTranscript) -> None:
        if m.committed:
            await self.bridge.on_committed(self.session, m)

    async def on_turn_reopened(self, m: v1.TurnReopened) -> None:
        await self.bridge.on_reopened(self.session, m)

    async def on_acoustic_observation(self, m: v1.AcousticObservation) -> None:
        await self.bridge.on_observation(self.session, m)

    async def on_response_state(self, m: v1.ResponseState) -> None:
        await self.bridge.on_response_state(self.session, m)

    async def on_delivery_report(self, m: v1.DeliveryReport) -> None:
        await self.bridge.on_delivery_report(self.session, m)

    async def on_error(self, m: v1.SessionError) -> None:
        log.warning("sorana-hermes: Session %s error %s: %s", self.session.id, m.code, m.message)

    async def on_end(self) -> None:
        await self.bridge.on_end(self.session)


def _wrap_adapter(adapter: Any, bridge: Bridge) -> None:
    """Matrix text in an active call's thread goes out as m.notice, and no
    Matrix text shows the model's voice tags. Wrapped once per adapter
    instance."""
    if getattr(adapter, "_sorana_hermes_wrapped", False):
        return
    adapter._sorana_hermes_wrapped = True
    send, fmt = adapter._send_room_message, adapter.format_message

    async def send_room_message(chat_id: str, msg_content: dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        relates_to = msg_content.get("m.relates_to") or {}
        in_call_thread = (
            relates_to.get("rel_type") == "m.thread" and (chat_id, relates_to.get("event_id")) in bridge.call_threads()
        )
        if in_call_thread and msg_content.get("msgtype") == "m.text":
            msg_content = {**msg_content, "msgtype": "m.notice"}
            new = msg_content.get("m.new_content")
            if isinstance(new, dict) and new.get("msgtype") == "m.text":
                msg_content["m.new_content"] = {**new, "msgtype": "m.notice"}
        return await send(chat_id, msg_content, *args, **kwargs)

    def format_message(content: str, *args: Any, **kwargs: Any) -> Any:
        return fmt(strip_tags(content), *args, **kwargs)

    adapter._send_room_message = send_room_message
    adapter.format_message = format_message


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def now() -> datetime:
    return datetime.now(UTC)
