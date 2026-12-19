# sorana-hermes

A [Hermes Agent](https://github.com/NousResearch/hermes-agent) plugin for real-time voice calls with
Hermes over Matrix, through the [Sorana](https://github.com/drkr-io/sorana) voice engine.

Sorana answers the Matrix call. It handles the audio, turn-taking, interruptions, speech
recognition and speech synthesis, and connects to this plugin as its Agent. The plugin hands each
finished user turn to Hermes as a message in the call's Matrix thread. Hermes answers it like any
other message, and the plugin streams the reply back to Sorana to be spoken. All media and models
run in Sorana; the plugin itself only needs `sorana-client`.

## How a call works

- **Answering.** Sorana offers a call ringing in a DM its Matrix configuration allows. The plugin
  accepts it unless another call is active, in which case it rejects it as busy. When the call
  starts, the plugin speaks the greeting.
- **A thread per call.** The plugin opens a `📞 Voice call` thread in the DM. Each committed user
  turn is posted there as a `🎙️ …` notice and dispatched to Hermes as a message in the thread, so
  every call gets a fresh Hermes session.
- **What the call's first turn knows.** It is told that it is a live voice call, how the call
  started (the greeting, or the opening and reason when the assistant rang), and a snapshot of
  the DM conversation. The snapshot is the DM's newest compaction summary if it has one, otherwise
  its last `snapshot_turns` turns within `snapshot_tokens` tokens. This note goes to the model
  only; the user's words stay as said.
- **Speaking.** Hermes's reply streams into a Sorana Response as it is generated. Voice tags the
  model writes become Sorana Expressions and are removed from the spoken text and from the Matrix
  text: Orpheus-style `<laugh>` and `<sigh>`, and Higgs-style `<|emotion:joy|>`, `<|style:…|>`,
  `<|prosody:pause|>` and `<|sfx:laughter|>`. Text after a tool call becomes its own Response.
- **Barge-in.** When the user talks over a reply, Sorana stops it, and the new turn goes to Hermes
  through its busy input mode, which must be `interrupt`. While Hermes is still generating, it
  redirects the running turn with the new words, and the turn's next answer is spoken as the reply
  to them. Otherwise the new words start a new Hermes turn. That turn is told what of the cut
  reply the user heard and what they did not; a redirected turn sees what it had generated
  instead.
- **Turns Sorana withdraws.** When a turn reopens because the user kept talking, its Hermes turn
  is stopped; the full turn is dispatched again when it commits. A Response that ends without new
  words, by TTL or hangup, also stops its Hermes turn.
- **Text during a call.** Hermes's Matrix messages in the call's thread are sent as `m.notice`, so
  clients do not notify for them. Anything the user types in the DM is answered as usual, as a
  normal message, and that reply is spoken too. Background output is never spoken: the self-improvement review,
  `/btw`, cron jobs, and late output of a superseded turn.
- **Ringing the user.** The `matrix_call_ring` tool lets the assistant phone `call_user` through
  Sorana's `call.dial`. It needs a Sorana with Matrix configured. Outside the ring hours the call
  is refused, unless the user explicitly asked to be called at that time.

## Requirements

- Hermes Agent 1.0.2. Other versions load with a warning if every API the plugin uses is still
  there; see [Hermes APIs](#hermes-apis).
- A Sorana daemon with its Matrix integration configured, reachable over its local agent socket
  or mTLS.
- Python 3.11 or later.

## Installation

1. Install the plugin as a Hermes user plugin:

   ```sh
   git clone https://github.com/drkr-io/sorana-hermes ~/.hermes/plugins/sorana-hermes
   ```

2. Make `sorana-client` installable. The plugin depends on `sorana-client`
   ([sorana-client-python](https://github.com/drkr-io/sorana-client-python)). Hermes installs
   plugin dependencies from package indexes, and `sorana-client` is not published to one yet. Until
   it is, install it into Hermes's environment from a checkout, for example:

   ```sh
   uv pip install --python <Hermes's python> ./sorana-client-python
   ```

   It accepts the grpcio and protobuf versions Hermes pins.

3. Disable the `matrix-call` plugin if you used it. The two must never answer the same calls, so
   this plugin refuses to load while `matrix-call` is enabled.

4. Enable the plugin: `hermes plugins enable sorana-hermes`. Then restart the gateway.

### Prepare Sorana

Give the gateway a Sorana principal with the `agent` scope, and make it the daemon's Agent.

- **Same host.** Match the gateway's Unix user ID: `unix_uid`.
- **Another host.** Use mTLS: `mtls_uri_san`, plus the `address`, `ca_file`, `cert_file` and
  `key_file` settings below.

Sorana's Matrix configuration decides which DMs may call. Its `call.dial` feature is what the ring
tool uses.

## Settings

Set these under `plugins.entries.sorana-hermes.settings` in `~/.hermes/config.yaml`:

| Setting | Default | Meaning |
| --- | --- | --- |
| `socket` | Sorana's default | Path of Sorana's agent socket |
| `address` | | `host:port` of Sorana's mTLS listener, used instead of the socket |
| `ca_file`, `cert_file`, `key_file` | | CA of Sorana's certificate, and the client certificate and key (mTLS) |
| `server_name` | | Name to check Sorana's certificate against, if not the address host |
| `greeting` | `Hey! What's up?` | Spoken when the assistant picks up; empty for none |
| `language` | Sorana's default | BCP 47 language for accepted and dialled calls |
| `call_user` | | Matrix user the ring tool calls; empty turns the tool off |
| `ring_hours_start`, `ring_hours_end` | `09:00`, `22:00` | Hours in which the assistant may ring unasked |
| `ring_hours_timezone` | `UTC` | IANA time zone of the ring hours |
| `snapshot_turns` | `6` | DM turns copied into a call's first turn |
| `snapshot_tokens` | `2000` | Token budget of that snapshot, at about 4 characters per token |

Hermes's own `display.busy_input_mode` must be `interrupt`, which is the default. Under `queue` or
`steer` the plugin leaves voice calls off and logs an error when the Matrix adapter connects,
because spoken barge-in would not stop the running turn. It also logs
a warning if `/busy` switches the mode while the gateway runs. Hermes itself queues instead of
interrupting while a turn has subagents running or compresses its context; a barge-in then waits
for the running turn. Hermes acknowledges a busy interrupt with a message in the thread, at most
every 30 seconds; `display.busy_ack_enabled: false` turns that off.

## Restarts and updates

- **Gateway restarts.** A call survives them. Sorana holds the call through its grace window. The
  plugin keeps its resume state under `~/.hermes/plugin-data/sorana-hermes/`: each Session's last
  handled message in `seqs.json`, and its room, thread and Hermes sessions in `calls.json`. After
  the restart the plugin resumes the call, and Sorana replays what it missed. The call goes on in
  the same thread and Hermes session.
- **Plugin updates.** An update hot-reloads the plugin inside the running gateway. The live Sorana
  connection and calls carry on. New code takes effect at the next gateway restart.

## Hermes APIs

Beyond its documented hooks (`pre_gateway_dispatch`, `pre_llm_call`, `on_stream_delta` and
`on_stream_end`), the plugin uses these private Hermes APIs:

- `MatrixAdapter`: `create_handoff_thread`, `_send_room_message`, `_build_inbound_event`,
  `handle_message` and `format_message`.
- `GatewayRunner`: `_session_key_for_source`, `_interrupt_running_turn`, `_drop_turn_slot`,
  `async_session_store`, `_load_busy_input_mode` and `_effective_busy_input_mode`.
- `gateway.session_context._SESSION_TURN_EVENT`: the message a running Hermes turn answers.
- `gateway.run_turn_setup_guard.cancel_preagent_setup`: ends a turn interrupted during its setup.
- `SessionStore`: `peek_session_id`, `lookup_by_session_key` and `load_transcript`.

It also calls `PluginContext.fork_origin` and `in_delegated_child` to keep forks and delegated
children silent. The plugin checks that each of these exists with the parameters it passes: the
`PluginContext` ones when it loads, refusing to load when one is missing or has changed; the
others when the Matrix adapter connects, leaving voice calls off and logging an error when one is.
Loading the plugin does not import the gateway: Hermes loads plugins on worker threads under a
load deadline, while the gateway itself may still be starting.

It also relies on two behaviours of Hermes's stream hooks: each hook callback runs on its own
worker thread, so `on_stream_end` can arrive before the last `on_stream_delta`; and a redirected
turn keeps its turn ID and streams its answer as the next iteration.

## Development

The development environment resolves `sorana-client` from a sibling checkout,
`../sorana-client-python`, through `[tool.uv.sources]` in `pyproject.toml`.

```sh
uv sync
uv run ruff check . && uv run ruff format --check .
uv run pytest
```

The tests load the repository root as a directory plugin the same way Hermes does. They run it
against a stub of the Hermes modules and hooks it uses (`tests/hermes_stub.py`).

The integration tests (`-m integration`) also need Go and an engine checkout at `../sorana`, or
`$SORANA_ENGINE_DIR`. They build the daemon and run it with the fake call transport and a scripted
fake speech recognizer, then hold a call end to end: they check the dispatched turns, barge-in and
heard notes, a hot reload, and a gateway restart with resume. `$SORANA_BIN` names a prebuilt daemon
instead.

## License

Apache-2.0; see [LICENSE](LICENSE).
