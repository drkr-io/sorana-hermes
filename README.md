# Sorana for Hermes

Talk to [Hermes Agent](https://github.com/NousResearch/hermes-agent) in a Matrix voice call, interrupt a reply, and keep the transcript in the same DM.

[Engine](https://github.com/drkr-io/sorana) · [Go client](https://github.com/drkr-io/sorana-client-go) · [Python client](https://github.com/drkr-io/sorana-client-python)

Sorana handles Matrix calls, audio, turn detection, speech recognition and synthesis. This plugin connects to Sorana as its agent, sends each finished utterance to Hermes as a Matrix message, and streams the reply back to Sorana for playback. Hermes keeps its usual model and tools.

To try Sorana without Matrix or Hermes, start with the [engine quickstart](https://github.com/drkr-io/sorana/blob/main/docs/quickstart.md). It runs a simulated call with the Go or Python client. For a simulated call through this plugin, see the [integration tests](CONTRIBUTING.md#run-a-simulated-call).

## Before you answer a call

**The plugin automatically accepts calls from DMs that Sorana allows.** Limit that list to people you intend to answer. A second incoming call is rejected while a call is active.

- **Matrix gets a transcript.** The plugin opens a `Voice call` thread with a fresh Hermes session. It posts recognized speech and Hermes replies as Matrix notices. If thread creation fails, turns go directly to the DM instead. Notices are messages, not private or ephemeral notes.
- **Hermes gets context.** The first turn tells the model this is a call and how it started. By default it also includes the DM's latest compaction summary or, if none exists, recent conversation. This context is not posted as part of the transcript. Set `snapshot_tokens: 0` to omit the snapshot, including summaries. This does not disable transcription.
- **Typed replies can be heard.** During a call, messages you type in the same DM still get ordinary text replies, and Hermes speaks those replies on the call too.
- **Check provider access.** Sorana's speech providers process the audio or text needed for recognition and synthesis. Hermes sends the conversation to its configured model. Review those providers and your Matrix and Hermes retention settings before using sensitive material.

## Install

You need Python 3.11 or newer, Git, [uv](https://docs.astral.sh/uv/), and two working services:

1. **Hermes Agent** with the Matrix gateway connected. Confirm that Hermes answers a text message in the intended DM. The plugin is tested with Hermes **1.0.2** and uses [private gateway APIs](#hermes-compatibility).
2. **A [Sorana daemon](https://github.com/drkr-io/sorana)** configured for Matrix calls and real speech providers. Sorana handles calls using its own Matrix device for the assistant's account. Allow the intended DM in Sorana. The fake transport in the engine quickstart does not answer Matrix calls.

Run the following as the gateway user, using the default Hermes home. Set `HERMES_PYTHON` to the Python executable **the gateway uses**, not a new virtual environment. The example assumes a Hermes checkout under `~/.hermes/hermes-agent`.

```sh
HERMES_PYTHON="$HOME/.hermes/hermes-agent/venv/bin/python"
git clone https://github.com/drkr-io/sorana-client-python.git
uv pip install --python "$HERMES_PYTHON" ./sorana-client-python
"$HERMES_PYTHON" -c 'import sorana_client'

mkdir -p "$HOME/.hermes/plugins"
git clone https://github.com/drkr-io/sorana-hermes.git "$HOME/.hermes/plugins/sorana-hermes"
```

`sorana-client` is not published on PyPI. Install it from the checkout **before** enabling the plugin. Hermes loads the plugin directory itself; do not `pip install` this repository. If you have the older `matrix-call` plugin enabled, run `hermes plugins disable matrix-call` first. The two cannot answer the same calls.

## Connect Hermes to Sorana

Give the gateway a Sorana principal with the `agent` scope and select that principal as the daemon's `agent`. Use one of these connection methods:

- **Same host:** match `unix_uid` to the gateway process's numeric UID. The gateway must be able to access the daemon's Unix socket. For example, merge this into the **Sorana** configuration, replacing `1000` with the gateway UID:

  ```yaml
  agent: hermes
  principals:
    - name: hermes
      unix_uid: 1000
      scopes: [agent]
  ```

- **Different hosts:** use Sorana's mTLS listener. Set the principal's `mtls_uri_san` instead of `unix_uid` to match the URI SAN on the gateway's client certificate. Supply `address`, `ca_file`, `cert_file` and `key_file` in the plugin settings below.

Merge this example into **Hermes** `~/.hermes/config.yaml`. Replace the socket path with Sorana's configured path, or omit `socket` to use the client default. For mTLS, replace `socket` with the connection settings above.

```yaml
display:
  busy_input_mode: interrupt
plugins:
  entries:
    sorana-hermes:
      settings:
        socket: /run/sorana/agent.sock
        greeting: "Hello, how can I help?"
        snapshot_tokens: 0
```

Apply the daemon configuration, then enable the plugin:

```sh
hermes plugins enable sorana-hermes
```

Restart the Hermes gateway. The plugin starts its Sorana connection **when the Matrix adapter connects**.

### Make your first call

Start a voice call from the allowed Matrix DM. Listen for the greeting and look for the `Voice call` thread. Ask a question, check that your words appear in the thread, then speak over a long answer. Playback should stop and Hermes should respond to your new words.

### Let Hermes call you

Set `call_user` to a Matrix user ID such as `"@alex:example.org"` in the plugin settings and restart the gateway. The `matrix_call_ring` tool needs an existing DM and a connected Sorana daemon advertising `call.dial`. Leave `call_user` empty to keep it off.

The tool returns when the call is ringing, not when someone answers. On pickup, Sorana speaks the tool's `opening`; the optional `reason` goes to the model, not to playback. Outside ring hours the tool requires a nonempty `user_request` quoting an explicit request for a call at that time. The plugin does not independently verify the quote.

## Settings

All settings below belong under `plugins.entries.sorana-hermes.settings` in Hermes. Restart the gateway after changes.

| Setting | Default | Purpose |
| --- | --- | --- |
| `socket` | Client default | Local Sorana agent socket path. |
| `address` | Unset | mTLS `host:port`; takes precedence over `socket`. |
| `ca_file`, `cert_file`, `key_file` | Unset | Paths to the server's CA, client certificate chain and client private key. All three are required with `address`. |
| `server_name` | Address host | Name to verify on the server certificate. |
| `greeting` | `Hey! What's up?` | Incoming call greeting. Set to `""` for silence. |
| `language` | Sorana default | BCP 47 language tag for incoming and outgoing calls. |
| `call_user` | Unset | Matrix user ID for outgoing calls only. Does not restrict incoming calls. |
| `ring_hours_start`, `ring_hours_end` | `"09:00"`, `"22:00"` | Start inclusive, end exclusive. Hours can span midnight. |
| `ring_hours_timezone` | `UTC` | IANA time zone for ring hours. |
| `snapshot_turns` | `6` | Recent user turns and replies to include when no DM summary exists. |
| `snapshot_tokens` | `2000` | DM context budget, estimated at four characters per token. Zero disables the snapshot. |
| `backchannel_kinds` | Unset | Comma-separated Sorana Reaction kinds, in order of preference, that Sorana may play as short acknowledgements ("mm-hm") in your pauses. Each must be configured in Sorana's `reactions.kinds`. |

## During a call

- **Speech and tools.** Text after a tool call starts a separate Sorana response. The plugin converts voice tags such as `<laugh>`, `<sigh>`, `<|emotion:joy|>`, `<|style:…|>`, `<|prosody:pause|>` and `<|sfx:laughter|>` to Sorana expressions and strips the tags from speech and Matrix text. Background work such as `/btw`, reviews, cron jobs and delegated children stays silent.
- **How you sound.** When Sorana's `acoustic.prosody` is on, a turn can carry a model-only note when your voice stands out against earlier in the call: faster, louder, higher-pitched or more hesitant. The note is measured from the audio, not posted to Matrix, and omitted when nothing stands out.
- **Interruptions.** If Hermes is still generating, it can redirect the running turn to the new words. Otherwise, a new turn gets a note about which part of the interrupted reply played and which part did not. A redirected turn sees what it generated instead. If Sorana reopens an utterance because the caller kept talking, the plugin stops the old turn, edits the transcript notice and dispatches the revised text when it commits. Expiry or hangup can also stop a running turn.
- **Restarts.** With Sorana's `resume` feature, reconnecting within the daemon's grace window lets the gateway continue the same call and replay missed events. Protect `~/.hermes/plugin-data/sorana-hermes/`: `seqs.json` tracks handled messages and `calls.json` can contain caller, room, thread and session identifiers, turn revisions and a pending opening note. A plugin hot reload keeps the running connection; restart the gateway to apply updates.

## Troubleshooting

Check the gateway logs for `sorana-hermes:` messages.

| Symptom | What to check |
| --- | --- |
| Missing `sorana_client` or dependency resolution fails | Repeat the import command with the gateway's interpreter. Installing into this repository's development environment does not install into Hermes. |
| Plugin refuses to load | Disable `matrix-call` and check for a missing `PluginContext` API. |
| `voice calls are off` | Check the logged gateway API or busy-mode error. Set `display.busy_input_mode: interrupt` and remove any conflicting `HERMES_GATEWAY_BUSY_INPUT_MODE` override. `queue` and `steer` disable voice at startup. |
| Matrix text works but calls go unanswered | Check Sorana's allowed DMs, selected agent, socket permissions and UID or mTLS identity. A session without `matrix.room_id` is hung up. Restart the gateway after fixing a terminal connection failure. |
| Interruption is delayed | Check whether `/busy` changed the mode. Hermes may queue input while subagents run or context is being compressed. To silence busy acknowledgements in the thread, set `display.busy_ack_enabled: false`. |
| Ring tool missing | Check `call_user` and look for `Sorana offers no call.dial` in the gateway logs. Check Matrix configuration on the daemon. |

## Hermes compatibility

Versions other than 1.0.2 log a warning. The plugin checks `PluginContext.fork_origin` and `in_delegated_child` when it loads. It defers gateway checks until the Matrix adapter connects so plugin loading does not import a partially initialized gateway. Missing or incompatible gateway APIs leave voice off. See [compat.py](compat.py) for the checks.

Alongside `pre_gateway_dispatch`, `pre_llm_call`, `on_stream_delta` and `on_stream_end`, the plugin relies on:

- `MatrixAdapter`: `create_handoff_thread`, `_send_room_message`, `_build_inbound_event`, `handle_message`, `format_message`.
- `GatewayRunner`: `_session_key_for_source`, `_interrupt_running_turn`, `_drop_turn_slot`, `async_session_store`, `_load_busy_input_mode`, `_effective_busy_input_mode`.
- `SessionStore`: `peek_session_id`, `lookup_by_session_key`, `load_transcript`.
- `gateway.session_context._SESSION_TURN_EVENT` and `gateway.run_turn_setup_guard.cancel_preagent_setup`.

Stream callbacks run on separate workers, so `on_stream_end` may arrive before the last delta. A redirected turn can reuse both its turn ID and iteration. In that case the plugin speaks the successful request's final text so late words from the cancelled request cannot leak through.

## Contributing and license

See [Contributing](CONTRIBUTING.md) for local checks and simulated calls, and [Security](SECURITY.md) for private reports. Licensed under [Apache-2.0](LICENSE).
