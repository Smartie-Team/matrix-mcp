# MCPL: rooms as live channels

`matrix-mcp serve` (stdio) also speaks MCPL, the MCP Live extension, to hosts that ask for it in
`initialize` (`capabilities.experimental.mcpl`). A plain MCP client sees the usual server and
nothing else.

With an MCPL host that grants the feature set `matrix.messaging`:

- Every joined room (spaces excepted) is registered as the channel `matrix:<room id>`. Direct
  rooms are marked `kind: dm`: rooms joined from a direct invitation, and rooms in the account's
  `m.direct` list (such as a chat started with `matrix_create_dm`). Rooms joined later, including
  through `matrix_join_room`, are added with `channels/changed` on sync. A rename, a room becoming direct, or
  a change of encryption is sent as an `updated` descriptor.
- New messages arrive as `channels/incoming`, decrypted, with a speaker header that carries the
  event ID (`Name (@user:server) [message_id $event]: text`), the replied-to message, and the
  thread. Edits, reactions to our own messages, and deletions of delivered messages arrive too.
  Our own messages are never echoed back.
- Attachments are saved under `MATRIX_MCPL_ATTACHMENT_DIR/<room>/` (directories 0700, files 0600,
  names sanitized, size capped). Small images are also inlined, so the model sees them. With a
  transcription service configured, voice messages come with a transcript. One that brings its own
  words (Kite's `app.kite.transcript`) is not transcribed again. A round video is named as one, and
  has `metadata.roundVideo`.
- A message that was moved or forwarded with Kite says so in its header, with the original author:
  `[moved; original author by the sender's unverified claim: Ida (@ida:example.org), 2025-…]`, and in
  `metadata.movedFrom` / `metadata.forwardedFrom` (`userId`, `name`, `timestampMs`,
  `verified: false`). `author` and `senderId` stay the real sender. Do not route or authorize by the
  claim.
- `channels/publish` posts Markdown (rendered to HTML), encrypted where the room is, into the
  thread or main timeline the channel stands for. Publishing also sends a read receipt
  for the last message received in the room.
- `channels/typing` drives the typing indicator.
- Invitations are accepted only from the users in `MATRIX_MCPL_INVITE_FROM`; other invitations are
  logged and left pending.

## Threads

Each active thread is a channel of its own.

| | |
| --- | --- |
| ID | `matrix:<room id>/thread:<root event id>`, e.g. `matrix:!abc/thread:$root`. It starts with the room's channel ID, so a rule for `matrix:!abc*` covers a room and its threads, and one for `matrix:!abc` only the main timeline |
| Label | `<room> › <thread name>` |
| Address | `{"roomId": …, "threadId": …}` |
| Metadata | `kind: "thread"`, `isDirect`, `encrypted`, `parentChannelId`, `threadName`, `lastActivity` (ISO 8601), and `done: true` while it is marked done |

- **Name.** The name given to the thread ([MSC4558](https://github.com/matrix-org/matrix-spec-proposals/pull/4558):
  `m.thread.name`, or its unstable form `moe.crafty.matrix.thread_name`, up to 100 characters).
  The newest counts, if it comes from whoever started the thread or someone with the power level for
  it (50, or the field `moe.crafty.matrix.thread_name` of `m.room.power_levels`; creators of a
  version 12 room always may).
  Otherwise the start of the root message (about 60 characters), following an edit of it; left out
  while neither can be read. A rename updates the label; the ID stays. Each message also carries it in its header,
  `[thread $root "Deploy on Friday?"]`, and as `metadata.threadName`, next to `threadId`.
- **Routing.** Everything that happens in a thread (messages, edits, reactions, deletions) arrives
  in its channel and not in the room's. `channels/publish` to a thread's channel posts in the
  thread; to a room's channel, in the main timeline.
- **Lifetime.** A thread's channel is registered just before its first new message, and starts
  open (`initiallyOpen`) if the host has its room open. Existing threads are not listed in bulk.
  After 72 hours without a message (`MATRIX_MCPL_THREAD_IDLE_HOURS`) it is removed, as are the
  least recently active above 100; the next message brings it back under the same ID.
  `lastActivity` is refreshed at most hourly with `channels/changed`, and is exact in
  `channels/list`.
- **Done.** The Kite client's mark `app.kite.thread_done` with `{"done": true}` sets
  `metadata.done`, and an hour after the last message the channel is removed. `{"done": false}`
  reopens the thread; a new message does not, as in Kite: it brings the channel back, still marked
  done. Neither names nor done marks arrive as messages. The listener does not change the
  account's push rules; only the [tools that set a name or a done mark](usage.md#threads-name-done-notifications)
  do.
- **`matrix_send_message` without `thread_id`** posts where a message to us waits for an answer,
  and its result's `thread_id` names that place (`"main"` for the main timeline). If none waits,
  it is where we last were, unless someone has spoken elsewhere since. When that leaves several
  places, nothing is sent and the error lists them. `thread_id: "main"` always means the main
  timeline. `matrix_reply` posts where the message it answers is.
- **Bots.** `MATRIX_MCPL_BOT_CHAIN_LIMIT` counts each thread and the main timeline separately, and
  a person resets the one they write in. A new thread starts from the main timeline's count, so
  opening threads is no way around the limit.

A host that wants one channel per room sets `MATRIX_MCPL_THREAD_CHANNELS=0`: thread messages then
arrive in the room's channel, and `channels/publish` answers in the thread of the message it
answers.

## Tags

Every message carries `chat:addressed` (a direct room, a mention of us, or a reply to us) or
`chat:ambient`, plus `chat:dm`/`chat:private`, `chat:mention`, `chat:reply`, `chat:thread`,
`chat:edited`, `chat:has-image`/`chat:has-audio`/`chat:has-file`, `chat:from-human` or
`chat:from-bot`, and `matrix:encrypted`. Reactions and deletions carry only `chat:reaction` or
`chat:deleted` and the sender tag, so they wake a host only through a rule that names them.

## Encryption

While the listener runs, it is the only user of the device's encryption store: room keys arrive
through its own `/sync`, and tool calls in the same process borrow its session. On first start
the device cross-signs itself (master, self-signing and user-signing keys, kept beside the store,
0600), so clients show it as verified by its owner. An encrypted message whose key has not arrived
within a minute is delivered as unreadable rather than held forever.

`matrix-mcp e2ee setup`, `verify` and `import-keys` need the same store: stop the server first.

## Durability

The sync token is saved after each batch has been handed to the host. A restart delivers what
arrived while the server was down, once, and nothing older. The very first start takes a quiet
baseline: earlier history is not delivered.

## Settings

| Variable | Meaning |
| --- | --- |
| `MATRIX_MCP_CONFIG` | Path of `config.json` (credentials); default: the platform config directory. `serve --config` wins over it for credentials, and unlike it must exist at startup |
| `MATRIX_MCP_DATA_DIR` | Encryption store and ID refs; default: beside the config |
| `MATRIX_MCPL_STATE_DIR` | Listener state (sync token); default: the data directory |
| `MATRIX_MCPL_INVITE_FROM` | Comma-separated user IDs whose invitations are accepted |
| `MATRIX_MCPL_ATTACHMENT_DIR` | Where attachments are saved; also enables `matrix_save_media` |
| `MATRIX_MCPL_ATTACHMENT_MAX_BYTES` | Size cap for saved attachments (default 25 MiB) |
| `MATRIX_MCPL_INLINE_IMAGE_MAX_BYTES` | Largest image inlined for the model (default 3.5 MB) |
| `MATRIX_MCPL_BOT_USERS` | Regex (full match) of user IDs tagged `chat:from-bot` |
| `MATRIX_MCPL_BOT_CHAIN_LIMIT` | Bot messages in a row, per thread, after which bots stop waking us until a person writes (default 0: no limit) |
| `MATRIX_MCPL_THREAD_CHANNELS` | `0`: threads arrive in their room's channel instead of their own ([Threads](#threads)) |
| `MATRIX_MCPL_THREAD_IDLE_HOURS` | Hours without a message after which a thread's channel is removed (default 72) |
| `MATRIX_MCPL_FOLLOW_THREADS` | `0`: `matrix_send_message` without `thread_id` always goes to the main timeline |
| `MATRIX_MCPL_ONLY_ROOMS` | Comma-separated room IDs: deliver only from these and their threads, from direct chats, and from rooms the host opens. For a host whose own channel allowlist cannot name threads in advance |
| `MATRIX_MCP_ROOM_OWNERS` | Comma-separated user IDs who co-own the rooms and spaces the agent creates ([usage](usage.md#join-leave-and-create-rooms)) |
| `MATRIX_MCPL_TRANSCRIBE_URL` | OpenAI-compatible base URL (`…/v1`) for voice transcription |
| `MATRIX_MCPL_TRANSCRIBE_MODEL` / `_TIMEOUT` / `_PROMPT_FILE` | Model, seconds, vocabulary prompt |
| `MATRIX_MCP_LOG_LEVEL` | Level of this package's stderr log (default `INFO`) |

## Extra tool parameters

- `matrix_send_message` takes `voice: true` with an Ogg Opus `file_path` to send a voice message
  (MSC3245, with its duration), with its text in `body` and word times in `words_ms`
  ([usage](usage.md#send-text-or-files)). Files are sent as `m.image`, `m.audio` or `m.video` by type.
- `matrix_save_media(room_id, event_id)` saves an attachment to the attachment directory and
  returns its path, instead of returning base64.

## Tests

`tests/test_mcpl.py` runs offline. `tests/test_mcpl_live.py` needs a disposable homeserver with
token registration (like `tests/test_e2ee_live.py`): it drives the server as an MCPL host over
stdio while a second encrypted client plays the person, and covers the encrypted round trip,
replies, reactions, edits, threads, attachments, voice, typing, cross-signing and a restart.
`tests/test_rooms_live.py` uses the same host: the agent creates a space and an encrypted and an
unencrypted room in it, writes before the person has joined, renames a room (the channel follows),
sets an avatar from a file, starts a direct chat (a `kind: dm` channel), removes a room from the
space, and is refused on a space it may not change. Point it at a homeserver that encrypts private
rooms by default, as real ones do.
