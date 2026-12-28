# Design: threads as channels

How the MCPL listener presents Matrix threads, and why. The behaviour itself is described in
[MCPL: Threads](../mcpl.md#threads).

## Before

A room was one channel. A thread message arrived in it marked `[thread $root]`, without a name, so
several threads interleaved in one stream. `channels/publish` followed the thread of the newest
message of any kind; `matrix_send_message` followed nothing, so an answer without `thread_id` went
to the main timeline.

## Compared with zulip_mcp and discord-mcpl

| | zulip_mcp (topics) | discord-mcpl (threads) | here |
| --- | --- | --- | --- |
| Channel | the stream; topics share it | each thread | each active thread |
| Thread on a message | `threadId` = the topic, which is its name | the channel | the channel, `threadId`, `threadName` |
| Plain answer (`channels/publish`) | the topic of the newest message in the stream | the channel | the channel |
| Send tool | refuses a stream message without a topic | takes the channel | posts where a message waits; refuses to guess between several |
| Bulk listing | all streams | live threads | none: a thread appears with its first new message |

There is no topic-level channel work in zulip_mcp to align with (its pull requests, issues and
branches, December 2026). Upstream's answer to a noisy topic is a host's gate rule: connectome-host
matches a `filter` regex against the message, so a rule on Zulip's `[#stream > topic]` header can
quiet, `defer` or `debounce` one topic. The same works here on `[thread $root "name"]`, with or
without thread channels, and is the lighter choice when noise is the only problem. A rule cannot
decide where an answer goes, open or close one conversation, or give it a name and a context of its
own. That is what the channels are for.

Zulip's way (one channel, a followed topic) is what this server did, minus the name. Its weak point
is two conversations at once: the answer goes to whichever spoke last. A channel per thread removes
the guess, because the host answers in the channel it was asked in. The owner chose this.

What it costs, and how that is met:

- **More channels.** Only threads with new messages get one; idle ones are removed after 72 hours,
  and at most 100 are kept.
- **Hosts with an exact channel allowlist** do not know a thread's ID in advance. See below.
- **A thread is separate context for a host that keeps context per channel.** Its name and root ID
  are in every message, and `matrix_read_thread` reads it from the start.

## The channel ID

`matrix:<room id>/thread:<root event id>`. MCPL asks only that an ID be unique within the
connection (SPEC 14.2). Its own example of narrowing by pattern, `discord:acme/*`, uses `/` as the
level separator. connectome-host's gate treats `*` as any run of characters; mcpl-cc-bridge accepts
any ID without control characters or surrounding space. Room IDs contain no `/thread:`, and an
event ID starts with `$`, so the ID parses back unambiguously, including event IDs of old room
versions, which may contain `/`.

## Names

A thread is called what someone named it (MSC4558, as the Kite client sends it), else the start of
its root message, decrypted. Points where the readers of such a name could differ:

- **Who may name it.** The root's sender, or the power level in the field of
  `m.room.power_levels` named like the event type, default 50, as Kite checks it. An entry in
  `power_levels.events` decides who can send the event, not whose name counts.
- **Which is newest.** Within one event type, the server's order; across the stable and the
  unstable type, `origin_server_ts`.
- **Reading it.** From `/relations`, when a thread is first seen and again when a naming event for
  it arrives or is deleted. Only the last 20 of each type are read, so 20 names that do not count
  can hide one that does.
- **Edited or deleted.** Deleting a name brings the previous one back; an empty name clears it.

## Done

`app.kite.thread_done` is a mark, not a lock. The channel is told `done: true` at once but removed
only an hour after the last message, because an agent asked to finish something may still have to say so, and a host
refuses to publish to a channel it no longer knows. Nobody's message reopens the thread, only
`{"done": false}` does, or deleting the mark: these are Kite's rules, and a person looking at Kite
must see the same state as the agent. The mark is read together with the name when a thread is first
seen, so a thread marked done before it got a channel is shown as done.

## The send tool

It is addressed by room, so without `thread_id` it has to choose. "Where we were last addressed" is
wrong when the message being answered is elsewhere, and the server cannot see which message the
model has in mind. It therefore posts only when one place is possible, says which, and otherwise
sends nothing and lists the places. An unsent message costs one retry; a misplaced one is read by
the wrong people.

## What hosts must change

1. **Rules that name a room's channel exactly** no longer cover its threads. connectome-host: a
   gate rule with `channel: "matrix:!room"` needs `matrix:!room*`. In homelab this is
   `matrix-admin-room-quiet` in `connectome_tenant`; without the change, chatter in #admins' threads
   wakes the admin bots.
2. **`openChannelsOnly` in mcpl-cc-bridge** drops every channel not listed exactly, threads
   included, and ignores `initiallyOpen`. matrix-cc-spawner turns it off and sets
   `MATRIX_MCPL_ONLY_ROOMS` instead, which restricts the same rooms on this side and lets their
   threads through. The two pins must move together.
3. **A channel list used as a room list** now also has `metadata.kind: "thread"` entries, whose
   `address.roomId` is their room's.
4. `channels/publish` to a room's channel always posts in the main timeline.

`MATRIX_MCPL_THREAD_CHANNELS=0` keeps one channel per room.

## Room keys

`shared_history` was already set on outgoing room keys on this branch; the tenants' older pin
(`939ec7b`) lacks it. One fault is fixed here: when the room's history visibility could not be read,
for any reason, it was taken for `shared`, so keys of a room that does not share its history could
be marked shareable. Only a definite "no such setting" now means `shared` (the spec's default);
otherwise the key is not marked. The cost is that messages sent under that key stay unreadable to
later members.
