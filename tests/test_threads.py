"""Threads in the MCPL listener: names, where answers go, and the bot-to-bot limit."""

from __future__ import annotations

import re
import time
from datetime import datetime
from typing import TYPE_CHECKING, Any, cast

import pytest

from matrix_mcp import thread_marks as marks
from matrix_mcp import threads
from matrix_mcp.config import MatrixMCPConfig
from matrix_mcp.mcp_server import MatrixMCPTools
from matrix_mcp.mcpl import listener as listener_module
from matrix_mcp.mcpl.handlers import ChannelHandlers
from matrix_mcp.mcpl.incoming import RoomInfo, channel_id, parse_channel_id, thread_name
from matrix_mcp.mcpl.listener import (
    ACTIVITY_REFRESH_SECONDS,
    DONE_GRACE_SECONDS,
    THREAD_CHANNELS_MAX,
    THREAD_FOLLOW_SECONDS,
    THREADS_KEPT,
    MatrixListener,
)
from matrix_mcp.mcpl.policy import Grant
from matrix_mcp.mcpl.settings import ListenerSettings

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

ME = "@agent:example.org"
ALICE = "@alice:example.org"
BOT = "@cc-b:example.org"
ROOM = "!g:example.org"


class FakeHTTP:
    """Serves single events, their relations and room state; records what is read."""

    def __init__(self) -> None:
        self.events: dict[str, dict[str, Any]] = {}
        self.gets: list[str] = []
        self.state: dict[str, dict[str, Any]] = {}
        self.broken = False
        self.user_id = ME

    async def room_state(self, _room: str, kind: str, _key: str = "") -> dict[str, Any] | None:
        return self.state.get(kind)

    async def json(self, method: str, path: str, **_: Any) -> dict[str, Any]:
        if method != "GET":
            return {}
        if self.broken:
            msg = "502"
            raise RuntimeError(msg)
        if path.endswith("/state/m.room.create"):
            return self.state["m.room.create"]
        if "/relations/" in path:
            root, kind = path.replace("%24", "$").rsplit("/", 2)[1:]
            relation = {"rel_type": kind, "event_id": root}
            related = [
                event
                for event in self.events.values()
                if event.get("content", {}).get("m.relates_to") == relation
            ]
            return {"chunk": related[::-1]}
        event_id = path.rsplit("/", 1)[1].replace("%24", "$")
        self.gets.append(event_id)
        if event_id not in self.events:
            msg = "404"
            raise RuntimeError(msg)
        return self.events[event_id]


class Host:
    """Accepts every channel and records what it was told."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((method, params))
        return {}

    def take(self, method: str = "channels/changed") -> list[dict[str, Any]]:
        taken = [params for name, params in self.calls if name == method]
        self.calls.clear()
        return taken


class Room:
    """A listener on one room, fed the way /sync feeds it."""

    def __init__(self, tmp_path: Path, **settings: Any) -> None:
        crypto = type("Crypto", (), {"store_path": tmp_path / "e2ee"})()
        config = MatrixMCPConfig(
            homeserver="http://127.0.0.1:9", user_id=ME, device_id="D", access_token="t"
        )
        self.http = FakeHTTP()
        grant = Grant()
        grant.assume_legacy()
        self.listener = MatrixListener(
            config,
            ListenerSettings(bot_users=re.compile(r"@cc-.*:example\.org"), **settings),
            cast("Any", None),
            grant,
            cast("Any", crypto),
            http=cast("Any", self.http),
        )
        self.host = Host()
        self.listener.connection = cast("Any", self.host)
        self.listener.rooms[ROOM] = RoomInfo(ROOM, name="Team", member_count=4)
        self.handlers = ChannelHandlers(self.listener, grant)
        self.sent: list[dict[str, Any]] = []

        async def send(_room: str, _type: str, content: dict[str, Any]) -> str:
            self.sent.append(content)
            return "$sent"

        cast("Any", self.handlers.events).send = send
        self.count = 0

    async def says(
        self,
        body: str,
        *,
        sender: str = ALICE,
        thread: str | None = None,
        to_me: bool = False,
        edits: str | None = None,
        event_id: str | None = None,
    ) -> dict[str, Any] | None:
        self.count += 1
        content: dict[str, Any] = {
            "msgtype": "m.text",
            "body": body,
            "m.mentions": {"user_ids": [ME]} if to_me else {},
        }
        if edits:
            content["m.new_content"] = {"msgtype": "m.text", "body": body}
            content["m.relates_to"] = {"rel_type": "m.replace", "event_id": edits}
        elif thread:
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": thread,
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": thread},
            }
        event_id = event_id or f"$e{self.count}"
        return await self.event(
            "m.room.message", {"content": content}, sender=sender, event_id=event_id
        )

    async def event(
        self,
        kind: str,
        fields: dict[str, Any],
        *,
        sender: str = ALICE,
        event_id: str | None = None,
    ) -> dict[str, Any] | None:
        self.count += 1
        source = {
            "event_id": event_id or f"$e{self.count}",
            "sender": sender,
            "type": kind,
            "origin_server_ts": self.count,
            "content": {},
            **fields,
        }
        self.http.events[str(source["event_id"])] = source
        event = type("Event", (), {"source": source})()
        return await self.listener._handle_event(ROOM, event)

    async def marks(
        self, kind: str, thread: str, content: dict[str, Any], *, sender: str = ALICE
    ) -> str:
        """Mark a thread the way Kite does; the event."""
        relation = {"rel_type": kind, "event_id": thread}
        marked = await self.event(
            kind, {"content": {**content, "m.relates_to": relation}}, sender=sender
        )
        assert marked is None, "a mark is not a message"
        return f"$e{self.count}"

    async def names(self, thread: str, name: str, *, sender: str = ALICE) -> str:
        return await self.marks(
            "moe.crafty.matrix.thread_name", thread, {"name": name}, sender=sender
        )

    async def reacts(self, target: str) -> dict[str, Any] | None:
        relation = {"rel_type": "m.annotation", "event_id": target, "key": "👍"}
        return await self.event("m.reaction", {"content": {"m.relates_to": relation}})

    async def publish(self, thread: str | None = None) -> dict[str, Any] | None:
        params = {
            "channelId": channel_id(ROOM, thread),
            "content": [{"type": "text", "text": "answer"}],
        }
        await self.handlers.publish(params, _is_request=True)
        return cast("dict[str, Any] | None", self.sent[-1].get("m.relates_to"))


@pytest.fixture
def room(tmp_path: Path) -> Room:
    return Room(tmp_path)


def said(message: dict[str, Any] | None) -> str:
    assert message is not None
    return str(message["content"][0]["text"])


# -- names -----------------------------------------------------------------------------------


async def test_a_thread_message_names_its_thread(room: Room) -> None:
    await room.says("Deploy on Friday?\nI would rather wait.", event_id="$root")
    message = await room.says("agreed", thread="$root")
    assert '[thread $root "Deploy on Friday? I would rather wait."]: agreed' in said(message)
    assert message is not None
    assert message["threadId"] == "$root"
    assert message["metadata"]["threadName"] == "Deploy on Friday? I would rather wait."
    await room.says("again", thread="$root")
    assert room.http.gets == ["$root"], "the root is read once"


async def test_a_name_follows_an_edit_of_the_root(room: Room) -> None:
    await room.says("Deploy on Friday?", event_id="$root")
    await room.says("ok", thread="$root")
    await room.says("Deploy on Monday?", edits="$root")
    assert '[thread $root "Deploy on Monday?"]' in said(await room.says("ok", thread="$root"))


async def test_an_unreadable_root_leaves_the_name_out_and_is_tried_again(room: Room) -> None:
    message = await room.says("hi", thread="$root")
    assert "[thread $root]: hi" in said(message)
    assert message is not None
    assert "threadName" not in message["metadata"]
    room.http.events["$root"] = {
        "event_id": "$root",
        "sender": ALICE,
        "type": "m.room.message",
        "origin_server_ts": 1,
        "content": {"body": "Found"},
    }
    assert '[thread $root "Found"]' in said(await room.says("hi", thread="$root"))


def test_a_name_is_short_and_cannot_forge_a_header() -> None:
    assert thread_name('a] [message_id $fake] "x"') == "a) (message_id $fake) 'x'"
    long = thread_name("word " * 100)
    assert long is not None
    assert len(long) <= 61
    assert long.endswith("word…")
    assert thread_name("") is None
    assert thread_name(None) is None


async def named(room: Room, thread: str = "$root") -> str | None:
    """The thread's name as its next message shows it."""
    message = await room.says("hi", thread=thread)
    assert message is not None
    return cast("str | None", message["metadata"].get("threadName"))


async def test_a_given_name_replaces_the_roots_text_and_the_newest_counts(room: Room) -> None:
    await room.says("hey, quick question", event_id="$root")
    await room.names("$root", "  Release\n[planning] ")
    assert await named(room) == "Release (planning)"
    await room.names("$root", "Older type, newer name")
    assert await named(room) == "Older type, newer name"
    await room.marks("m.thread.name", "$root", {"name": "Stable type"})
    assert await named(room) == "Stable type"
    await room.says("hey, long question", edits="$root")
    assert await named(room) == "Stable type", "an edited root does not rename a named thread"
    deleted = await room.names("$root", "x" * 200)
    assert await named(room) == "x" * 100, "cut to the length Kite shows"
    room.http.events[deleted]["content"] = {}
    await room.event("m.room.redaction", {"redacts": deleted})
    assert await named(room) == "Stable type", "deleting a name brings the previous one back"
    await room.names("$root", "  ")
    assert await named(room) == "hey, long question", "an empty name clears it"


async def test_only_the_starter_and_moderators_name_a_thread(room: Room) -> None:
    mod, creator, bob = "@mod:example.org", "@creator:example.org", "@bob:example.org"
    room.http.state["m.room.power_levels"] = {"users": {mod: 50, bob: 49}}
    room.http.state["m.room.create"] = {
        "content": {"room_version": "12", "additional_creators": [creator]},
        "sender": "@founder:example.org",
    }
    await room.says("hey", event_id="$root")
    await room.names("$root", "Bob's", sender=bob)
    assert await named(room) == "hey", "below the level"
    await room.names("$root", "Alice's")
    await room.names("$root", "Bob's again", sender=bob)
    assert await named(room) == "Alice's", "a name that does not count hides no other"
    await room.names("$root", "Moderator's", sender=mod)
    assert await named(room) == "Moderator's"
    for owner in (creator, "@founder:example.org"):
        await room.names("$root", f"By {owner}", sender=owner)
        assert await named(room) == f"By {owner}", "a v12 creator has no listed level"
    levels = room.http.state["m.room.power_levels"]
    levels["events"] = {"moe.crafty.matrix.thread_name": 0}
    await room.names("$root", "Bob's, sent but not counted", sender=bob)
    assert await named(room) == "By @founder:example.org", "Kite reads the level itself, not this"
    levels["moe.crafty.matrix.thread_name"] = 0
    await room.names("$root", "Anyone's", sender=bob)
    assert await named(room) == "Anyone's", "the room opened naming to all"
    levels["moe.crafty.matrix.thread_name"] = 100
    await room.names("$root", "Alice's, once more")
    await room.names("$root", "Moderator's, too low now", sender=mod)
    assert await named(room) == "Alice's, once more"


async def test_before_room_version_12_a_creator_needs_the_level(room: Room) -> None:
    founder = "@founder:example.org"
    room.http.state["m.room.create"] = {"content": {"room_version": "11"}, "sender": founder}
    room.http.state["m.room.power_levels"] = {"users": {}}
    await room.says("hey", event_id="$root")
    await room.names("$root", "Founder's", sender=founder)
    assert await named(room) == "hey"


async def test_a_rename_changes_the_label_and_not_the_id(room: Room) -> None:
    await room.says("hey", event_id="$a")
    message = await room.says("hi", thread="$a")
    assert message is not None
    await room.listener._deliver([message])
    room.host.calls.clear()
    await room.names("$a", "Release planning")
    await room.listener._announce_updates()
    [change] = room.host.take()
    assert set(change) == {"updated"}
    [updated] = change["updated"]
    assert (updated["id"], updated["label"]) == (channel_id(ROOM, "$a"), "Team › Release planning")
    room.http.broken = True
    room.listener.given_names.clear()
    assert await named(room, "$a") == "Release planning", "a failed read does not rename it"


async def test_a_mark_without_its_key_is_never_reported_as_a_message(
    room: Room, monkeypatch: pytest.MonkeyPatch
) -> None:
    relation = {"rel_type": "app.kite.thread_done", "event_id": "$a"}
    raw = {
        "event_id": "$sealed",
        "sender": ALICE,
        "type": "m.room.encrypted",
        "content": {"m.relates_to": relation},
    }
    opened = {**raw, "type": "app.kite.thread_done", "content": {"done": True}}
    await room.says("hi", thread="$a")
    entry = room.listener.state.threads[channel_id(ROOM, "$a")]
    room.listener.client = cast("Any", object())
    for error, waited in (("missing room key", 1e6), (None, 0)):
        room.listener.pending["$sealed"] = (ROOM, raw, time.monotonic() - waited)
        result = type("Decrypted", (), {"event": opened, "error": error})()
        monkeypatch.setattr(listener_module, "_decrypt_with", lambda *_, r=result: r)
        assert await room.listener._retry_pending() == []
        assert room.listener.pending == {}
        assert bool(entry.done) is (error is None)


# -- where an answer goes --------------------------------------------------------------------


async def test_the_send_tools_place_is_where_a_message_waits(room: Room) -> None:
    follow = room.listener.followed_thread
    assert follow(ROOM) is None
    await room.says("question", thread="$a", to_me=True)
    await room.says("chatter", thread="$b")
    await room.says("more chatter")
    assert follow(ROOM) == "$a", "chatter elsewhere does not pull the answer away"
    room.listener.note_answered(ROOM, "$a")
    await room.says("and here?", to_me=True)
    assert follow(ROOM) is None, "asked in the main timeline, answered there"


async def test_two_waiting_places_are_not_guessed_between(room: Room) -> None:
    follow = room.listener.followed_thread
    await room.says("Deploy?", event_id="$a")
    await room.says("your turn", to_me=True)
    await room.says("question", thread="$a", to_me=True)
    with pytest.raises(ValueError, match=r'"main" \(the main.*"\$a" \(thread \'Deploy\?\'\)'):
        follow(ROOM)
    await room.says("answer", sender=ME)
    assert follow(ROOM) == "$a", "our own message in the main timeline settled that one"


async def test_a_follow_up_stays_until_others_talk_elsewhere(room: Room) -> None:
    follow = room.listener.followed_thread
    await room.says("question", thread="$a", to_me=True)
    await room.says("answer", sender=ME, thread="$a")
    assert follow(ROOM) == "$a"
    await room.says("something in the main timeline")
    with pytest.raises(ValueError, match="several places"):
        follow(ROOM)
    await room.says("one more thing", sender=ME, thread="$a")
    assert follow(ROOM) == "$a", "what was said before our last message no longer matters"


async def test_a_message_we_moved_answers_nobody(room: Room) -> None:
    await room.says("question", thread="$a", to_me=True)
    content = {
        "msgtype": "m.text",
        "body": "moved",
        "m.relates_to": {"rel_type": "m.thread", "event_id": "$a"},
        "app.kite.moved_from": {"user_id": ALICE, "name": "Alice", "ts": 1},
    }
    await room.event("m.room.message", {"content": content}, sender=ME)
    assert (ROOM, "$a") in room.listener.unanswered
    assert ROOM not in room.listener.last_own


async def test_an_old_question_no_longer_pulls_answers(room: Room) -> None:
    await room.says("question", thread="$a", to_me=True)
    late = time.time() - THREAD_FOLLOW_SECONDS - 1
    room.listener.last_addressed[ROOM] = room.listener.last_addressed[ROOM]._replace(received=late)
    room.listener.unanswered[ROOM, "$a"] = late
    await room.says("chatter", thread="$b")
    assert room.listener.followed_thread(ROOM) == "$b"


async def test_without_thread_channels_the_room_channel_follows(tmp_path: Path) -> None:
    room = Room(tmp_path, thread_channels=False)
    message = await room.says("question", thread="$a", to_me=True, event_id="$q")
    assert message is not None
    assert message["channelId"] == channel_id(ROOM)
    assert room.listener.state.threads == {}
    await room.says("chatter", thread="$b")
    assert await room.publish() == thread_relation("$a", "$q")
    await room.says("and here?", to_me=True)
    assert await room.publish() is None


# -- thread channels -------------------------------------------------------------------------


def thread_relation(root: str, reply_to: str) -> dict[str, Any]:
    return {
        "rel_type": "m.thread",
        "event_id": root,
        "is_falling_back": True,
        "m.in_reply_to": {"event_id": reply_to},
    }


def test_channel_ids() -> None:
    assert channel_id("!r") == "matrix:!r"
    assert channel_id("!r", "$root") == "matrix:!r/thread:$root"
    assert parse_channel_id("matrix:!r") == ("!r", None)
    assert parse_channel_id("matrix:!r:x.org/thread:$root:x.org") == ("!r:x.org", "$root:x.org")
    for bad in ("telegram:1", "matrix:r", "matrix:!r/thread:", "matrix:!r/thread:root"):
        with pytest.raises(ValueError, match="not a Matrix channel id"):
            parse_channel_id(bad)


async def test_a_thread_message_arrives_only_in_its_own_named_channel(room: Room) -> None:
    room.listener.registered = {channel_id(ROOM)}
    room.listener.open_rooms = {ROOM}
    main = await room.says("Deploy?", event_id="$a")
    threaded = await room.says("yes", thread="$a")
    assert main is not None
    assert threaded is not None
    assert (main["channelId"], threaded["channelId"]) == (
        "matrix:!g:example.org",
        "matrix:!g:example.org/thread:$a",
    )
    await room.listener._deliver([main, threaded])
    assert [name for name, _ in room.host.calls] == ["channels/changed", "channels/incoming"], (
        "registered before its first message"
    )
    [added] = room.host.calls[0][1]["added"]
    activity = added["metadata"].pop("lastActivity")
    assert abs(datetime.fromisoformat(activity).timestamp() - time.time()) < 5
    assert added == {
        "id": "matrix:!g:example.org/thread:$a",
        "type": "matrix",
        "label": "Team › Deploy?",
        "direction": "bidirectional",
        "address": {"roomId": ROOM, "threadId": "$a"},
        "metadata": {
            "kind": "thread",
            "isDirect": False,
            "encrypted": False,
            "parentChannelId": "matrix:!g:example.org",
            "threadName": "Deploy?",
        },
        "initiallyOpen": True,
    }
    again = await room.says("ok", thread="$a")
    assert again is not None
    room.host.calls.clear()
    await room.listener._deliver([again])
    await room.listener._announce_updates()
    assert room.host.take() == [], "neither registered twice nor updated for every message"


async def test_a_thread_starts_closed_unless_its_room_is_open(room: Room) -> None:
    await room.says("hi", thread="$a")
    channel = channel_id(ROOM, "$a")

    def starts_open(name: str) -> bool:
        described = room.listener.channel_descriptor(name)
        assert described is not None
        return bool(described["initiallyOpen"])

    assert not starts_open(channel)
    await room.handlers.open({"channelId": channel_id(ROOM)}, _is_request=True)
    await room.says("hi", thread="$b")
    assert starts_open(channel_id(ROOM, "$b"))
    await room.handlers.close({"channelId": channel_id(ROOM, "$b")}, _is_request=True)
    await room.says("hi", thread="$b")
    assert not starts_open(channel_id(ROOM, "$b")), "closed by the host, it stays closed"


async def test_publishing_goes_where_the_channel_is(room: Room) -> None:
    await room.says("question", thread="$a", to_me=True, event_id="$q")
    assert await room.publish("$a") == thread_relation("$a", "$q")
    assert await room.publish() is None, "the room's channel is the main timeline"
    assert await room.publish("$unseen") == thread_relation("$unseen", "$unseen")


async def test_an_answer_refers_to_a_message_not_to_a_reaction_or_an_edit(room: Room) -> None:
    await room.says("first", thread="$a", event_id="$one")
    await room.says("second", thread="$a", event_id="$two")
    await room.says("first, better", edits="$one")
    assert await room.publish("$a") == thread_relation("$a", "$one")
    room.listener.state.note_own("$one")
    reaction = await room.reacts("$one")
    assert reaction is not None
    assert reaction["channelId"] == channel_id(ROOM, "$a")
    assert await room.publish("$a") == thread_relation("$a", "$one")


async def test_a_deletion_arrives_in_the_thread_the_message_was_in(room: Room) -> None:
    await room.says("oops", thread="$a", event_id="$gone")
    room.http.events["$gone"] = {"sender": ALICE, "content": {}}  # What the server has left.
    deletion = await room.event("m.room.redaction", {"redacts": "$gone"})
    assert deletion is not None
    assert deletion["channelId"] == channel_id(ROOM, "$a")


async def test_an_idle_thread_is_removed_and_its_next_message_brings_it_back(room: Room) -> None:
    channels = [channel_id(ROOM, "$old"), channel_id(ROOM, "$new")]
    for thread in ("$old", "$new"):
        message = await room.says("hi", thread=thread)
        assert message is not None
        await room.listener._deliver([message])
    room.host.calls.clear()
    hours = room.listener.settings.thread_idle_hours
    assert hours == 72
    room.listener.state.threads[channels[0]].last_activity -= hours * 3600 - 60
    await room.listener._remove_idle_threads()
    assert room.host.take() == [], "not yet"
    room.listener.state.threads[channels[0]].last_activity -= 120
    await room.listener._remove_idle_threads()
    assert room.host.take() == [{"removed": [channels[0]]}]
    assert channels[0] not in {d["id"] for d in room.listener.descriptors()}
    back = await room.says("still there?", thread="$old")
    assert back is not None
    await room.listener._deliver([back])
    [change] = room.host.take()
    assert [d["id"] for d in change["added"]] == [channels[0]]


async def test_a_done_thread_stays_done_and_leaves_after_a_while(room: Room) -> None:
    channel = channel_id(ROOM, "$a")

    async def done(*, value: bool) -> None:
        await room.marks(marks.DONE_TYPE, "$a", {"done": value}, sender=BOT)
        await room.listener._announce_updates()

    async def arrives(body: str) -> None:
        message = await room.says(body, thread="$a", event_id=f"${body}")
        assert message is not None
        await room.listener._announce_updates()
        await room.listener._deliver([message])

    def shown() -> list[bool]:
        """What the host was told: done or not."""
        changes = room.host.take()
        assert all(set(change) == {"updated"} for change in changes)
        return [change["updated"][0]["metadata"].get("done", False) for change in changes]

    await done(value=True)
    assert room.listener.state.threads == {}, "a done thread nobody writes in gets no channel"
    await arrives("one")
    [added] = [params["added"] for name, params in room.host.calls if "added" in params]
    assert added[0]["metadata"]["done"] is True, "marked before it had a channel"
    room.host.calls.clear()
    await done(value=False)
    await done(value=True)
    assert shown() == [False, True]
    room.listener.state.note_own("$one")
    await room.reacts("$one")
    await room.says("one!", edits="$one")
    await room.listener._announce_updates()
    await arrives("two")
    assert shown() == [], "neither a reaction, an edit nor a new message reopens it, as in Kite"
    await room.listener._remove_idle_threads()
    assert channel in room.listener.registered, "an answer may still be on its way"
    entry = room.listener.state.threads[channel]
    assert entry.done is not None
    entry.done -= DONE_GRACE_SECONDS + 1
    await room.listener._remove_idle_threads()
    assert channel in room.listener.registered, "someone wrote there just now"
    entry.last_activity -= DONE_GRACE_SECONDS + 1
    room.host.calls.clear()
    await room.listener._remove_idle_threads()
    assert room.host.take() == [{"removed": [channel]}]
    await done(value=False)
    [change] = room.host.take()
    assert [d["id"] for d in change["added"]] == [channel], "marked not done: back at once"
    entry = room.listener.state.threads[channel]
    assert entry.done is None


async def test_deleting_a_done_mark_brings_back_the_one_before(room: Room) -> None:
    await room.says("Deploy?", event_id="$a")
    await room.says("hi", thread="$a")
    entry = room.listener.state.threads[channel_id(ROOM, "$a")]
    await room.marks(marks.DONE_TYPE, "$a", {"done": True})
    reopened = await room.marks(marks.DONE_TYPE, "$a", {"done": False})
    assert entry.done is None
    room.http.events[reopened]["content"] = {}
    await room.event("m.room.redaction", {"redacts": reopened})
    assert entry.done is not None


async def test_done_survives_a_restart(tmp_path: Path, room: Room) -> None:
    await room.says("hi", thread="$a")
    await room.marks(marks.DONE_TYPE, "$a", {"done": True})
    room.listener.state.save()
    [_, thread] = Room(tmp_path).listener.descriptors()
    assert thread["metadata"]["done"] is True


async def test_our_own_message_keeps_a_thread(room: Room) -> None:
    await room.says("hi", thread="$a")
    entry = room.listener.state.threads[channel_id(ROOM, "$a")]
    entry.last_activity = 0
    await room.says("answer", sender=ME, thread="$a")
    assert time.time() - entry.last_activity < 5


async def test_only_so_many_threads_are_listed(room: Room) -> None:
    for index in range(THREAD_CHANNELS_MAX + 2):
        await room.says("hi", thread=f"$t{index}")
    await room.listener._remove_idle_threads()
    left = room.listener.state.threads
    assert len(left) == THREAD_CHANNELS_MAX
    assert channel_id(ROOM, "$t0") not in left


async def test_activity_reaches_the_host_hourly_and_a_rename_at_once(room: Room) -> None:
    await room.says("Deploy?", event_id="$a")
    message = await room.says("hi", thread="$a")
    assert message is not None
    await room.listener._deliver([message])
    room.host.calls.clear()
    entry = room.listener.state.threads[channel_id(ROOM, "$a")]
    entry.last_activity += ACTIVITY_REFRESH_SECONDS + 1
    await room.listener._announce_updates()
    assert len(room.host.take()) == 1
    await room.says("Deploy on Monday?", edits="$a")
    await room.listener._announce_updates()
    [change] = room.host.take()
    assert change["updated"][0]["label"] == "Team › Deploy on Monday?"


async def test_threads_survive_a_restart_and_leave_with_their_room(
    tmp_path: Path, room: Room
) -> None:
    await room.says("Deploy?", event_id="$a")
    await room.says("hi", thread="$a")
    room.listener.state.save()
    restarted = Room(tmp_path)
    [_, thread] = restarted.listener.descriptors()
    assert thread["label"] == "Team › Deploy?"
    restarted.listener.registered = {d["id"] for d in restarted.listener.descriptors()}
    response = type("R", (), {"rooms": type("Rooms", (), {"leave": {ROOM: None}})()})()
    await restarted.listener._handle_leaves(cast("Any", response))
    [change] = restarted.host.take()
    assert set(change["removed"]) == {channel_id(ROOM), channel_id(ROOM, "$a")}
    assert restarted.listener.descriptors() == []


async def test_only_rooms_lets_in_a_room_its_threads_and_what_the_host_opens(
    tmp_path: Path,
) -> None:
    home = Room(tmp_path / "home", only_rooms=frozenset({ROOM}))
    assert await home.says("hi") is not None
    assert await home.says("hi", thread="$a") is not None
    other = Room(tmp_path / "other", only_rooms=frozenset({"!home:example.org"}))
    assert await other.says("hi", to_me=True) is None
    assert await other.says("hi", thread="$a", to_me=True) is None
    assert other.listener.state.threads == {}
    await other.handlers.open({"channelId": channel_id(ROOM)}, _is_request=True)
    assert await other.says("hi") is not None
    other.listener.open_rooms.clear()
    other.listener.rooms[ROOM] = RoomInfo(ROOM, is_direct=True, member_count=2)
    assert await other.says("hi") is not None, "direct chats have the host's own gate"


# -- edits, reactions, sealed messages -------------------------------------------------------


async def test_an_edit_stays_in_its_messages_thread(room: Room) -> None:
    await room.says("question", thread="$a", event_id="$q")
    edit = await room.says("question for you", edits="$q", to_me=True)
    assert "[thread $a" in said(edit)
    assert room.listener.followed_thread(ROOM) == "$a"


async def test_a_reaction_does_not_move_the_answer(room: Room) -> None:
    await room.says("question", thread="$a", to_me=True)
    room.listener.state.note_own("$mine")
    assert await room.reacts("$mine") is not None
    assert room.listener.followed_thread(ROOM) == "$a"


async def test_a_message_without_its_key_keeps_its_thread(room: Room) -> None:
    raw = {
        "event_id": "$sealed",
        "sender": ALICE,
        "type": "m.room.encrypted",
        "content": {"m.relates_to": {"rel_type": "m.thread", "event_id": "$a"}},
    }
    message = await room.listener._undecryptable(ROOM, raw, "missing room key")
    assert message is not None
    assert message["threadId"] == "$a"


# -- the send tool ---------------------------------------------------------------------------


class ToolClient:
    def __init__(self) -> None:
        self.threads: list[str | int | None] = []

    async def send_message(
        self, _room: str, _body: str, *, thread_id: str | int | None = None, **_: Any
    ) -> str:
        self.threads.append(thread_id)
        return "$sent"

    async def send_file(
        self, _room: str, _path: str, *, thread_id: str | int | None = None, **_: Any
    ) -> str:
        self.threads.append(thread_id)
        return "$sent"


@pytest.fixture
def followed() -> Iterator[None]:
    threads.set_follower({ROOM: "$a"}.get)
    yield
    threads.set_follower(None)


@pytest.mark.usefixtures("followed")
async def test_the_send_tool_follows_the_thread_unless_told_otherwise() -> None:
    client = ToolClient()
    tools = MatrixMCPTools(lambda: cast("Any", client))
    assert await tools.matrix_send_message(ROOM, "hi") == {"event_id": "$sent", "thread_id": "$a"}
    file = await tools.matrix_send_message(ROOM, file_path="a.txt")
    assert file == {"event_id": "$sent", "thread_id": "$a"}
    assert await tools.matrix_send_message(ROOM, "hi", thread_id="$b") == {"event_id": "$sent"}
    assert await tools.matrix_send_message(ROOM, "hi", thread_id=7) == {"event_id": "$sent"}
    assert await tools.matrix_send_message(ROOM, "hi", thread_id="main") == {"event_id": "$sent"}
    elsewhere = await tools.matrix_send_message("!other:x", "hi")
    assert elsewhere == {"event_id": "$sent", "thread_id": "main"}
    assert client.threads == ["$a", "$a", "$b", 7, None, None]


async def test_without_a_listener_nothing_is_followed() -> None:
    client = ToolClient()
    tools = MatrixMCPTools(lambda: cast("Any", client))
    assert await tools.matrix_send_message(ROOM, "hi") == {"event_id": "$sent"}
    assert client.threads == [None]


def test_settings_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("FOLLOW_THREADS", "THREAD_CHANNELS", "THREAD_IDLE_HOURS", "ONLY_ROOMS"):
        monkeypatch.delenv(f"MATRIX_MCPL_{name}", raising=False)
    defaults = ListenerSettings.from_env()
    assert (defaults.follow_threads, defaults.thread_channels) == (True, True)
    assert (defaults.thread_idle_hours, defaults.only_rooms) == (72, frozenset())
    monkeypatch.setenv("MATRIX_MCPL_FOLLOW_THREADS", "0")
    monkeypatch.setenv("MATRIX_MCPL_THREAD_CHANNELS", "off")
    monkeypatch.setenv("MATRIX_MCPL_THREAD_IDLE_HOURS", "1.5")
    monkeypatch.setenv("MATRIX_MCPL_ONLY_ROOMS", "!a:x, !b:x")
    changed = ListenerSettings.from_env()
    assert (changed.follow_threads, changed.thread_channels) == (False, False)
    assert (changed.thread_idle_hours, changed.only_rooms) == (1.5, frozenset({"!a:x", "!b:x"}))


# -- the bot-to-bot limit --------------------------------------------------------------------


async def wakes(room: Room, sender: str, thread: str | None) -> bool:
    message = await room.says("hi", sender=sender, thread=thread, to_me=True)
    assert message is not None
    return "chat:addressed" in message["tags"]


async def test_the_bot_limit_counts_each_thread(tmp_path: Path) -> None:
    room = Room(tmp_path, bot_chain_limit=2)
    await room.says("go", thread="$a")
    await room.says("go", thread="$b")
    assert [await wakes(room, BOT, "$a") for _ in range(3)] == [True, True, False]
    assert await wakes(room, BOT, "$b"), "another thread is not affected"
    assert await wakes(room, BOT, None), "nor is the main timeline"
    assert await wakes(room, ALICE, "$b")
    assert not await wakes(room, BOT, "$a"), "a person elsewhere does not reset this thread"
    assert await wakes(room, ALICE, "$a")
    assert await wakes(room, BOT, "$a")


async def test_a_quieted_message_does_not_move_the_answer(tmp_path: Path) -> None:
    room = Room(tmp_path, bot_chain_limit=1)
    await room.says("question", thread="$a", to_me=True)
    await room.says("go", thread="$b")
    assert [await wakes(room, BOT, "$b") for _ in range(2)] == [True, False]
    await room.says("question", thread="$a", to_me=True)
    room.listener.note_answered(ROOM, "$b")
    assert not await wakes(room, BOT, "$b")
    assert room.listener.followed_thread(ROOM) == "$a"


async def test_opening_threads_is_no_way_around_the_limit(tmp_path: Path) -> None:
    room = Room(tmp_path, bot_chain_limit=2)
    assert [await wakes(room, BOT, None) for _ in range(3)] == [True, True, False]
    assert not await wakes(room, BOT, "$fresh")


async def test_an_edit_by_a_bot_counts_in_its_thread(tmp_path: Path) -> None:
    room = Room(tmp_path, bot_chain_limit=1)
    await room.says("one", sender=BOT, thread="$a", event_id="$one")
    await room.says("two", sender=BOT, edits="$one")
    assert room.listener.bot_chain == {(ROOM, "$a"): 2}


def test_counts_are_bounded(room: Room) -> None:
    for index in range(THREADS_KEPT + 5):
        room.listener._count_chain(ROOM, BOT, f"$t{index}")
    assert len(room.listener.bot_chain) == THREADS_KEPT
    assert (ROOM, "$t0") not in room.listener.bot_chain
