"""The /sync loop: invitations, room registration and `channels/incoming` delivery.

Durability: the sync token is saved only after a batch has been handed to the host, so a
restart continues where delivery stopped and never replays what was delivered (event IDs
already handed over are also remembered). The first start of a fresh state takes a quiet
baseline: nothing from before it is delivered.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import mimetypes
import os
import re
import time
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from nio import MegolmEvent, SyncResponse

from matrix_mcp import history, threads
from matrix_mcp import thread_marks as marks
from matrix_mcp.e2ee import _decrypt_with, set_shared_session
from matrix_mcp.kite import MOVED, as_dict, is_round_video, is_voice, transcript_of
from matrix_mcp.matrix_events import normalize_timeline_event
from matrix_mcp.matrix_http import MatrixHTTP, quote_matrix_id
from matrix_mcp.matrix_media import EventAttachment, MatrixMedia
from matrix_mcp.matrix_rooms import MatrixRooms
from matrix_mcp.mcpl import crosssign, transcribe
from matrix_mcp.mcpl.incoming import (
    Attachment,
    Incoming,
    Me,
    ReplyTarget,
    RoomInfo,
    build_message,
    build_notice,
    channel_id,
    descriptor,
    given_thread_name,
    parse_channel_id,
    quieted,
    snippet,
    thread_descriptor,
    thread_name,
    thread_root,
)
from matrix_mcp.mcpl.policy import INCOMING, REGISTER
from matrix_mcp.mcpl.state import ListenerState, ThreadChannel

if TYPE_CHECKING:
    from nio import AsyncClient
    from nio.rooms import MatrixRoom

    from matrix_mcp.config import MatrixMCPConfig
    from matrix_mcp.e2ee import MatrixE2EE
    from matrix_mcp.mcpl.policy import Grant
    from matrix_mcp.mcpl.protocol import McplConnection
    from matrix_mcp.mcpl.settings import ListenerSettings

_LOGGER = logging.getLogger(__name__)

TIMELINE_TYPES = [
    "m.room.message",
    "m.room.encrypted",
    "m.reaction",
    "m.room.redaction",
    *marks.MARK_TYPES,
]
# State changes in the timeline keep nio's room model (name, members, encryption, type) current;
# homeservers need not repeat a filtered-out timeline state event in the state block.
ROOM_STATE_TYPES = [
    "m.room.create",
    "m.room.name",
    "m.room.canonical_alias",
    "m.room.member",
    "m.room.encryption",
]
SYNC_FILTER: dict[str, Any] = {
    "presence": {"types": []},
    # The direct-chat map: chats this account starts itself are direct too.
    "account_data": {"types": ["m.direct"]},
    "room": {
        "timeline": {"limit": 50, "types": TIMELINE_TYPES + ROOM_STATE_TYPES},
        "ephemeral": {"types": []},
        "account_data": {"types": []},
        "state": {"lazy_load_members": False},
    },
}
MEDIA_MSGTYPES = {"m.image": "image", "m.audio": "audio", "m.video": "video", "m.file": "file"}
INLINE_IMAGE_TYPES = {"image/jpeg", "image/png", "image/gif", "image/webp"}
UNDECRYPTABLE_GRACE_SECONDS = 60.0
DELIVERY_ATTEMPTS = 3
# An answer goes into the thread of the message it answers only while that is recent.
THREAD_FOLLOW_SECONDS = 6 * 3600
THREADS_KEPT = 1000
THREAD_CHANNELS_MAX = 100
# A thread marked done keeps its channel this long after the last message: an answer may be on
# its way.
DONE_GRACE_SECONDS = 3600
# `lastActivity` is refreshed on the host at most this often; each message carries its own time.
ACTIVITY_REFRESH_SECONDS = 3600
_SAFE = re.compile(r"[^\w.-]+")  # Unicode letters stay: file names are often not English.


def safe_name(name: str, *, fallback: str = "file") -> str:
    """A file name that cannot leave its directory or hide itself."""
    cleaned = _SAFE.sub("_", Path(name.replace("\\", "/")).name).lstrip(".").strip()
    return (cleaned or fallback)[:120]


def save_attachment(
    root: Path, room_id: str, event_id: str, filename: str, mimetype: str | None, data: bytes
) -> Path:
    """<root>/<room>/<event>-<name>: directories 0700, the file 0600, never through a link."""
    directory = root / safe_name(room_id.lstrip("!"), fallback="room")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    root.chmod(0o700)
    directory.chmod(0o700)
    name = safe_name(filename)
    if "." not in name and mimetype:
        name += mimetypes.guess_extension(mimetype) or ""
    path = directory / f"{safe_name(event_id.lstrip('$'), fallback='event')[:24]}-{name}"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(data)
    return path


class Anchor(NamedTuple):
    """An incoming message an answer without an explicit thread may belong to."""

    event_id: str
    thread_id: str | None
    received: float


class MatrixListener:
    def __init__(
        self,
        config: MatrixMCPConfig,
        settings: ListenerSettings,
        connection: McplConnection,
        grant: Grant,
        crypto: MatrixE2EE,
        *,
        http: MatrixHTTP | None = None,
    ) -> None:
        if not config.user_id:
            msg = "Matrix user ID is not configured"
            raise RuntimeError(msg)
        self.config = config
        self.settings = settings
        self.connection = connection
        self.grant = grant
        self.crypto = crypto
        self.http = http or MatrixHTTP(config)
        self.media = MatrixMedia(self.http)
        self.membership = MatrixRooms(self.http)
        state_dir = settings.state_dir or crypto.store_path.parent
        self.state = ListenerState.load(state_dir / "mcpl-listener.json")
        self.me = Me(config.user_id)
        self.client: AsyncClient | None = None
        self.registered: set[str] = set()
        # What the host was last told about each registered channel.
        self.announced: dict[str, dict[str, Any]] = {}
        self.rooms: dict[str, RoomInfo] = {}
        # Rooms the host opened on this connection.
        self.open_rooms: set[str] = set()
        # Message -> its thread, for reactions to it and its deletion.
        self.event_threads: dict[str, str] = {}
        # Undecryptable events waiting for their room key: event_id -> (room, raw, first seen).
        self.pending: dict[str, tuple[str, dict[str, Any], float]] = {}
        # Per room: the newest message, and the newest one addressed to us.
        self.last_incoming: dict[str, Anchor] = {}
        self.last_addressed: dict[str, Anchor] = {}
        self.last_own: dict[str, Anchor] = {}
        # (room, thread root) -> the root's sender and the start of its text.
        self.thread_roots: dict[tuple[str, str], tuple[str, str | None]] = {}
        # (room, thread root) -> the name given to the thread, None if it has none.
        self.given_names: dict[tuple[str, str], str | None] = {}
        # (room, thread root) -> whether it is marked done.
        self.done_marks: dict[tuple[str, str], bool] = {}
        # An event that marked a thread -> that thread, for its deletion.
        self.marking_events: dict[str, tuple[str, str]] = {}
        # Where messages addressed to us wait for an answer, and since when.
        self.unanswered: dict[tuple[str, str | None], float] = {}
        # Consecutive messages from bots (or us) since a person last wrote, per thread; the main
        # timeline is the thread None.
        self.bot_chain: dict[tuple[str, str | None], int] = {}
        self.ready = asyncio.Event()

    # -- lifecycle --------------------------------------------------------------------------

    async def run(self) -> None:
        """Sync until cancelled; transient failures back off and retry."""
        self.client = await self.crypto.session()
        set_shared_session(self.crypto)
        if self.settings.follow_threads:
            threads.set_follower(self.followed_thread)
        try:
            await self._own_profile()
            await crosssign.ensure(self.client, self.http, self.crypto.store_path)
            first = True
            backoff = 1.0
            while True:
                try:
                    await self._sync_once(first=first)
                    first = False
                    backoff = 1.0
                except asyncio.CancelledError:
                    raise
                except Exception:
                    _LOGGER.exception("sync failed; retrying in %.0fs", backoff)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60.0)
        finally:
            threads.set_follower(None)
            set_shared_session(None)
            await self.crypto.aclose()

    async def _own_profile(self) -> None:
        try:
            profile = await self.http.json(
                "GET",
                "/_matrix/client/v3/profile/"
                + quote_matrix_id(self.me.user_id, sigil="@", label="user ID"),
            )
        except RuntimeError:
            return
        name = profile.get("displayname")
        if isinstance(name, str) and name:
            self.me = Me(self.me.user_id, name)

    async def _sync_once(self, *, first: bool) -> None:
        client = self.client
        assert client is not None  # noqa: S101 - run() sets it.
        baseline = self.state.since is None
        response = await client.sync(
            timeout=0 if first else self.settings.sync_timeout_ms,
            since=self.state.since,
            sync_filter=SYNC_FILTER,
            full_state=first,
            set_presence="online",
        )
        if not isinstance(response, SyncResponse):
            msg = f"Matrix sync failed: {response}"
            raise RuntimeError(msg)  # noqa: TRY004 - Upstream error response.
        await self._keys_housekeeping(response)
        changed = self._note_direct_rooms(response)
        self._refresh_rooms(set(response.rooms.join) | changed, client)
        if first:
            await self._register_all()
        messages: list[dict[str, Any]] = []
        if baseline:
            _LOGGER.info("first start: quiet baseline at %s", response.next_batch)
            for join_info in response.rooms.join.values():
                for event in join_info.timeline.events:
                    if (
                        isinstance(getattr(event, "source", None), dict)
                        and "event_id" in event.source
                    ):
                        self.state.note_delivered(event.source["event_id"])
        else:
            known = set(self.registered)
            await self._announce_new_rooms(response)
            await self._remove_idle_threads()
            for room_id, join_info in response.rooms.join.items():
                for event in join_info.timeline.events:
                    built = await self._handle_event(room_id, event)
                    if built is not None:
                        messages.append(built)
                # A room joined in this batch starts limited: its history is not missed news.
                if join_info.timeline.limited and channel_id(room_id) in known and not first:
                    _LOGGER.info(
                        "room %s: more messages than one sync returns; older ones skipped", room_id
                    )
                    # A new mark may be among them.
                    for key in [key for key in self.given_names if key[0] == room_id]:
                        del self.given_names[key]
                        self.done_marks.pop(key, None)
            await self._announce_updates()
        await self._handle_invites(response)
        # Keys from a room key bundle (MSC4268) — a new device gets its bundle in its first
        # sync — may unlock history and events waiting for them.
        try:
            await history.process_bundles(client, self.http)
        except Exception:  # noqa: BLE001 - Retried after the next sync.
            _LOGGER.warning("room key bundles could not be processed; retrying after the next sync")
        if not baseline:
            messages += await self._retry_pending()
        await self._handle_leaves(response)
        if messages:
            await self._deliver(messages)
        self.state.since = response.next_batch
        self.state.save()
        self.ready.set()

    async def _keys_housekeeping(self, response: SyncResponse) -> None:
        client = self.client
        assert client is not None  # noqa: S101
        olm = client.olm
        if olm is not None:
            # nio ignores a zero count, which would stop one-time key uploads for good.
            olm.uploaded_key_count = response.device_key_count.signed_curve25519 or 0
        try:
            if client.should_upload_keys:
                await client.keys_upload()
            if client.should_query_keys:
                await client.keys_query()
            if client.should_claim_keys:
                await client.keys_claim(client.get_users_for_key_claiming())
            await client.send_to_device_messages()
        except Exception:  # noqa: BLE001 - Retried after the next sync.
            _LOGGER.warning("key maintenance failed; retrying after the next sync")

    # -- rooms ------------------------------------------------------------------------------

    def _note_direct_rooms(self, response: SyncResponse) -> set[str]:
        """Rooms newly listed in the account's m.direct map (e.g. a chat it started)."""
        added: set[str] = set()
        for event in response.account_data_events:
            content = getattr(event, "content", None)
            if getattr(event, "type", None) != "m.direct" or not isinstance(content, dict):
                continue
            for rooms in content.values():
                if isinstance(rooms, list):
                    added.update(r for r in rooms if isinstance(r, str))
        added -= self.state.direct_rooms
        self.state.direct_rooms |= added
        return added

    def _refresh_rooms(self, room_ids: set[str], client: AsyncClient) -> None:
        for room_id in room_ids:
            room = client.rooms.get(room_id)
            if room is not None:
                info = self._room_info(room)
                if info is not None:
                    self.rooms[room_id] = info

    def _room_info(self, room: MatrixRoom) -> RoomInfo | None:
        if room.room_type == "m.space":
            return None
        others = [uid for uid in room.users if uid != self.me.user_id]
        member_count = room.joined_count or len(room.users)
        is_direct = room.room_id in self.state.direct_rooms or (
            not room.name and member_count == 2 and len(others) == 1  # noqa: PLR2004
        )
        partner = room.user_name(others[0]) if len(others) == 1 else None
        return RoomInfo(
            room_id=room.room_id,
            name=room.name or room.canonical_alias,
            is_direct=is_direct,
            encrypted=room.encrypted,
            member_count=member_count,
            partner_name=partner or (others[0] if len(others) == 1 else None),
        )

    def descriptors(self) -> list[dict[str, Any]]:
        rooms = [descriptor(info) for info in self.rooms.values()]
        threads_ = [self.channel_descriptor(channel) for channel in self.state.threads]
        return [*rooms, *(d for d in threads_ if d is not None)]

    def channel_descriptor(self, channel: str) -> dict[str, Any] | None:
        """A joined room's channel, or one of its threads'; None for a room we are not in."""
        room_id, thread_id = parse_channel_id(channel)
        room = self.rooms.get(room_id)
        if room is None:
            return None
        if thread_id is None:
            return descriptor(room)
        entry = self.state.threads.get(channel)
        return thread_descriptor(
            room,
            thread_id,
            name=self._known_name(room_id, thread_id),
            last_activity=entry.last_activity if entry else time.time(),
            is_open=entry.is_open if entry else room_id in self.open_rooms,
            done=bool(entry and entry.done),
        )

    def note_opened(self, channel: str, *, is_open: bool) -> None:
        room_id, thread_id = parse_channel_id(channel)
        if thread_id is None:
            (self.open_rooms.add if is_open else self.open_rooms.discard)(room_id)
        elif channel in self.state.threads:
            self.state.threads[channel].is_open = is_open

    def _note_thread(self, room_id: str, thread_id: str, message: dict[str, Any]) -> None:
        """Something in a thread: its channel exists from now on and was active just now."""
        channel = channel_id(room_id, thread_id)
        known = self.state.threads.pop(channel, None)  # Re-added as the most recent.
        # What a plain answer refers to: a message, not an edit, a reaction or a deletion.
        edited = message["metadata"].get("editOf")
        event_id = edited or message["messageId"]
        is_message = bool({"chat:addressed", "chat:ambient"} & set(message["tags"]))
        if not is_message:
            event_id = known.last_event if known else thread_id
        self.state.threads[channel] = ThreadChannel(
            done=self._done_since(room_id, thread_id, known),
            last_event=event_id,
            last_activity=time.time(),
            is_open=known.is_open if known else room_id in self.open_rooms,
            name=self._known_name(room_id, thread_id) or (known.name if known else None),
        )

    def _done_since(
        self, room_id: str, thread_id: str, known: ThreadChannel | None
    ) -> float | None:
        """A new message does not reopen a thread that is marked done, as in Kite."""
        since = known.done if known else None
        if not self.done_marks.get((room_id, thread_id), since is not None):
            return None
        return since or time.time()

    async def _remove_idle_threads(self) -> None:
        """Threads done or nobody writes in any more leave the host's list, oldest first."""
        idle_since = time.time() - self.settings.thread_idle_hours * 3600
        done_since = time.time() - DONE_GRACE_SECONDS
        entries = self.state.threads
        excess = len(entries) - THREAD_CHANNELS_MAX
        idle = [
            channel
            for index, (channel, entry) in enumerate(entries.items())
            if index < excess
            or entry.last_activity < idle_since
            or (entry.done is not None and max(entry.done, entry.last_activity) < done_since)
        ]
        await self._remove_channels(idle)

    async def _add_channels(self, channels: set[str]) -> None:
        """Register the channels the host does not know yet."""
        new = sorted(channels - self.registered)
        added = [d for channel in new if (d := self.channel_descriptor(channel))]
        if added and self.grant.allows(REGISTER):
            await self.connection.request("channels/changed", {"added": added})
            self.registered.update(d["id"] for d in added)
            self.announced.update({d["id"]: d for d in added})

    async def _remove_channels(self, channels: list[str]) -> None:
        for channel in channels:
            self.state.threads.pop(channel, None)
        removed = [channel for channel in channels if channel in self.registered]
        if removed and self.grant.allows(REGISTER):
            await self.connection.request("channels/changed", {"removed": removed})
            self.registered.difference_update(removed)
            for channel in removed:
                self.announced.pop(channel, None)
            _LOGGER.info("removed %d channel(s)", len(removed))

    async def _register_all(self) -> None:
        if not self.grant.allows(REGISTER):
            _LOGGER.warning("channels.register not granted: rooms are not registered")
            return
        if not self.settings.thread_channels:
            self.state.threads.clear()
        channels = self.descriptors()
        result = await self.connection.request("channels/register", {"channels": channels})
        accepted = {
            r.get("id") for r in (result or {}).get("results", []) if r.get("accepted") is True
        } or {c["id"] for c in channels}
        self.registered = set(accepted)
        self.announced = {c["id"]: c for c in channels if c["id"] in self.registered}
        _LOGGER.info("registered %d Matrix room(s) and thread(s) as channels", len(self.registered))

    async def _announce_new_rooms(self, response: SyncResponse) -> None:
        added = [
            descriptor(self.rooms[room_id])
            for room_id in response.rooms.join
            if room_id in self.rooms and channel_id(room_id) not in self.registered
        ]
        if added and self.grant.allows(REGISTER):
            await self.connection.request("channels/changed", {"added": added})
            self.registered.update(c["id"] for c in added)
            self.announced.update({c["id"]: c for c in added})
            _LOGGER.info("registered %d new room(s)", len(added))

    async def _announce_updates(self) -> None:
        """Tell the host when a registered channel's name, kind or encryption changed."""
        updated = [
            current
            for current in self.descriptors()
            if current["id"] in self.registered
            and _differs(self.announced.get(current["id"]), current)
        ]
        if updated and self.grant.allows(REGISTER):
            await self.connection.request("channels/changed", {"updated": updated})
            self.announced.update({c["id"]: c for c in updated})
            _LOGGER.info("updated %d channel(s)", len(updated))

    async def _handle_invites(self, response: SyncResponse) -> None:
        client = self.client
        assert client is not None  # noqa: S101
        for room_id, invite in response.rooms.invite.items():
            member = next(
                (
                    e
                    for e in invite.invite_state
                    if getattr(e, "state_key", None) == self.me.user_id
                    and getattr(e, "membership", None) == "invite"
                ),
                None,
            )
            inviter = getattr(member, "sender", None)
            if inviter not in self.settings.invite_from:
                if self.state.ignored_invites.get(room_id) != inviter:
                    _LOGGER.warning(
                        "ignoring invitation to %s from %s (not an allowed inviter)",
                        room_id,
                        inviter,
                    )
                    self.state.ignored_invites[room_id] = str(inviter)
                continue
            try:
                await self.membership.join(room_id)
            except (RuntimeError, ValueError) as exc:
                _LOGGER.warning("could not join %s (invited by %s): %s", room_id, inviter, exc)
                continue
            content = getattr(member, "content", None) or {}
            if content.get("is_direct") is True:
                self.state.direct_rooms.add(room_id)
            self.state.ignored_invites.pop(room_id, None)
            store = history.store_of(client)
            if store is not None:
                store.note_invite(room_id, str(inviter))
            _LOGGER.info("joined %s, invited by %s", room_id, inviter)

    async def _handle_leaves(self, response: SyncResponse) -> None:
        left = set(response.rooms.leave)
        if not left:
            return
        for room_id in left:
            self.rooms.pop(room_id, None)
            self.open_rooms.discard(room_id)
            self.state.direct_rooms.discard(room_id)
        channels = {channel_id(room_id) for room_id in left} | set(self.state.threads)
        await self._remove_channels([c for c in channels if parse_channel_id(c)[0] in left])

    # -- events -----------------------------------------------------------------------------

    async def _handle_event(self, room_id: str, event: object) -> dict[str, Any] | None:
        source = getattr(event, "source", None)
        if not isinstance(source, dict) or not isinstance(source.get("event_id"), str):
            return None
        event_id = source["event_id"]
        sender = source.get("sender")
        mark = marks.mark_of(source)
        if mark is not None:
            if isinstance(event, MegolmEvent):
                self.pending.setdefault(event_id, (room_id, source, time.monotonic()))
            else:
                await self._note_mark(room_id, mark, source)
            return None
        if source.get("type") == "m.room.redaction":
            await self._note_unmarked(source)
        thread_id = None
        if source.get("type") in {
            "m.room.message",
            "m.room.encrypted",
        } and not self.state.was_delivered(event_id):
            thread_id = await self._thread_of(room_id, source)
            self._count_chain(room_id, str(sender), thread_id)
            if thread_id is not None and event_id not in self.event_threads:
                _bounded(self.event_threads)[event_id] = thread_id
        if sender == self.me.user_id:
            self.state.note_own(event_id)
            content = as_dict(source.get("content"))
            relation = as_dict(content.get("m.relates_to"))
            if relation.get("rel_type") == "m.replace" and "m.new_content" in content:
                body = as_dict(content["m.new_content"]).get("body")
                await self._note_root_edit(
                    room_id, str(relation.get("event_id")), str(sender), body
                )
            # A message we moved here answers nobody.
            is_message = source.get("type") in {"m.room.message", "m.room.encrypted"}
            if is_message and MOVED not in content:
                self.note_answered(room_id, thread_id)
                self.last_own[room_id] = Anchor(event_id, thread_id, time.time())
            return None
        if self.state.was_delivered(event_id) or room_id not in self.rooms:
            return None
        if isinstance(event, MegolmEvent):
            self.pending.setdefault(event_id, (room_id, source, time.monotonic()))
            return None
        built = await self._build(
            room_id, source, encrypted=bool(getattr(event, "decrypted", False)), thread_id=thread_id
        )
        return self._ready(room_id, str(sender), built, thread_id)

    async def _note_mark(self, room_id: str, mark: marks.Mark, source: dict[str, Any]) -> None:
        """A thread was named, or marked done or not done."""
        _bounded(self.marking_events)[source["event_id"]] = (room_id, mark.thread_id)
        if mark.kind in marks.NAME_TYPES:
            await self._reread_marks(room_id, mark.thread_id)
            return
        channel = channel_id(room_id, mark.thread_id)
        done = as_dict(source.get("content")).get("done") is True
        _bounded(self.done_marks)[room_id, mark.thread_id] = done
        entry = self.state.threads.get(channel)
        if done and entry is not None:
            entry.done = entry.done or time.time()
        elif not done and self.settings.thread_channels:
            if entry is not None:
                entry.done = None
            elif room_id in self.rooms and self._wanted(room_id):
                self.state.threads[channel] = ThreadChannel(
                    last_event=mark.thread_id,
                    last_activity=time.time(),
                    is_open=room_id in self.open_rooms,
                    name=await self._thread_name(room_id, mark.thread_id),
                )
                await self._add_channels({channel})

    async def _note_unmarked(self, redaction: dict[str, Any]) -> None:
        """Deleting the event that marked a thread brings back the mark before it."""
        target = redaction.get("redacts") or as_dict(redaction.get("content")).get("redacts")
        thread = self.marking_events.pop(target, None) if isinstance(target, str) else None
        if thread is not None:
            await self._reread_marks(*thread)

    async def _reread_marks(self, room_id: str, thread_id: str) -> None:
        """Read a thread's marks again: the newest name does not count if its sender may not name
        the thread."""
        key = (room_id, thread_id)
        self.given_names.pop(key, None)
        await self._update_name(room_id, thread_id)
        entry = self.state.threads.get(channel_id(room_id, thread_id))
        if entry is not None and key in self.done_marks:
            entry.done = (entry.done or time.time()) if self.done_marks[key] else None

    async def _note_root_edit(self, room_id: str, edited: str, sender: str, body: object) -> None:
        """An unnamed thread is called after its root, also when that is edited."""
        root = self.thread_roots.get((room_id, edited))
        if root is not None and root[0] == sender:
            name = thread_name(body if isinstance(body, str) else None)
            self.thread_roots[room_id, edited] = (sender, name)
        await self._update_name(room_id, edited)

    async def _update_name(self, room_id: str, thread_id: str) -> None:
        entry = self.state.threads.get(channel_id(room_id, thread_id))
        if entry is not None:
            entry.name = await self._thread_name(room_id, thread_id) or entry.name

    def _ready(
        self, room_id: str, sender: str, message: dict[str, Any] | None, thread_id: str | None
    ) -> dict[str, Any] | None:
        """The message as delivered: in its thread's channel, quieted past the bot limit, noted
        as one to answer; None when this room's messages are not wanted."""
        message = self._chain_quieted(room_id, sender, message, thread_id)
        if message is None or not self._wanted(room_id):
            return None
        self._note_anchor(room_id, message)
        thread_id = message.get("threadId")
        if thread_id and self.settings.thread_channels:
            message["channelId"] = channel_id(room_id, thread_id)
            self._note_thread(room_id, thread_id, message)
        return message

    def _wanted(self, room_id: str) -> bool:
        only = self.settings.only_rooms
        room = self.rooms.get(room_id)
        return (
            not only
            or room_id in only
            or room_id in self.open_rooms
            or bool(room and room.is_direct)
        )

    async def _thread_of_target(self, room_id: str, target: str) -> str | None:
        """The thread of a message that something happened to (it may be gone by now)."""
        if target in self.event_threads:
            return self.event_threads[target]
        original = await self._fetch(room_id, target)
        return thread_root(as_dict((original or {}).get("content")))

    def _note_anchor(self, room_id: str, message: dict[str, Any]) -> None:
        tags = message["tags"]
        anchor = Anchor(message["messageId"], message.get("threadId"), time.time())
        if "chat:addressed" in tags:
            self.last_addressed[room_id] = anchor
            self.unanswered.pop((room_id, anchor.thread_id), None)
            _bounded(self.unanswered)[room_id, anchor.thread_id] = anchor.received
        elif "chat:ambient" not in tags:
            return  # A reaction or a deletion is not a message to answer.
        self.last_incoming[room_id] = anchor

    def answered(self, room_id: str) -> Anchor | None:
        """The message an answer in this room belongs to.

        The newest one addressed to us, so that chatter in other threads does not pull the answer
        away; the newest of all when none was addressed to us lately.
        """
        for anchors in (self.last_addressed, self.last_incoming):
            anchor = anchors.get(room_id)
            if anchor is not None and time.time() - anchor.received < THREAD_FOLLOW_SECONDS:
                return anchor
        return None

    def note_answered(self, room_id: str, thread_id: str | None) -> None:
        """We wrote there: nothing waits for an answer there, and its channel stays."""
        self.unanswered.pop((room_id, thread_id), None)
        entry = self.state.threads.get(channel_id(room_id, thread_id)) if thread_id else None
        if entry is not None:
            entry.last_activity = time.time()  # Still done, if it was: we had the last word.

    def followed_thread(self, room_id: str) -> str | None:
        """Where a message that names no thread belongs: where one to us waits for an answer.

        When none waits it is a follow-up, or an answer to something said in passing. Between
        several places it does not guess: the caller names one.
        """
        since = time.time() - THREAD_FOLLOW_SECONDS
        places: list[str | None] = [
            thread_id
            for (room, thread_id), received in self.unanswered.items()
            if room == room_id and received > since
        ]
        if not places:
            # Our own last place, and wherever someone has spoken since.
            ours = [a for m in (self.last_addressed, self.last_own) if (a := m.get(room_id))]
            focus = max(ours, key=lambda anchor: anchor.received, default=None)
            newest = self.last_incoming.get(room_id)
            if focus and newest and newest.received <= focus.received:
                newest = None
            for anchor in (focus, newest):
                if anchor and anchor.received > since and anchor.thread_id not in places:
                    places.append(anchor.thread_id)
        if len(places) > 1:
            named = ", ".join(self._place(room_id, thread_id) for thread_id in places)
            msg = f"Not sent: this could answer messages in several places. Pass thread_id: {named}"
            raise ValueError(msg)
        return places[0] if places else None

    def _place(self, room_id: str, thread_id: str | None) -> str:
        if thread_id is None:
            return f'"{threads.MAIN_TIMELINE}" (the main timeline)'
        name = self._known_name(room_id, thread_id)
        return f'"{thread_id}" (thread{f" {name!r}" if name else ""})'

    async def _thread_of(self, room_id: str, raw: dict[str, Any]) -> str | None:
        """The thread of a raw message; an edit is in the thread of the message it edits."""
        content = as_dict(raw.get("content"))
        relation = as_dict(content.get("m.relates_to"))
        target = relation.get("event_id")
        if relation.get("rel_type") == "m.replace" and isinstance(target, str):
            return await self._thread_of_target(room_id, target)
        return thread_root(content)

    def _known_name(self, room_id: str, thread_id: str) -> str | None:
        """What we know a thread is called, without asking the server."""
        key = (room_id, thread_id)
        entry = self.state.threads.get(channel_id(room_id, thread_id))
        last_told = entry.name if entry else None
        _, root_name = self.thread_roots.get(key, (None, None))
        if key not in self.given_names:
            return last_told or root_name
        return self.given_names[key] or root_name or last_told

    async def _thread_name(self, room_id: str, thread_id: str | None) -> str | None:
        """The name given to a thread, or the start of its root's text."""
        if thread_id is None:
            return None
        key = (room_id, thread_id)
        if key not in self.thread_roots:
            root = await self._fetch(room_id, thread_id)
            if root is None or not isinstance(root.get("sender"), str):
                return None
            name = thread_name(_current_body(room_id, {**root, "event_id": thread_id}))
            if name is None:  # Unreadable for now: its key may still arrive.
                return await self._given_name(key, root["sender"])
            _bounded(self.thread_roots)[key] = (root["sender"], name)
        sender, name = self.thread_roots[key]
        return await self._given_name(key, sender) or name

    async def _given_name(self, key: tuple[str, str], root_sender: str) -> str | None:
        if key not in self.given_names:
            room_id, thread_id = key

            async def decrypt(raw: dict[str, Any]) -> dict[str, Any]:
                return self._readable(room_id, raw)

            try:
                found = await marks.read_marks(
                    self.http, room_id, thread_id, starter=root_sender, decrypt=decrypt
                )
            except (RuntimeError, ValueError):
                # Asked again with the next message.
                entry = self.state.threads.get(channel_id(room_id, thread_id))
                return entry.name if entry else None
            for event_id in found.event_ids:
                _bounded(self.marking_events)[event_id] = key
            _bounded(self.done_marks)[key] = found.done is not None
            _bounded(self.given_names)[key] = given_thread_name(found.name)
        return self.given_names[key]

    def _is_bot(self, user_id: str) -> bool:
        bots = self.settings.bot_users
        return user_id == self.me.user_id or bool(bots and bots.fullmatch(user_id))

    def _chain(self, room_id: str, thread_id: str | None) -> int:
        # A thread starts from the main timeline's count: opening one is no way around the limit.
        return self.bot_chain.get((room_id, thread_id), self.bot_chain.get((room_id, None), 0))

    def _count_chain(self, room_id: str, sender: str, thread_id: str | None = None) -> None:
        count = self._chain(room_id, thread_id) + 1 if self._is_bot(sender) else 0
        self.bot_chain.pop((room_id, thread_id), None)  # Re-added as the most recent.
        _bounded(self.bot_chain)[room_id, thread_id] = count

    def _chain_quieted(
        self,
        room_id: str,
        sender: str,
        message: dict[str, Any] | None,
        thread_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Past the bot-to-bot limit a bot's message no longer wakes us; a person resets it."""
        limit = self.settings.bot_chain_limit
        if message is None or not limit or not self._is_bot(sender):
            return message
        if self._chain(room_id, thread_id) <= limit:
            return message
        return quieted(message)

    async def _retry_pending(self) -> list[dict[str, Any]]:
        client = self.client
        assert client is not None  # noqa: S101
        built: list[dict[str, Any]] = []
        for event_id, (room_id, raw, first_seen) in list(self.pending.items()):
            result = _decrypt_with(client, room_id, raw)
            mark = marks.mark_of(raw)
            if mark is not None:
                # Never reported as unreadable: it is no message.
                if result.error is None:
                    await self._note_mark(room_id, mark, result.event)
                elif time.monotonic() - first_seen <= UNDECRYPTABLE_GRACE_SECONDS:
                    continue
                del self.pending[event_id]
                continue
            if result.error is None:
                del self.pending[event_id]
                thread_id = await self._thread_of(room_id, raw)
                fresh = await self._build(
                    room_id, result.event, encrypted=True, thread_id=thread_id
                )
                message = self._ready(room_id, str(raw.get("sender")), fresh, thread_id)
            elif time.monotonic() - first_seen > UNDECRYPTABLE_GRACE_SECONDS:
                del self.pending[event_id]
                sealed = await self._undecryptable(room_id, raw, result.error)
                message = self._ready(
                    room_id, str(raw.get("sender")), sealed, (sealed or {}).get("threadId")
                )
            else:
                continue
            if message is not None:
                built.append(message)
        return built

    async def _undecryptable(
        self, room_id: str, raw: dict[str, Any], error: str
    ) -> dict[str, Any] | None:
        room = self.rooms.get(room_id)
        if room is None:
            return None
        sender = str(raw.get("sender"))
        thread_id = await self._thread_of(room_id, raw)
        incoming = Incoming(
            event_id=str(raw["event_id"]),
            sender=sender,
            sender_name=self._name(room_id, sender),
            timestamp_ms=raw.get("origin_server_ts"),
            msgtype=None,
            body="",
            content={},
            thread_id=thread_id,
            thread_name=await self._thread_name(room_id, thread_id),
            encrypted=True,
            undecryptable=error,
        )
        return build_message(
            room,
            incoming,
            self.me,
            bot_users=self.settings.bot_users,
            raw_content=self.settings.raw_content,
        )

    def _name(self, room_id: str, user_id: str) -> str:
        room = self.client.rooms.get(room_id) if self.client else None
        name = room.user_name(user_id) if room is not None else None
        return name or user_id

    async def _build(
        self, room_id: str, raw: dict[str, Any], *, encrypted: bool, thread_id: str | None = None
    ) -> dict[str, Any] | None:
        room = self.rooms[room_id]
        event_id = raw["event_id"]
        sender = str(raw.get("sender"))
        if sender == self.me.user_id:
            return None
        content = as_dict(raw.get("content"))
        relation = as_dict(content.get("m.relates_to"))
        event_type = raw.get("type")
        name = self._name(room_id, sender)
        ts = raw.get("origin_server_ts") if isinstance(raw.get("origin_server_ts"), int) else None
        if event_type == "m.reaction":
            target = relation.get("event_id")
            if relation.get("rel_type") != "m.annotation" or not self.state.is_own(target):
                return None
            self.state.note_delivered(event_id)
            return build_notice(
                room, event_id=event_id, sender=sender, sender_name=name, timestamp_ms=ts,
                kind="reaction", target_id=str(target), key=str(relation.get("key", "")),
                thread_id=await self._thread_of_target(room_id, str(target)),
                bot_users=self.settings.bot_users,
            )  # fmt: skip
        if event_type == "m.room.redaction":
            target = raw.get("redacts") or content.get("redacts")
            if not isinstance(target, str) or not self.state.was_delivered(target):
                return None
            self.state.note_delivered(event_id)
            return build_notice(
                room, event_id=event_id, sender=sender, sender_name=name, timestamp_ms=ts,
                kind="deletion", target_id=target, bot_users=self.settings.bot_users,
                thread_id=await self._thread_of_target(room_id, target),
            )  # fmt: skip
        if event_type != "m.room.message" or "body" not in content:
            return None
        edit_of = None
        if relation.get("rel_type") == "m.replace":
            new_content = content.get("m.new_content")
            if not isinstance(new_content, dict):
                return None
            edit_of = relation.get("event_id")
            content = {**new_content, "m.mentions": content.get("m.mentions", {})}
            await self._note_root_edit(room_id, str(edit_of), sender, new_content.get("body"))
        reply_to = (relation.get("m.in_reply_to") or {}).get("event_id")
        if thread_id and relation.get("is_falling_back"):
            reply_to = None  # A plain thread message, not a reply inside the thread.
        reply = await self._reply_target(room_id, reply_to) if isinstance(reply_to, str) else None
        msgtype = content.get("msgtype") if isinstance(content.get("msgtype"), str) else None
        attachment = (
            await self._attachment(room_id, event_id, content, msgtype)
            if msgtype in MEDIA_MSGTYPES and not edit_of
            else None
        )
        incoming = Incoming(
            event_id=event_id,
            sender=sender,
            sender_name=name,
            timestamp_ms=ts,
            msgtype=msgtype,
            body=str(content.get("body") or ""),
            content=content,
            thread_id=thread_id,
            thread_name=await self._thread_name(room_id, thread_id),
            reply=reply,
            edit_of=edit_of if isinstance(edit_of, str) else None,
            attachment=attachment,
            encrypted=encrypted,
        )
        self.state.note_delivered(event_id)
        return build_message(
            room,
            incoming,
            self.me,
            bot_users=self.settings.bot_users,
            raw_content=self.settings.raw_content,
        )

    async def _fetch(self, room_id: str, event_id: str) -> dict[str, Any] | None:
        """One event, decrypted when its key is here; None when it cannot be fetched."""
        try:
            room = quote_matrix_id(room_id, sigil="!", label="room ID")
            event = quote_matrix_id(event_id, sigil="$", label="event ID")
            raw = await self.http.json("GET", f"/_matrix/client/v3/rooms/{room}/event/{event}")
        except (RuntimeError, ValueError):
            return None
        return self._readable(room_id, raw)

    def _readable(self, room_id: str, raw: dict[str, Any]) -> dict[str, Any]:
        """The event decrypted when its key is here, else as it is."""
        if raw.get("type") != "m.room.encrypted" or self.client is None:
            return raw
        decrypted = _decrypt_with(self.client, room_id, raw)
        return decrypted.event if decrypted.error is None else raw

    async def _reply_target(self, room_id: str, event_id: str) -> ReplyTarget:
        raw = await self._fetch(room_id, event_id)
        if raw is None:
            return ReplyTarget(event_id=event_id)
        sender = raw.get("sender") if isinstance(raw.get("sender"), str) else None
        content = as_dict(raw.get("content"))
        return ReplyTarget(
            event_id=event_id,
            sender=sender,
            sender_name=self._name(room_id, sender) if sender else None,
            snippet=snippet(content.get("body") if isinstance(content.get("body"), str) else None),
            content=content,
        )

    async def _attachment(
        self, room_id: str, event_id: str, content: dict[str, Any], msgtype: str | None
    ) -> Attachment:
        kind = MEDIA_MSGTYPES.get(msgtype or "", "file")
        info = as_dict(content.get("info"))
        mimetype = info.get("mimetype") if isinstance(info.get("mimetype"), str) else None
        size = info.get("size") if isinstance(info.get("size"), int) else None
        filename = str(content.get("filename") or content.get("body") or "attachment")
        encrypted_file = content.get("file") if isinstance(content.get("file"), dict) else None
        url = content.get("url") or (encrypted_file or {}).get("url")
        spoken = transcript_of(content)  # Heard by the sender's client.
        base = Attachment(
            kind=kind,
            filename=filename,
            mimetype=mimetype,
            size=size,
            voice=is_voice(content),
            round_video=is_round_video(content),
            transcript=spoken.text if spoken else None,
        )
        cap = self.settings.attachment_max_bytes
        if self.settings.attachment_dir is None:
            return replace(base, note="no attachment directory is configured")
        if not isinstance(url, str):
            return replace(base, note="the event has no media URL")
        if size is not None and size > cap:
            return replace(base, note=f"larger than the {cap} byte limit")
        try:
            data, served_type = await self.media.download_bytes(
                url,
                attachment=EventAttachment(url=url, mimetype=mimetype, encryption=encrypted_file),
                max_bytes=cap,
            )
        except (RuntimeError, ValueError) as exc:
            return replace(base, note=str(exc))
        mimetype = mimetype or served_type
        path = save_attachment(
            self.settings.attachment_dir, room_id, event_id, filename, mimetype, data
        )
        image_b64 = (
            base64.b64encode(data).decode("ascii")
            if kind == "image"
            and mimetype in INLINE_IMAGE_TYPES
            and len(data) <= self.settings.inline_image_max_bytes
            else None
        )
        transcript = base.transcript
        if kind == "audio" and transcript is None and self.settings.transcribe_url:
            transcript = await transcribe.transcribe(self.settings, path, mimetype)
        return replace(
            base,
            mimetype=mimetype,
            size=len(data),
            path=str(path),
            image_base64=image_b64,
            transcript=transcript,
        )

    # -- delivery ---------------------------------------------------------------------------

    async def _deliver(self, messages: list[dict[str, Any]]) -> None:
        if not self.grant.allows(INCOMING):
            _LOGGER.warning("channels.incoming not granted: %d message(s) dropped", len(messages))
            return
        await self._add_channels({m["channelId"] for m in messages})
        for attempt in range(1, DELIVERY_ATTEMPTS + 1):
            try:
                result = await self.connection.request("channels/incoming", {"messages": messages})
                break
            except Exception as exc:  # noqa: BLE001 - Retried, then given up loudly.
                if attempt == DELIVERY_ATTEMPTS:
                    _LOGGER.error("channels/incoming failed %d times, dropped: %s", attempt, exc)  # noqa: TRY400
                    return
                await asyncio.sleep(2 * attempt)
        for item in (result or {}).get("results", []):
            if item.get("accepted") is not True:
                _LOGGER.warning(
                    "host did not accept %s: %s", item.get("messageId"), item.get("reason")
                )
        _LOGGER.info("delivered %d message(s)", len(messages))


def _differs(announced: dict[str, Any] | None, current: dict[str, Any]) -> bool:
    """Whether the host should hear about a channel again: not for every message in a thread,
    nor because a thread was opened or closed, which the host did itself."""
    if announced is None:
        return False

    def lasting(channel: dict[str, Any]) -> dict[str, Any]:
        metadata = {k: v for k, v in channel["metadata"].items() if k != "lastActivity"}
        return {**channel, "metadata": metadata, "initiallyOpen": None}

    if lasting(announced) != lasting(current):
        return True
    before, now = (c["metadata"].get("lastActivity") for c in (announced, current))
    if before is None or now is None:
        return False
    age = datetime.fromisoformat(now) - datetime.fromisoformat(before)
    return age.total_seconds() >= ACTIVITY_REFRESH_SECONDS


def _current_body(room_id: str, raw: dict[str, Any]) -> str | None:
    """A message's text, after its last edit."""
    try:
        return normalize_timeline_event(room_id, raw).body
    except (RuntimeError, ValueError):
        return None


def _bounded[K, V](entries: dict[K, V]) -> dict[K, V]:
    """Room for one more entry: the oldest go first."""
    while len(entries) >= THREADS_KEPT:
        del entries[next(iter(entries))]
    return entries
