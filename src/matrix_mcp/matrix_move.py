"""Moving messages to another room or thread, as the Kite client does (docs/MATRIX.md there).

Matrix cannot move an event, so each message is sent again in the new place, saying who wrote it
and when (`app.kite.moved_from`), and the original is deleted. What this module promises:

- Everything that can be checked is checked before the first copy is sent.
- An original is deleted only after its copy was read back from the server.
- The same call can be repeated after it stopped halfway. Every request has a transaction ID made
  from what it does, so a server that already has the copy answers with that one. For the same
  reason a thread's first message is deleted last: until then the thread can still be found.

Servers forget transaction IDs after a while (Synapse: a day at most), so repeat soon.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass, field
from functools import partial
from http import HTTPStatus
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict, Field

from matrix_mcp.kite import FORWARDED, MOVED, as_dict, moved_from
from matrix_mcp.matrix_events import (
    is_decrypted,
    is_redacted,
    replacement_order,
    trusted_replacements,
    valid_replacement,
)
from matrix_mcp.matrix_http import MatrixHTTPError, MatrixNoResponseError, quote_matrix_id
from matrix_mcp.matrix_moderation import MatrixModeration

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from matrix_mcp.matrix_events import MatrixEvents
    from matrix_mcp.matrix_moderation import PowerLevels
    from matrix_mcp.thread_marks import ThreadMarks

MAX_MESSAGES = 200
REASON = "Moved"
_MOVABLE = frozenset({"m.room.message", "m.sticker"})
_POLLS = ("m.poll", "org.matrix.msc3381.poll")
_LIVE_LOCATIONS = ("m.beacon", "org.matrix.msc3672.beacon")
_PAGE = 50
_READS_AT_ONCE = 4
_COPY_TRIES = 3
_NAMED_IN_ERRORS = 5
_RATE_LIMIT_TRIES = 8
_FAILURE_TRIES = 3
_DEFAULT_WAIT = 2.0
_LONGEST_WAIT = 30.0
_QUOTE_TAG = re.compile(r"<mx-reply>.*?</mx-reply>", re.DOTALL | re.IGNORECASE)


class MovedMessage(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: str = Field(description="The original.")
    new_event_id: str = Field(description="Its copy in the new place.")
    original_deleted: bool = Field(
        description="False when the move stopped in between: the message is in both places."
    )


class MoveResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    complete: bool = Field(description="Whether everything was moved; if not, error says why.")
    room_id: str = Field(description="Where the messages went.")
    thread_id: str | None = Field(
        default=None,
        description=(
            "The thread the messages were moved to, or a moved thread in its new place; null for "
            "single messages in the main timeline."
        ),
    )
    messages: list[MovedMessage] = Field(description="The copies that arrived, oldest first.")
    not_moved: list[str] = Field(
        default_factory=list, description="Messages that are still only in their old place."
    )
    already_deleted: list[str] = Field(
        default_factory=list,
        description="Requested messages that were gone before, such as moved by an earlier call.",
    )
    error: str | None = Field(
        default=None,
        description="Why the move stopped. The same call again soon goes on without duplicates.",
    )
    notes: list[str] = Field(
        default_factory=list, description="What could not come along, such as a thread's name."
    )


@dataclass(frozen=True)
class _Message:
    event_id: str
    type: str
    sender: str
    timestamp: int
    encrypted: bool
    thread_id: str | None
    # The message it answers, if it does.
    answers: str | None
    # As it reads now, after its latest edit, without what ties it to its place.
    content: dict[str, Any] = field(repr=False)
    edit_id: str | None = None


@dataclass(frozen=True)
class _Part:
    """A message and, if a thread starts from it, the replies there and the thread's marks."""

    root: _Message
    replies: list[_Message]
    marks: ThreadMarks | None

    @property
    def messages(self) -> list[_Message]:
        return [self.root, *self.replies]


@dataclass(frozen=True)
class _Plan:
    parts: list[_Part]
    already_deleted: list[str]
    names: dict[str, str]

    def in_order(self) -> list[tuple[_Message, _Part]]:
        """Oldest first. Within a thread the server's order counts, not the clocks."""
        timed: list[tuple[int, _Message, _Part]] = []
        for part in self.parts:
            latest = part.root.timestamp
            for message in part.messages:
                latest = max(latest, message.timestamp)
                timed.append((latest, message, part))
        timed.sort(key=lambda entry: entry[0])
        return [(message, part) for _, message, part in timed]


async def move_messages(  # noqa: PLR0913 - Where from, what, and where to.
    events: MatrixEvents,
    source_room: str,
    target_room: str,
    *,
    event_ids: list[str] | None = None,
    thread_id: str | None = None,
    target_thread: str | None = None,
    allow_unencrypted: bool = False,
) -> MoveResult:
    """Move messages, or the thread that starts from `thread_id`, oldest first.

    An exception means that nothing was sent. After that a failure is told in the result, with
    what was moved until then.
    """
    if (event_ids is None) == (thread_id is None):
        msg = "Pass exactly one of event_ids and thread_id"
        raise ValueError(msg)
    requested = list(dict.fromkeys(event_ids or [])) if thread_id is None else [thread_id]
    if not 1 <= len(requested) <= MAX_MESSAGES:
        msg = f"Move between 1 and {MAX_MESSAGES} messages at a time"
        raise ValueError(msg)
    move = _Move(events, source_room, target_room, target_thread)
    plan = await move.prepare(
        requested, whole_thread=thread_id is not None, allow_unencrypted=allow_unencrypted
    )
    return await move.run(plan, whole_thread=thread_id is not None)


class _Move:
    def __init__(
        self, events: MatrixEvents, source_room: str, target_room: str, target_thread: str | None
    ) -> None:
        self.events = events
        self.http = events.http
        self.source_room = source_room
        self.target_room = target_room
        self.target_thread = target_thread
        self.copies: dict[str, str] = {}
        self.deleted: set[str] = set()
        self.notes: list[str] = []

    # -- before anything is sent -----------------------------------------------------------

    async def prepare(
        self, requested: list[str], *, whole_thread: bool, allow_unencrypted: bool
    ) -> _Plan:
        for room_id in dict.fromkeys((self.source_room, self.target_room)):
            await self._require_joined(room_id)
        if self.target_thread is not None:
            await self.events.thread_starter(self.target_room, self.target_thread)
        found = await _each(partial(self.events.fetch_event, self.source_room), requested)
        already_deleted = [raw["event_id"] for raw in found if _is_gone(raw)]
        if len(already_deleted) == len(found):
            msg = "Nothing to move: deleted already, or moved by an earlier call"
            if whole_thread:
                msg += ". Replies that are left in the thread can be moved with event_ids"
            raise ValueError(msg)
        roots = await _each(self._read, [raw for raw in found if not _is_gone(raw)])
        if whole_thread and roots[0].thread_id is not None:
            msg = (
                "That message is a reply in a thread; pass the thread's first message: "
                f"{roots[0].thread_id}"
            )
            raise ValueError(msg)
        # Replies come along with the first message of their thread; do not take them twice.
        chosen = {root.event_id for root in roots}
        parts = await _each(self._part, [r for r in roots if r.thread_id not in chosen])
        parts.sort(key=lambda part: part.root.timestamp)
        messages = [message for part in parts for message in part.messages]
        if len(messages) > MAX_MESSAGES:
            msg = f"More than {MAX_MESSAGES} messages with the replies in threads; move fewer"
            raise ValueError(msg)
        self._require_another_place(parts)
        await self._require_encryption(messages, allow_unencrypted=allow_unencrypted)
        await self._require_permissions(messages)
        senders = sorted({message.sender for message in messages})
        names = await _each(self._display_name, senders)
        return _Plan(parts, already_deleted, dict(zip(senders, names, strict=True)))

    async def _require_joined(self, room_id: str) -> None:
        member = await self.http.room_state(room_id, "m.room.member", self.http.user_id)
        if as_dict(member).get("membership") != "join":
            msg = f"The connected user is not in {room_id}"
            raise ValueError(msg)

    async def _read(self, raw: dict[str, Any]) -> _Message:
        event_id, sender = raw["event_id"], raw["sender"]
        event = await self._decrypted(raw)
        if event is None:
            msg = f"{event_id} cannot be decrypted here, so it cannot be moved"
            raise ValueError(msg)
        original = as_dict(event.get("content"))
        problem = _why_not(event, original)
        if problem is not None:
            msg = f"{event_id} cannot be moved: {problem}. Nothing was moved"
            raise ValueError(msg)
        timestamp = event.get("origin_server_ts")
        if not isinstance(timestamp, int) or isinstance(timestamp, bool):
            msg = f"{event_id} has no valid time"
            raise RuntimeError(msg)  # noqa: TRY004 - A broken server response.
        edit = await self._latest_edit(event)
        content = dict(original)
        if edit is not None:
            # An edit replaces the text; who the message was from before stays true.
            claims = {key: original[key] for key in (MOVED, FORWARDED) if key in original}
            content = {**claims, **edit["content"]["m.new_content"]}
        relation = as_dict(original.get("m.relates_to"))
        in_thread = relation.get("rel_type") == "m.thread"
        answers = as_dict(relation.get("m.in_reply_to")).get("event_id")
        if isinstance(answers, str):
            _strip_quote(content)
        for key in ("m.relates_to", "m.new_content"):
            content.pop(key, None)
        falls_back = in_thread and relation.get("is_falling_back") is True
        return _Message(
            event_id=event_id,
            type=event["type"],
            sender=sender,
            timestamp=timestamp,
            encrypted=is_decrypted(event),
            thread_id=relation.get("event_id") if in_thread else None,
            answers=answers if isinstance(answers, str) and not falls_back else None,
            content=content,
            edit_id=None if edit is None else edit["event_id"],
        )

    async def _decrypted(self, raw: dict[str, Any]) -> dict[str, Any] | None:
        [event], _ = await self.events.decrypt_raw(self.source_room, [raw])
        return None if event.get("type") == "m.room.encrypted" else event

    async def _latest_edit(self, event: dict[str, Any]) -> dict[str, Any] | None:
        """The edit that counts. Servers may leave it out of the event, so they are asked."""
        related, _ = await self._related(event["event_id"], "m.replace")
        edits = [
            raw
            for raw in related
            if raw.get("sender") == event["sender"]
            and isinstance(raw.get("event_id"), str)
            and isinstance(raw.get("origin_server_ts"), int)
            and not _is_gone(raw)
        ]
        for raw in sorted(edits, key=replacement_order, reverse=True):
            edit = await self._decrypted(raw)
            if edit is None:
                msg = f"{event['event_id']} was edited, and the edit cannot be decrypted here"
                raise ValueError(msg)
            trusted = trusted_replacements([edit], original_encrypted=is_decrypted(event))
            if trusted and valid_replacement(self.source_room, event, edit):
                return edit
        return None

    async def _part(self, root: _Message) -> _Part:
        if root.thread_id is not None:
            return _Part(root, [], None)
        related, more = await self._related(root.event_id, "m.thread")
        if more:
            msg = f"The thread of {root.event_id} has more than {MAX_MESSAGES} replies"
            raise ValueError(msg)
        replies = [await self._read(raw) for raw in reversed(related) if not _is_gone(raw)]
        marks = None
        # Also without replies: an earlier call may have moved them all and stopped before this.
        if self.target_thread is None:
            marks = await self.events.thread_marks(
                self.source_room, root.event_id, starter=root.sender
            )
            if marks is None:
                msg = "The thread's name and done mark could not be read; try again later"
                raise RuntimeError(msg)
        return _Part(root, replies, marks)

    async def _related(self, event_id: str, rel_type: str) -> tuple[list[dict[str, Any]], bool]:
        """What relates to an event, newest first, and whether there is more than the most we
        move."""
        room = quote_matrix_id(self.source_room, sigil="!", label="room ID")
        event = quote_matrix_id(event_id, sigil="$", label="event ID")
        path = f"/_matrix/client/v1/rooms/{room}/relations/{event}/{rel_type}"
        found: list[dict[str, Any]] = []
        params: dict[str, str | int] = {"dir": "b", "limit": _PAGE}
        while len(found) <= MAX_MESSAGES:
            page = await self.http.json("GET", path, params=params)
            chunk = page.get("chunk")
            if not isinstance(chunk, list) or not all(isinstance(raw, dict) for raw in chunk):
                msg = "Matrix response had an invalid chunk field"
                raise RuntimeError(msg)
            found.extend(chunk)
            cursor = page.get("next_batch")
            if not isinstance(cursor, str) or not cursor or cursor == params.get("from"):
                return found, len(found) > MAX_MESSAGES
            params["from"] = cursor
        return found, True

    def _require_another_place(self, parts: list[_Part]) -> None:
        if self.source_room != self.target_room:
            return
        if any(self.target_thread == m.event_id for part in parts for m in part.messages):
            msg = "A message cannot be moved into the thread that starts from it"
            raise ValueError(msg)
        there = [part.root for part in parts if part.root.thread_id == self.target_thread]
        if there:
            msg = f"Already in that place: {_listed(there)}"
            raise ValueError(msg)

    async def _require_encryption(
        self, messages: list[_Message], *, allow_unencrypted: bool
    ) -> None:
        if await self.http.room_is_encrypted(self.target_room):
            if self.events.crypto is None:
                msg = "Moving to end-to-end encrypted rooms is not supported in this mode"
                raise ValueError(msg)
        elif not allow_unencrypted and any(message.encrypted for message in messages):
            msg = (
                "These messages are end-to-end encrypted and the new room is not: its server could "
                "read them. Pass allow_unencrypted=true only if the user wants that"
            )
            raise ValueError(msg)

    async def _require_permissions(self, messages: list[_Message]) -> None:
        """Matrix lets everyone delete their own messages, and moderators those of others."""
        moderation = MatrixModeration(self.http)
        source = await moderation.power_levels(self.source_room)
        me = self.http.user_id
        may_redact = _may_send(source, me, "m.room.redaction")
        may_redact_others = may_redact and (
            me in source.creators or _level(source) >= source.redact
        )
        stuck = [m for m in messages if not (may_redact if m.sender == me else may_redact_others)]
        if stuck:
            msg = (
                f"No permission to delete {len(stuck)} of these messages in their old place "
                f"({_listed(stuck)}), so nothing was moved. Only a moderator can move messages "
                "of others"
            )
            raise ValueError(msg)
        target = source
        if self.target_room != self.source_room:
            target = await moderation.power_levels(self.target_room)
        encrypted = await self.http.room_is_encrypted(self.target_room)
        types = {"m.room.encrypted"} if encrypted else {message.type for message in messages}
        if not all(_may_send(target, me, kind) for kind in types):
            msg = "No permission to write in the new room, so nothing was moved"
            raise ValueError(msg)

    async def _display_name(self, user_id: str) -> str:
        member = await self.http.room_state(self.source_room, "m.room.member", user_id)
        name = as_dict(member).get("displayname")
        return name if isinstance(name, str) and name.strip() else user_id

    # -- the move ----------------------------------------------------------------------------

    async def run(self, plan: _Plan, *, whole_thread: bool) -> MoveResult:
        order = plan.in_order()
        # A thread's first message goes last, so that the same call finds the thread again.
        waiting = {
            part.root.event_id: {message.event_id for message in part.messages}
            for part in plan.parts
        }
        error = None
        try:
            for message, part in order:
                await self._copy(message, part, plan.names[message.sender])
                if message is not part.root:
                    await self._delete(message)
                left = waiting[part.root.event_id]
                left.discard(message.event_id)
                if not left:
                    await self._carry_marks(part)
                    await self._delete(part.root)
        except Exception as exc:  # noqa: BLE001 - Whatever it was, tell what was moved.
            error = str(exc) or type(exc).__name__
        ids = [message.event_id for message, _ in order]
        return MoveResult(
            complete=error is None,
            room_id=self.target_room,
            thread_id=self.target_thread or (self.copies.get(ids[0]) if whole_thread else None),
            messages=[
                MovedMessage(
                    event_id=event_id,
                    new_event_id=self.copies[event_id],
                    original_deleted=event_id in self.deleted,
                )
                for event_id in ids
                if event_id in self.copies
            ],
            not_moved=[event_id for event_id in ids if event_id not in self.copies],
            already_deleted=plan.already_deleted,
            error=error,
            notes=self.notes,
        )

    async def _copy(self, message: _Message, part: _Part, name: str) -> None:
        """Send the copy, and return only when the server has it."""
        thread = self.target_thread
        if thread is None and message is not part.root:
            thread = self.copies[part.root.event_id]
        # Nobody is told a second time about being mentioned.
        content = {**message.content, "m.mentions": {}, MOVED: _author(message, name)}
        relation = self._relation(message, thread)
        if relation:
            content["m.relates_to"] = relation
        for attempt in range(_COPY_TRIES):
            transaction = self._transaction("copy", message, thread, attempt)
            copy = await _patiently(
                partial(
                    self.events.send,
                    self.target_room,
                    message.type,
                    content,
                    transaction_id=transaction,
                )
            )
            stored = await _patiently(
                partial(self.events.fetch_event, self.target_room, copy), may_be_late=True
            )
            # An earlier call's copy, deleted by someone since: that one must not count.
            if not _is_gone(stored):
                self.copies[message.event_id] = copy
                return
        msg = f"The copies of {message.event_id} keep being deleted in the new place"
        raise RuntimeError(msg)

    def _relation(self, message: _Message, thread: str | None) -> dict[str, Any]:
        relation: dict[str, Any] = {}
        if thread is not None:
            relation = {"rel_type": "m.thread", "event_id": thread, "is_falling_back": False}
        # What it answers comes along if that moved too, or if it is in the same room.
        answered = message.answers and self.copies.get(message.answers)
        if not answered and self.source_room == self.target_room:
            answered = message.answers
        if answered:
            relation["m.in_reply_to"] = {"event_id": answered}
        return relation

    async def _delete(self, message: _Message) -> None:
        transaction = self._transaction("delete", message)
        await _patiently(
            lambda: self.events.delete(
                self.source_room, message.event_id, reason=REASON, transaction_id=transaction
            )
        )
        self.deleted.add(message.event_id)

    async def _carry_marks(self, part: _Part) -> None:
        """A thread that stays one of its own keeps its name and its done mark."""
        if part.marks is None:
            return
        copy = self.copies[part.root.event_id]
        if part.marks.name is not None:
            await self._carry(
                f"the thread's name {part.marks.name!r}",
                partial(
                    self.events.set_thread_name,
                    self.target_room,
                    copy,
                    part.marks.name,
                    transaction_id=self._transaction("name", part.root, copy),
                ),
            )
        if part.marks.done is not None:
            await self._carry(
                "the thread's done mark",
                partial(
                    self.events.set_thread_done,
                    self.target_room,
                    copy,
                    done=True,
                    transaction_id=self._transaction("done", part.root, copy),
                ),
            )

    async def _carry(self, what: str, request: Callable[[], Awaitable[str]]) -> None:
        try:
            await _patiently(request)
        except MatrixHTTPError as exc:
            if exc.status_code != HTTPStatus.FORBIDDEN:
                raise
            self.notes.append(f"No permission in the new room to set {what}")

    def _transaction(self, step: str, message: _Message, *details: str | int | None) -> str:
        """The same for the same step of the same move, also in a later call."""
        key = [step, self.source_room, message.event_id, message.edit_id, self.target_room]
        digest = hashlib.sha256(json.dumps([*key, *details]).encode()).hexdigest()
        return f"move-{digest}"


async def _each[A, T](read: Callable[[A], Awaitable[T]], items: Iterable[A]) -> list[T]:
    """A few at a time; the first failure stops the others."""
    at_once = asyncio.Semaphore(_READS_AT_ONCE)

    async def one(item: A) -> T:
        async with at_once:
            return await read(item)

    tasks = [asyncio.create_task(one(item)) for item in items]
    try:
        return list(await asyncio.gather(*tasks))
    finally:
        for task in tasks:
            task.cancel()


async def _patiently[T](request: Callable[[], Awaitable[T]], *, may_be_late: bool = False) -> T:
    """Repeat a request that is safe to repeat: when the server asks to wait, or did not answer.

    `may_be_late`: what was just written may take a moment to be readable.
    """
    limited = failed = 0
    while True:
        try:
            return await request()
        except MatrixHTTPError as exc:
            if exc.status_code == HTTPStatus.TOO_MANY_REQUESTS:
                limited += 1
                if limited > _RATE_LIMIT_TRIES:
                    raise
                wait = min(exc.retry_after or _DEFAULT_WAIT, _LONGEST_WAIT)
            else:
                failed += 1
                late = may_be_late and exc.status_code == HTTPStatus.NOT_FOUND
                broken = exc.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR
                if failed > _FAILURE_TRIES or not (late or broken):
                    raise
                wait = _backoff(failed)
        except MatrixNoResponseError:
            failed += 1
            if failed > _FAILURE_TRIES:
                raise
            wait = _backoff(failed)
        await asyncio.sleep(wait)


def _backoff(failed: int) -> float:
    return float(2 ** (failed - 1))


def _is_gone(raw: dict[str, Any]) -> bool:
    return is_redacted(raw) or not raw.get("content")


def _why_not(event: dict[str, Any], content: dict[str, Any]) -> str | None:
    kind = event["type"]
    if kind.startswith(_POLLS):
        return "a poll would lose its votes"
    if kind.startswith(_LIVE_LOCATIONS):
        return "a live location would lose its updates"
    if "state_key" in event or kind not in _MOVABLE:
        return f"{kind} is not a message"
    if as_dict(content.get("m.relates_to")).get("rel_type") == "m.replace":
        return "it is an edit; pass the message it edits"
    if kind == "m.room.message":
        msgtype = content.get("msgtype")
        if not isinstance(msgtype, str) or msgtype.startswith("m.key.verification."):
            return "it is not an ordinary message"
    return None


def _strip_quote(content: dict[str, Any]) -> None:
    """Older clients put a quote of the answered message before the text."""
    body, formatted = content.get("body"), content.get("formatted_body")
    if isinstance(body, str) and body.startswith(("> <@", "> * <@")):
        lines = body.split("\n")
        quoted = next((i for i, line in enumerate(lines) if not line.startswith(">")), len(lines))
        rest = lines[quoted:]
        content["body"] = "\n".join(rest[1:] if rest and not rest[0] else rest)
    if isinstance(formatted, str):
        content["formatted_body"] = _QUOTE_TAG.sub("", formatted)


def _author(message: _Message, name: str) -> dict[str, Any]:
    """Who wrote it and when; for a message that was moved before, what it said about that."""
    before = moved_from(message.content)
    if before is not None:
        return {"user_id": before.user_id, "name": before.name, "ts": before.timestamp_ms}
    return {"user_id": message.sender, "name": name, "ts": message.timestamp}


def _level(levels: PowerLevels) -> int:
    return levels.users_default if levels.own_level is None else levels.own_level


def _may_send(levels: PowerLevels, user_id: str, kind: str) -> bool:
    needed = levels.events.get(kind, levels.events_default)
    return user_id in levels.creators or _level(levels) >= needed


def _listed(messages: list[_Message]) -> str:
    names = ", ".join(message.event_id for message in messages[:_NAMED_IN_ERRORS])
    return names if len(messages) <= _NAMED_IN_ERRORS else f"{names}, …"
