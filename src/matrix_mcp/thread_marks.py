"""Marks on a thread: the name it was given, and whether it is done. The rules are Kite's
(docs/THREADS.md there), so that both show the same.

Both are room events that relate to the thread's root with a relation type equal to their event
type. In an encrypted room only the relation is readable without the room key.

- **Name**: `moe.crafty.matrix.thread_name` (MSC4558 until it is accepted) or `m.thread.name`,
  `{"name": …}`. The newest one counts, if its sender may name the thread: whoever started it, or
  someone with the power level the room sets for it (a field of `m.room.power_levels` named like
  the event type; 50 without one). An empty name clears it.
- **Done**: `app.kite.thread_done`, `{"done": true|false}`, by anyone who can write. A new message
  does not reopen the thread.

Within one type the server's order counts, not the clocks; between two types, only the time can.
"""

from __future__ import annotations

import asyncio
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import quote

from pydantic import BaseModel, ConfigDict, Field

from matrix_mcp.kite import as_dict
from matrix_mcp.matrix_http import MatrixHTTPError, quote_matrix_id
from matrix_mcp.matrix_moderation import MatrixModeration
from matrix_mcp.push_rules import add_override_rule, override_rules

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from matrix_mcp.matrix_http import MatrixHTTP

    Decrypt = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]

# The first of each is what we send; all of them are read.
NAME_TYPES = ("moe.crafty.matrix.thread_name", "m.thread.name")
DONE_TYPE = "app.kite.thread_done"
MARK_TYPES = (*NAME_TYPES, DONE_TYPE)
NAMING_LEVEL = 50
LONGEST_NAME = 100
QUIET_PREFIX = "app.kite.quiet."
_MARKS_READ = 20
# The message is gone, or this server does not tell.
_NO_MARKS = {HTTPStatus.BAD_REQUEST, HTTPStatus.FORBIDDEN, HTTPStatus.NOT_FOUND}


class ThreadDone(BaseModel):
    model_config = ConfigDict(frozen=True)

    by: str
    timestamp_ms: int | None = None


class ThreadMarks(BaseModel):
    """The name given to a thread, and its "done" mark."""

    model_config = ConfigDict(frozen=True)

    name: str | None = Field(default=None, description="The name given to it; null without one.")
    done: ThreadDone | None = Field(
        default=None, description="Who marked the thread as done, and when; null while it is open."
    )
    # The events these come from: deleting one brings back what was before it.
    event_ids: tuple[str, ...] = Field(default=(), exclude=True)


class Mark(NamedTuple):
    kind: str
    thread_id: str


def mark_of(event: dict[str, Any]) -> Mark | None:
    """The mark an event makes; its relation tells, also while it is encrypted."""
    relation = as_dict(as_dict(event.get("content")).get("m.relates_to"))
    kind, root = relation.get("rel_type"), relation.get("event_id")
    if kind not in MARK_TYPES or not isinstance(root, str):
        return None
    return Mark(kind, root) if event.get("type") in {kind, "m.room.encrypted"} else None


def clean_name(name: object) -> str:
    return name.strip()[:LONGEST_NAME] if isinstance(name, str) else ""


async def may_name(http: MatrixHTTP, room_id: str, *, starter: str | None, user_id: str) -> bool:
    """Whoever started the thread may name it, and moderators may."""
    if user_id == starter:
        return True
    levels = await MatrixModeration(http).power_levels(room_id)
    if user_id in levels.creators:  # Room version 12: above every level, and not listed.
        return True
    stored = await http.room_state(room_id, "m.room.power_levels") or {}
    needed = next(
        (
            level
            for kind in NAME_TYPES
            if isinstance(level := stored.get(kind), int) and not isinstance(level, bool)
        ),
        NAMING_LEVEL,
    )
    return levels.users.get(user_id, levels.users_default) >= needed


async def read_marks(
    http: MatrixHTTP, room_id: str, thread_id: str, *, starter: str | None, decrypt: Decrypt
) -> ThreadMarks:
    """A thread's marks. Raises RuntimeError when the server cannot tell for now."""
    pages = await asyncio.gather(
        *(_relations(http, room_id, thread_id, kind) for kind in MARK_TYPES)
    )
    allowed: dict[str, bool] = {}

    async def newest(kind: str, page: list[dict[str, Any]]) -> dict[str, Any] | None:
        """`page` has the newest first, in the server's order."""
        for raw in page:
            sender = raw.get("sender")
            if not isinstance(sender, str) or as_dict(raw.get("unsigned")).get("redacted_because"):
                continue
            readable = await decrypt(raw)
            if readable.get("type") != kind:
                continue  # Its key is missing.
            if kind in NAME_TYPES:
                if sender not in allowed:
                    allowed[sender] = await may_name(http, room_id, starter=starter, user_id=sender)
                if not allowed[sender]:
                    continue
            return {**raw, "content": as_dict(readable.get("content"))}
        return None

    found = [await newest(kind, page) for kind, page in zip(MARK_TYPES, pages, strict=True)]
    done = found.pop()
    named = max((event for event in found if event), key=_timestamp, default=None)
    marked = done is not None and done["content"].get("done") is True
    return ThreadMarks(
        name=(clean_name(named["content"].get("name")) or None) if named else None,
        done=ThreadDone(by=done["sender"], timestamp_ms=_timestamp(done) or None)
        if done is not None and marked
        else None,
        event_ids=tuple(
            event["event_id"]
            for event in (named, done)
            if event is not None and isinstance(event.get("event_id"), str)
        ),
    )


async def _relations(
    http: MatrixHTTP, room_id: str, thread_id: str, kind: str
) -> list[dict[str, Any]]:
    room = quote_matrix_id(room_id, sigil="!", label="room ID")
    event = quote_matrix_id(thread_id, sigil="$", label="event ID")
    try:
        page = await http.json(
            "GET",
            f"/_matrix/client/v1/rooms/{room}/relations/{event}/{quote(kind, safe='')}",
            params={"dir": "b", "limit": _MARKS_READ},
        )
    except MatrixHTTPError as exc:
        if exc.status_code in _NO_MARKS:
            return []
        raise
    chunk = page.get("chunk")
    return [raw for raw in chunk if isinstance(raw, dict)] if isinstance(chunk, list) else []


def _timestamp(event: dict[str, Any]) -> int:
    value = event.get("origin_server_ts")
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def mark_content(kind: str, thread_id: str, fields: dict[str, Any]) -> dict[str, Any]:
    return {**fields, "m.relates_to": {"rel_type": kind, "event_id": thread_id}}


async def keep_quiet(http: MatrixHTTP) -> None:
    """Servers cannot see that an encrypted event is only a mark, and would count and announce it
    as a new message. One push rule per type stops that for this account, as Kite does."""
    async with http.write_lock("push_rules"):
        known = {
            condition.get("value")
            for rule in await override_rules(http)
            for condition in rule.get("conditions") or []
            if isinstance(condition, dict)
        }
        for kind in MARK_TYPES:
            if kind not in known:
                condition = {
                    "kind": "event_property_is",
                    "key": r"content.m\.relates_to.rel_type",
                    "value": kind,
                }
                await add_override_rule(http, f"{QUIET_PREFIX}{kind}", [condition], [])
