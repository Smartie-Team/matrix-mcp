"""Marks on a thread: the name it was given, and whether it is done.

Both are room events that relate to the thread's root with a relation type equal to their event
type. In an encrypted room only the relation is readable without the room key.

- **Name**: `m.thread.name` (MSC4558) or, until that is stable, `moe.crafty.matrix.thread_name`,
  `{"name": …}`. The newest one counts, if its sender may name the thread: whoever started it, or
  someone with the power level for that event type (50 unless the room sets one). An empty name
  clears it.
- **Done**: `app.kite.thread_done`, `{"done": true|false}`, by anyone (the Kite client).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import quote

from matrix_mcp.matrix_http import quote_matrix_id
from matrix_mcp.matrix_moderation import MatrixModeration
from matrix_mcp.mcpl.incoming import as_dict

if TYPE_CHECKING:
    from collections.abc import Callable

    from matrix_mcp.matrix_http import MatrixHTTP
    from matrix_mcp.matrix_moderation import PowerLevels

NAME_TYPES = ("m.thread.name", "moe.crafty.matrix.thread_name")
DONE_TYPE = "app.kite.thread_done"
MARK_TYPES = (*NAME_TYPES, DONE_TYPE)
NAMING_LEVEL = 50
_MARKS_READ = 20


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


def _may_name(levels: PowerLevels, sender: str, kind: str) -> bool:
    if sender in levels.creators:  # Room version 12: above every level, and not listed.
        return True
    return levels.users.get(sender, levels.users_default) >= levels.events.get(kind, NAMING_LEVEL)


async def given_name(
    http: MatrixHTTP,
    room_id: str,
    thread_id: str,
    *,
    root_sender: str,
    decrypt: Callable[[dict[str, Any]], dict[str, Any]],
) -> tuple[str | None, str | None]:
    """The name given to a thread, and the event that gave it.

    Raises RuntimeError when the server cannot tell.
    """
    room = quote_matrix_id(room_id, sigil="!", label="room ID")
    event = quote_matrix_id(thread_id, sigil="$", label="event ID")
    found: list[tuple[str, dict[str, Any]]] = []
    for kind in NAME_TYPES:
        page = await http.json(
            "GET",
            f"/_matrix/client/v1/rooms/{room}/relations/{event}/{quote(kind, safe='')}",
            params={"dir": "b", "limit": _MARKS_READ},
        )
        chunk = page.get("chunk")
        found += [(kind, raw) for raw in chunk if isinstance(raw, dict)] if chunk else []
    # Stable: within one type the server's order stands.
    found.sort(key=lambda item: item[1].get("origin_server_ts") or 0, reverse=True)
    levels: PowerLevels | None = None
    for kind, raw in found:
        sender = str(raw.get("sender"))
        if sender != root_sender:
            levels = levels or await MatrixModeration(http).power_levels(room_id)
            if not _may_name(levels, sender, kind):
                continue
        readable = decrypt(raw)
        if readable.get("type") != kind:
            continue  # Its key is missing.
        name = as_dict(readable.get("content")).get("name")
        event_id = raw.get("event_id")
        return (name if isinstance(name, str) else None), (
            event_id if isinstance(event_id, str) else None
        )
    return None, None
