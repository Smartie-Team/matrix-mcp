"""Which thread a message without an explicit `thread_id` goes to.

A long-lived owner that sees incoming messages (the MCPL listener) registers a follower: for a
room, the thread of the message being answered. The send tool in the same process asks it, so an
answer lands in the thread it was asked in. Without an owner nothing is followed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

# As a tool's thread_id: the room's main timeline, whatever thread the last message was in.
MAIN_TIMELINE = "main"

_follower: Callable[[str], str | None] | None = None


def set_follower(follower: Callable[[str], str | None] | None) -> None:
    global _follower  # noqa: PLW0603 - One listener per process, as the shared crypto session.
    _follower = follower


def following() -> bool:
    return _follower is not None


def resolve_thread(room_id: str, thread_id: str | int | None) -> str | int | None:
    """The thread to send to: the one named, none for `main`, else the followed one."""
    if thread_id == MAIN_TIMELINE:
        return None
    if thread_id is not None:
        return thread_id
    return _follower(room_id) if _follower is not None else None
