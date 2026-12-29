"""Shared Matrix conversation tools for stdio and hosted transports."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Annotated, Literal, Protocol

from fastmcp import FastMCP  # noqa: TC002 - FastMCP resolves tool annotations at runtime.
from pydantic import BaseModel, ConfigDict, Field

from matrix_mcp.matrix_events import (  # noqa: TC001
    EventContext,
    HistoryPage,
    MatrixEvents,
    ReactionSummary,
    SearchPage,
    ThreadNotifications,
    ThreadPage,
)
from matrix_mcp.matrix_media import (
    MAX_SAFE_JSON_INTEGER,
    MXC_URI_PATTERN,
    DownloadedMedia,
    MatrixMedia,
    UploadedMedia,
)
from matrix_mcp.matrix_moderation import MatrixModeration, PinnedEvents, PowerLevels  # noqa: TC001
from matrix_mcp.matrix_move import MAX_MESSAGES, MoveResult, move_messages
from matrix_mcp.matrix_rooms import (  # noqa: TC001
    CreatedRoom,
    DirectRoom,
    InvitationPage,
    JoinedRoom,
    MatrixRooms,
    ReceiptList,
    SpaceChildren,
    SpaceChildResult,
    SpaceHierarchy,
    UnreadPage,
)
from matrix_mcp.push_rules import ThreadMode  # noqa: TC001
from matrix_mcp.thread_marks import LONGEST_NAME
from matrix_mcp.threads import MAIN_TIMELINE

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractAsyncContextManager


ROOM_OWNERS_ENV = "MATRIX_MCP_ROOM_OWNERS"


def room_owners() -> list[str]:
    """Users who get the same control as the connected user over the rooms it creates.

    Comma-separated Matrix IDs in MATRIX_MCP_ROOM_OWNERS; set by the operator, not a tool.
    """
    return [item.strip() for item in os.environ.get(ROOM_OWNERS_ENV, "").split(",") if item.strip()]


class ConversationClient(Protocol):
    @property
    def events(self) -> MatrixEvents: ...

    @property
    def rooms(self) -> MatrixRooms: ...

    @property
    def media(self) -> MatrixMedia: ...

    @property
    def moderation(self) -> MatrixModeration: ...


RoomID = Annotated[str, Field(pattern=r"^![^\s:/?#]+(?::[^\s/?#]+)?$")]
RoomIDOrAlias = Annotated[
    str,
    Field(pattern=r"^(?:![^\s:/?#]+(?::[^\s/?#]+)?|#[^\s:]+:[^\s/?#]+)$"),
]
EventID = Annotated[str, Field(pattern=r"^\$[^\s]+$")]
UserID = Annotated[str, Field(pattern=r"^@[^\s:]+:[^\s/?#@]+$")]
MediaURL = Annotated[str, Field(pattern=MXC_URI_PATTERN)]
TransactionID = Annotated[str, Field(min_length=1, max_length=255, pattern=r"^\S+$")]
Filename = Annotated[str, Field(min_length=1, pattern=r"^[^\x00-\x1f\x7f/\\]+$")]
ContentType = Annotated[
    str,
    Field(pattern=r"^[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+$"),
]
MediaBase64 = Annotated[str, Field(max_length=6_990_508)]
Cursor = Annotated[str, Field(min_length=1)]
PowerLevel = Annotated[int, Field(ge=-(2**53) + 1, le=2**53 - 1)]


class EventActionResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: str


class StatusResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: str


class ConversationTools:
    """Tool wrappers around request-scoped or locally owned Matrix clients."""

    def __init__(
        self,
        client: Callable[[], AbstractAsyncContextManager[ConversationClient]],
    ) -> None:
        self.client = client

    async def matrix_read_history(
        self,
        room_id: RoomID,
        limit: Annotated[int, Field(ge=1, le=100)] = 20,
        before: str | None = None,
    ) -> HistoryPage:
        """Read newest-first history without marking it read.

        Edits use valid server bundles, replacements returned in the page, and a bounded
        advertised recovery scan. Original content can remain when the homeserver omits both
        direct sources.
        """
        async with self.client() as client:
            return await client.events.history(room_id, limit=limit, before=before)

    async def matrix_get_event_context(
        self,
        room_id: RoomID,
        event_id: EventID,
        limit: Annotated[int, Field(ge=1, le=50)] = 10,
    ) -> EventContext:
        """Read one event and bounded surrounding events without marking the room read.

        Edits use valid server bundles, replacements returned in the context, and a bounded
        advertised recovery scan. Original content can remain when the homeserver omits both
        direct sources.
        """
        async with self.client() as client:
            return await client.events.context(room_id, event_id, limit=limit)

    async def matrix_reply(
        self,
        room_id: RoomID,
        event_id: EventID,
        body: Annotated[str, Field(min_length=1)],
        transaction_id: TransactionID | None = None,
    ) -> EventActionResult:
        """Reply as the connected user only when the user explicitly requests a reply.

        Markdown text is rendered to Matrix HTML.
        """
        async with self.client() as client:
            result = await client.events.reply(
                room_id,
                event_id,
                body,
                transaction_id=transaction_id,
            )
        return EventActionResult(event_id=result)

    async def matrix_react(
        self,
        room_id: RoomID,
        event_id: EventID,
        key: Annotated[str, Field(min_length=1)],
        transaction_id: TransactionID | None = None,
    ) -> EventActionResult:
        """React as the connected user only when the user explicitly requests a reaction."""
        async with self.client() as client:
            result = await client.events.react(
                room_id,
                event_id,
                key,
                transaction_id=transaction_id,
            )
        return EventActionResult(event_id=result)

    async def matrix_edit_message(
        self,
        room_id: RoomID,
        event_id: EventID,
        body: Annotated[str, Field(min_length=1)],
        transaction_id: TransactionID | None = None,
    ) -> EventActionResult:
        """Edit an owned message only when the user explicitly requests that change.

        Markdown text is rendered to Matrix HTML.
        """
        async with self.client() as client:
            result = await client.events.edit(
                room_id,
                event_id,
                body,
                transaction_id=transaction_id,
            )
        return EventActionResult(event_id=result)

    async def matrix_redact_event(
        self,
        room_id: RoomID,
        event_id: EventID,
        reason: str | None = None,
        transaction_id: TransactionID | None = None,
    ) -> EventActionResult:
        """Redact an owned event only when the user explicitly requests its removal."""
        async with self.client() as client:
            result = await client.events.redact(
                room_id,
                event_id,
                reason=reason,
                transaction_id=transaction_id,
            )
        return EventActionResult(event_id=result)

    async def matrix_search_messages(
        self,
        search_term: Annotated[str, Field(min_length=1)],
        room_id: RoomID | None = None,
        limit: Annotated[int, Field(ge=1, le=50)] = 10,
        order_by: Literal["recent", "rank"] = "recent",
        next_batch: Cursor | None = None,
    ) -> SearchPage:
        """Search message text with the homeserver's full-text search, optionally in one room.

        Homeservers cannot index end-to-end encrypted rooms, so their messages never match.
        Pass next_batch unchanged for more results; read matches with matrix_get_event_context.
        """
        async with self.client() as client:
            return await client.events.search(
                search_term,
                room_id=room_id,
                limit=limit,
                order_by=order_by,
                next_batch=next_batch,
            )

    async def matrix_list_threads(
        self,
        room_id: RoomID,
        include: Literal["all", "participated"] = "all",
        limit: Annotated[int, Field(ge=1, le=50)] = 20,
        before: Cursor | None = None,
    ) -> ThreadPage:
        """List a room's threads, newest first, with names, reply counts and latest replies.

        marks has the name given to a thread and whether it is done.
        Pass next_batch unchanged as before for older threads; read one with matrix_read_thread.
        """
        async with self.client() as client:
            return await client.events.threads(
                room_id,
                include=include,
                limit=limit,
                before=before,
            )

    async def matrix_set_thread_name(
        self,
        room_id: RoomID,
        thread_id: EventID,
        name: Annotated[str, Field(max_length=LONGEST_NAME)],
    ) -> EventActionResult:
        """Name a thread only when explicitly requested; an empty name removes the name.

        thread_id is the thread's first message. Whoever wrote that message, and moderators, can
        name it. Clients that know thread names (MSC4558), such as Kite, show it.
        """
        async with self.client() as client:
            result = await client.events.set_thread_name(room_id, thread_id, name)
        return EventActionResult(event_id=result)

    async def matrix_set_thread_done(
        self,
        room_id: RoomID,
        thread_id: EventID,
        done: bool = True,  # noqa: FBT001, FBT002 - MCP exposes a named flag.
    ) -> EventActionResult:
        """Mark a thread as done, or open it again with done=false, only when requested.

        thread_id is the thread's first message. It is a mark that Kite shows, not a lock: people
        can still write there, and a new message does not open the thread again.
        """
        async with self.client() as client:
            result = await client.events.set_thread_done(room_id, thread_id, done=done)
        return EventActionResult(event_id=result)

    async def matrix_move_messages(  # noqa: PLR0913 - Where from, what, and where to.
        self,
        room_id: RoomID,
        to_room_id: RoomID,
        event_ids: Annotated[
            list[EventID] | None, Field(min_length=1, max_length=MAX_MESSAGES)
        ] = None,
        thread_id: EventID | None = None,
        to_thread_id: EventID | Literal["main"] = MAIN_TIMELINE,
        allow_unencrypted: bool = False,  # noqa: FBT001, FBT002 - MCP exposes a named flag.
    ) -> MoveResult:
        """Move messages to another room or thread only when explicitly requested.

        Pass event_ids, or thread_id (its first message) for a whole thread. to_thread_id is an
        existing thread in to_room_id, by its first message, or "main" for the main timeline; a
        thread moved there stays a thread, with its name and done mark. Replies always come along
        with the first message of their thread; reactions do not.

        Each message is sent again by the connected user, naming its author (which only clients
        such as Kite show), and the original is deleted once the copy has arrived. Moving
        messages of others takes the right to delete them. Polls and live locations cannot be
        moved. Up to 200 messages, oldest first; this can take minutes when the homeserver limits
        the rate. If it stops halfway (complete=false, or no answer), repeat the same call soon:
        it goes on without duplicates.
        """
        async with self.client() as client:
            return await move_messages(
                client.events,
                room_id,
                to_room_id,
                event_ids=event_ids,
                thread_id=thread_id,
                target_thread=None if to_thread_id == MAIN_TIMELINE else to_thread_id,
                allow_unencrypted=allow_unencrypted,
            )

    async def matrix_get_thread_notifications(
        self, room_id: RoomID, thread_id: EventID
    ) -> ThreadNotifications:
        """Read what the connected user's devices are notified about in one thread."""
        async with self.client() as client:
            return await client.events.thread_notifications(room_id, thread_id)

    async def matrix_set_thread_notifications(
        self, room_id: RoomID, thread_id: EventID, mode: ThreadMode
    ) -> ThreadNotifications:
        """Choose what the connected user is notified about in one thread, only when requested.

        all: every reply; mentions: only mentions; off: nothing; default: the same as the room.
        These are the account's push rules: they change notifications and unread counts on all
        its devices, not which messages a live session receives.
        """
        async with self.client() as client:
            return await client.events.set_thread_notifications(room_id, thread_id, mode)

    async def matrix_get_reactions(
        self,
        room_id: RoomID,
        event_id: EventID,
        limit: Annotated[int, Field(ge=1, le=500)] = 200,
    ) -> ReactionSummary:
        """Summarize reactions on an event: each key, how many users used it, and who."""
        async with self.client() as client:
            return await client.events.reactions(room_id, event_id, limit=limit)

    async def matrix_get_read_receipts(
        self,
        room_id: RoomID,
        event_id: EventID | None = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 50,
    ) -> ReceiptList:
        """Show each member's latest read receipt in a room, newest first.

        Pass event_id to check who has read up to that event. Members with private receipts
        or receipts turned off do not appear.
        """
        async with self.client() as client:
            return await client.rooms.receipts(room_id, event_id=event_id, limit=limit)

    async def matrix_get_space_hierarchy(
        self,
        space_id: RoomID,
        limit: Annotated[int, Field(ge=1, le=100)] = 50,
        max_depth: Annotated[int, Field(ge=1, le=5)] = 1,
        next_batch: Cursor | None = None,
    ) -> SpaceHierarchy:
        """List the rooms in a space, with member counts and whether you have joined each."""
        async with self.client() as client:
            return await client.rooms.hierarchy(
                space_id,
                limit=limit,
                max_depth=max_depth,
                next_batch=next_batch,
            )

    async def matrix_get_power_levels(self, room_id: RoomID) -> PowerLevels:
        """Read a room's power levels: who can do what, and the connected user's own level."""
        async with self.client() as client:
            return await client.moderation.power_levels(room_id)

    async def matrix_list_invitations(
        self,
        limit: Annotated[int, Field(ge=1, le=100)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> InvitationPage:
        """List current invitations from a fresh bounded sync snapshot.

        Limit and offset page the snapshot output after download; they do not reduce its bytes.
        """
        async with self.client() as client:
            return await client.rooms.invitations(limit=limit, offset=offset)

    async def matrix_join_room(
        self, room: RoomIDOrAlias, via: list[str] | None = None
    ) -> JoinedRoom:
        """Join a Matrix room on the owner's request, using a raw room ID or alias.

        Accept a pending invitation or join any room the homeserver allows, including public
        rooms. Pass via server names when needed to find a remote room.
        """
        async with self.client() as client:
            return await client.rooms.join_room(room, via=via)

    async def matrix_leave_room(
        self,
        room_id: RoomID,
        reason: str | None = None,
    ) -> StatusResult:
        """Leave or decline a room only when the user explicitly requests it."""
        async with self.client() as client:
            await client.rooms.leave(room_id, reason=reason)
        return StatusResult(status="left")

    async def matrix_create_room(
        self,
        name: str | None = None,
        topic: str | None = None,
        invite: Annotated[list[UserID] | None, Field(max_length=100)] = None,
        encrypted: bool | None = None,  # noqa: FBT001 - MCP exposes a named flag.
        space_id: RoomID | None = None,
    ) -> CreatedRoom:
        """Create a private room only when the user explicitly requests one.

        encrypted: true for end-to-end encryption, false for none, omit for the homeserver's
        default (the result says which). space_id adds the room to that space, where its
        members may join it. Users configured as room owners get the same control as you.
        """
        async with self.client() as client:
            return await client.rooms.create(
                name=name,
                topic=topic,
                invite=invite,
                encrypted=encrypted,
                owners=room_owners(),
                parent_space_id=space_id,
            )

    async def matrix_create_space(
        self,
        name: str,
        topic: str | None = None,
        invite: Annotated[list[UserID] | None, Field(max_length=100)] = None,
        parent_space_id: RoomID | None = None,
    ) -> CreatedRoom:
        """Create a private space (a group of rooms) only when the user explicitly requests one.

        Spaces are never encrypted; the rooms in them can be. parent_space_id nests it in
        another space. Users configured as room owners get the same control as you.
        """
        async with self.client() as client:
            return await client.rooms.create(
                name=name,
                topic=topic,
                invite=invite,
                owners=room_owners(),
                space=True,
                parent_space_id=parent_space_id,
            )

    async def matrix_add_space_child(
        self,
        space_id: RoomID,
        room_id: RoomID,
        suggested: bool = False,  # noqa: FBT001, FBT002 - MCP exposes a named flag.
        order: Annotated[str | None, Field(min_length=1, max_length=50)] = None,
    ) -> SpaceChildResult:
        """Add a room (or a space) to a space only when explicitly requested.

        Needs permission to change the space. suggested highlights the room to members;
        order (short ASCII text) sorts the space's rooms.
        """
        async with self.client() as client:
            return await client.rooms.add_space_child(
                space_id, room_id, suggested=suggested, order=order
            )

    async def matrix_remove_space_child(
        self, space_id: RoomID, room_id: RoomID
    ) -> SpaceChildResult:
        """Remove a room from a space only when explicitly requested; the room itself stays."""
        async with self.client() as client:
            return await client.rooms.remove_space_child(space_id, room_id)

    async def matrix_list_space_children(self, space_id: RoomID) -> SpaceChildren:
        """List every room in a joined space, including ones you have not joined."""
        async with self.client() as client:
            return await client.rooms.space_children(space_id)

    async def matrix_create_dm(
        self,
        user_id: UserID,
        encrypted: bool = False,  # noqa: FBT001, FBT002 - MCP exposes a named flag.
    ) -> DirectRoom:
        """Open a direct chat with one user only when explicitly requested.

        Reuses an existing direct chat with that user when there is one. Encrypted direct
        chats need local mode.
        """
        async with self.client() as client:
            return await client.rooms.create_dm(user_id, encrypted=encrypted)

    async def matrix_pin_message(self, room_id: RoomID, event_id: EventID) -> PinnedEvents:
        """Pin a message in a room only when explicitly requested. Requires room permission."""
        async with self.client() as client:
            return await client.moderation.pin(room_id, event_id)

    async def matrix_unpin_message(self, room_id: RoomID, event_id: EventID) -> PinnedEvents:
        """Unpin a message in a room only when explicitly requested. Requires room permission."""
        async with self.client() as client:
            return await client.moderation.unpin(room_id, event_id)

    async def matrix_kick_user(
        self,
        room_id: RoomID,
        user_id: UserID,
        reason: str | None = None,
    ) -> StatusResult:
        """Remove a user from a room only when explicitly requested; they may rejoin if allowed."""
        async with self.client() as client:
            await client.moderation.kick(room_id, user_id, reason=reason)
        return StatusResult(status="kicked")

    async def matrix_ban_user(
        self,
        room_id: RoomID,
        user_id: UserID,
        reason: str | None = None,
    ) -> StatusResult:
        """Ban a user from a room only when explicitly requested; they stay out until unbanned."""
        async with self.client() as client:
            await client.moderation.ban(room_id, user_id, reason=reason)
        return StatusResult(status="banned")

    async def matrix_unban_user(
        self,
        room_id: RoomID,
        user_id: UserID,
        reason: str | None = None,
    ) -> StatusResult:
        """Lift a user's ban only when explicitly requested; it does not invite them back."""
        async with self.client() as client:
            await client.moderation.unban(room_id, user_id, reason=reason)
        return StatusResult(status="unbanned")

    async def matrix_set_power_level(
        self,
        room_id: RoomID,
        user_id: UserID,
        level: PowerLevel | None,
    ) -> EventActionResult:
        """Set a user's power level only when explicitly requested; null resets it to the default.

        Refuses to lower the connected user's own level, which only someone else could undo.
        """
        async with self.client() as client:
            result = await client.moderation.set_power_level(room_id, user_id, level)
        return EventActionResult(event_id=result)

    async def matrix_get_unread(
        self,
        limit: Annotated[int, Field(ge=1, le=100)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
        timeline_limit: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> UnreadPage:
        """Read a fresh unread snapshot without marking anything read.

        Rooms require homeserver unread counts or a marked-unread flag. Mentions are bounded
        details within those rooms. Limit and offset page output after the bounded snapshot is
        downloaded, and pages can change concurrently.
        """
        async with self.client() as client:
            return await client.rooms.unread(
                limit=limit,
                offset=offset,
                timeline_limit=timeline_limit,
            )

    async def matrix_mark_read(
        self,
        room_id: RoomID,
        event_id: EventID,
        public_receipt: bool = False,  # noqa: FBT001, FBT002 - MCP exposes a named flag.
    ) -> StatusResult:
        """Mark through an event read, clear its manual unread flag, and default to private."""
        async with self.client() as client:
            await client.rooms.mark_read(
                room_id,
                event_id,
                public_receipt=public_receipt,
            )
        return StatusResult(status="read")

    async def matrix_upload_media(
        self,
        data_base64: MediaBase64,
        filename: Filename,
        content_type: ContentType = "application/octet-stream",
    ) -> UploadedMedia:
        """Upload base64 media, such as an avatar image, only when explicitly requested.

        Uploads are stored unencrypted on the homeserver. To share a file in an end-to-end
        encrypted room, use matrix_send_message with file_path instead (local mode).
        """
        async with self.client() as client:
            return await client.media.upload(
                data_base64,
                filename,
                content_type=content_type,
            )

    async def matrix_download_media(
        self,
        media_url: MediaURL,
        room_id: RoomID | None = None,
        event_id: EventID | None = None,
    ) -> DownloadedMedia:
        """Download bounded media from an mxc URI without accepting an HTTP URL or path.

        For an encrypted attachment (media.encrypted), also pass the room_id and event_id of
        its message so the file can be decrypted.
        """
        if room_id is None or event_id is None:
            if room_id is not None or event_id is not None:
                msg = "Pass room_id and event_id together"
                raise ValueError(msg)
            async with self.client() as client:
                return await client.media.download(media_url)
        async with self.client() as client:
            attachment = await client.events.attachment(room_id, event_id)
            return await client.media.download(media_url, attachment=attachment)

    async def matrix_send_media(  # noqa: PLR0913 - MCP exposes attachment metadata directly.
        self,
        room_id: RoomID,
        media_url: MediaURL,
        filename: Filename,
        content_type: ContentType = "application/octet-stream",
        size: Annotated[int | None, Field(ge=0, le=MAX_SAFE_JSON_INTEGER)] = None,
        thread_id: EventID | None = None,
        transaction_id: TransactionID | None = None,
    ) -> EventActionResult:
        """Send uploaded media only when explicitly requested, optionally in a thread.

        Refuses end-to-end encrypted rooms; use matrix_send_message with file_path there.
        """
        async with self.client() as client:
            result = await client.media.send(
                room_id,
                media_url,
                filename,
                content_type=content_type,
                size=size,
                thread_id=thread_id,
                transaction_id=transaction_id,
            )
        return EventActionResult(event_id=result)


def register_conversation_tools(server: FastMCP, tools: ConversationTools) -> None:
    """Register the shared conversation surface with operation hints."""
    for name in (
        "matrix_read_history",
        "matrix_get_event_context",
        "matrix_search_messages",
        "matrix_list_threads",
        "matrix_get_thread_notifications",
        "matrix_get_reactions",
        "matrix_get_read_receipts",
        "matrix_get_space_hierarchy",
        "matrix_list_space_children",
        "matrix_get_power_levels",
        "matrix_list_invitations",
        "matrix_get_unread",
        "matrix_download_media",
    ):
        server.tool(getattr(tools, name), annotations={"readOnlyHint": True})

    idempotent = {
        "matrix_set_thread_name",
        "matrix_set_thread_done",
        "matrix_set_thread_notifications",
        "matrix_mark_read",
        "matrix_pin_message",
        "matrix_unpin_message",
        "matrix_unban_user",
        "matrix_join_room",
        "matrix_leave_room",
        "matrix_move_messages",
        "matrix_set_power_level",
        "matrix_add_space_child",
    }
    nondestructive = (
        "matrix_reply",
        "matrix_react",
        "matrix_set_thread_name",
        "matrix_set_thread_done",
        "matrix_set_thread_notifications",
        "matrix_join_room",
        "matrix_create_room",
        "matrix_create_space",
        "matrix_create_dm",
        "matrix_add_space_child",
        "matrix_mark_read",
        "matrix_upload_media",
        "matrix_send_media",
        "matrix_pin_message",
        "matrix_unpin_message",
        "matrix_unban_user",
    )
    for name in nondestructive:
        server.tool(
            getattr(tools, name),
            annotations={
                "readOnlyHint": False,
                "destructiveHint": False,
                "idempotentHint": name in idempotent,
            },
        )

    for name in (
        "matrix_edit_message",
        "matrix_redact_event",
        "matrix_move_messages",
        "matrix_leave_room",
        "matrix_kick_user",
        "matrix_ban_user",
        "matrix_set_power_level",
        "matrix_remove_space_child",
    ):
        server.tool(
            getattr(tools, name),
            annotations={
                "readOnlyHint": False,
                "destructiveHint": True,
                "idempotentHint": name in idempotent,
            },
        )
