"""Moving a thread between real rooms, stopped halfway and continued.

Opt in like tests/test_e2ee_live.py. A homeserver that limits the rate of messages tests more.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest
from fastmcp import Client
from nio import DownloadResponse, JoinResponse, RoomSendResponse
from nio.crypto.attachments import decrypt_attachment

from matrix_mcp.config import MatrixMCPConfig
from matrix_mcp.matrix_client import MatrixAPIClient
from matrix_mcp.matrix_events import MatrixEvents
from matrix_mcp.matrix_move import move_messages
from matrix_mcp.mcp_server import create_mcp_server
from tests.test_e2ee_live import (
    HOMESERVER,
    REGISTRATION_TOKEN,
    SECRET_FILE,
    other_client,
    register,
    timeline,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.skipif(
    not HOMESERVER or not REGISTRATION_TOKEN,
    reason="set MATRIX_MCP_LIVE_HOMESERVER and MATRIX_MCP_LIVE_REGISTRATION_TOKEN",
)


class KilledError(BaseException):
    """Not an error a move could report."""


@pytest.mark.parametrize("encrypted", [False, True], ids=["plain", "encrypted"])
@pytest.mark.parametrize("step", ["send", "delete"])
async def test_a_thread_moves_once_even_when_cut_off(  # noqa: PLR0915 - One story.
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str, *, encrypted: bool
) -> None:
    suffix = uuid4().hex[:8]
    me, alice = await register(f"me{suffix}"), await register(f"alice{suffix}")
    config = MatrixMCPConfig(homeserver=HOMESERVER, **cast("Any", me))
    app = await other_client(alice, tmp_path / "app")
    recording = tmp_path / "notes.txt"
    recording.write_bytes(SECRET_FILE)

    async with Client(create_mcp_server(lambda: MatrixAPIClient(config))) as tools:

        async def call(tool: str, **arguments: Any) -> Any:
            result = await tools.call_tool(tool, arguments)
            structured = cast("dict[str, Any]", result.structured_content)
            return structured.get("result", structured)

        try:
            await call("matrix_list_rooms")
            rooms = []
            for _ in range(2):
                created = await call(
                    "matrix_create_room", encrypted=encrypted, invite=[app.user_id]
                )
                assert isinstance(await app.join(created["room_id"]), JoinResponse)
                rooms.append(created["room_id"])
            old, new = rooms
            await call("matrix_send_message", room_id=old, body="hello")
            await app.sync(timeout=0, full_state=True)
            sent = await app.room_send(
                old, "m.room.message", {"msgtype": "m.text", "body": "Trains?"},
                ignore_unverified_devices=True,
            )  # fmt: skip
            assert isinstance(sent, RoomSendResponse), sent
            root = sent.event_id
            await call("matrix_send_message", room_id=old, thread_id=root, body="wrong")
            replies = await call("matrix_read_thread", room_id=old, thread_id=root)
            await call(
                "matrix_edit_message", room_id=old, event_id=replies[1]["event_id"], body="right"
            )
            await call("matrix_send_message", room_id=old, thread_id=root, file_path=str(recording))
            await call("matrix_set_thread_name", room_id=old, thread_id=root, name="Trip")
            await call("matrix_set_thread_done", room_id=old, thread_id=root)

            # The second copy, or deletion, is carried out, and then the process is gone.
            original = getattr(MatrixEvents, step)
            done = 0

            async def cut_off(*args: Any, **options: Any) -> str:
                nonlocal done
                event_id = await original(*args, **options)
                done += 1
                if done == 2:
                    raise KilledError
                return cast("str", event_id)

            client = MatrixAPIClient(config)
            with monkeypatch.context() as patch:
                patch.setattr(MatrixEvents, step, cut_off)
                with pytest.raises(KilledError):
                    await move_messages(client.events, old, new, thread_id=root)
            await client.aclose()
            move = {"room_id": old, "thread_id": root, "to_room_id": new}
            result = await call("matrix_move_messages", **move)
            assert result["complete"] is True, result["error"]
            assert result["notes"] == []

            moved = await call("matrix_read_thread", room_id=new, thread_id=result["thread_id"])
            assert [event["body"] for event in moved] == ["Trains?", "right", "notes.txt"]
            assert moved[0]["moved_from"]["user_id"] == alice["user_id"]
            assert moved[1]["moved_from"]["user_id"] == me["user_id"]
            assert moved[0]["thread_marks"]["name"] == "Trip"
            assert moved[0]["thread_marks"]["done"] is not None
            assert all(event["encrypted"] is encrypted for event in moved)
            recent = await call("matrix_read_room_recent", room_id=new)
            assert len(recent) == 3, "nothing is there twice"
            left = await call("matrix_read_room_recent", room_id=old)
            assert [e["body"] for e in left if e["body"]] == ["hello"]

            # The other person can read the copies, and open the file.
            events = [e for e in await timeline(app, new) if getattr(e, "body", None)]
            assert [event.body for event in events] == ["Trains?", "right", "notes.txt"]
            download = await app.download(mxc=moved[2]["media"]["url"])
            assert isinstance(download, DownloadResponse)
            data = download.body
            if encrypted:
                content = events[2].source["content"]["file"]
                data = decrypt_attachment(
                    data, content["key"]["k"], content["hashes"]["sha256"], content["iv"]
                )
            assert data == SECRET_FILE
        finally:
            await app.close()
