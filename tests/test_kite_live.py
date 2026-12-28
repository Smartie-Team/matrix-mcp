"""What Kite adds to Matrix, against a real homeserver, in a plain and in an encrypted room.

Opt in like tests/test_e2ee_live.py. A second client sends what Kite sends; the tools read it, mark
the thread, and set what it notifies about.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import httpx
import pytest
from fastmcp import Client
from nio import JoinResponse, RoomSendResponse

from matrix_mcp import push_rules
from matrix_mcp.config import MatrixMCPConfig
from matrix_mcp.matrix_client import MatrixAPIClient
from matrix_mcp.mcp_server import create_mcp_server
from tests.test_e2ee_live import HOMESERVER, REGISTRATION_TOKEN, other_client, register

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.skipif(
    not HOMESERVER or not REGISTRATION_TOKEN,
    reason="set MATRIX_MCP_LIVE_HOMESERVER and MATRIX_MCP_LIVE_REGISTRATION_TOKEN",
)

WORDS = [["Running", 123, 610], ["late", 700, 1005], ["!", 1005, 1100, 1]]
IDA = {"user_id": "@ida:example.org", "name": "Ida", "ts": 1_766_830_000_000}


@pytest.mark.parametrize("encrypted", [False, True], ids=["plain", "encrypted"])
async def test_kite_marks_messages_and_rules(tmp_path: Path, *, encrypted: bool) -> None:  # noqa: PLR0915 - One story.
    suffix = uuid4().hex[:8]
    me, alice = await register(f"me{suffix}"), await register(f"alice{suffix}")
    config = MatrixMCPConfig(homeserver=HOMESERVER, **cast("Any", me))
    app = await other_client(alice, tmp_path / "app")
    server = create_mcp_server(lambda: MatrixAPIClient(config))

    async with (
        Client(server) as tools,
        httpx.AsyncClient(
            base_url=HOMESERVER, headers={"Authorization": f"Bearer {me['access_token']}"}
        ) as http,
    ):

        async def call(tool: str, **arguments: Any) -> Any:
            result = await tools.call_tool(tool, arguments)
            structured = cast("dict[str, Any]", result.structured_content)
            return structured.get("result", structured)

        async def overrides() -> list[dict[str, Any]]:
            response = await http.get("/_matrix/client/v3/pushrules/")
            return cast("list[dict[str, Any]]", response.json()["global"]["override"])

        async def sends(kind: str, content: dict[str, Any]) -> str:
            sent = await app.room_send(room, kind, content, ignore_unverified_devices=True)
            assert isinstance(sent, RoomSendResponse), sent
            return cast("str", sent.event_id)

        try:
            # So that this device has keys before anything is sent to it.
            await call("matrix_list_rooms")
            created = await call("matrix_create_room", encrypted=encrypted, invite=[app.user_id])
            room = created["room_id"]
            assert isinstance(await app.join(room), JoinResponse)
            await call("matrix_send_message", room_id=room, body="hello")
            await app.sync(timeout=0, full_state=True)
            root = await sends(
                "m.room.message",
                {"msgtype": "m.text", "body": "Trains?", "app.kite.moved_from": IDA},
            )
            await sends(
                "m.room.message",
                {
                    "msgtype": "m.text",
                    "body": "yes",
                    "m.relates_to": {"rel_type": "m.thread", "event_id": root},
                },
            )
            for kind, fields in (
                ("moe.crafty.matrix.thread_name", {"name": "Trip"}),
                ("app.kite.thread_done", {"done": True}),
            ):
                relation = {"rel_type": kind, "event_id": root}
                await sends(kind, {**fields, "m.relates_to": relation})

            [thread] = (await call("matrix_list_threads", room_id=room))["threads"]
            assert thread["marks"]["name"] == "Trip"
            assert thread["marks"]["done"]["by"] == alice["user_id"]
            first, *_ = await call("matrix_read_thread", room_id=room, thread_id=root)
            assert first["thread_marks"] == thread["marks"]
            assert first["sender"] == alice["user_id"]
            assert first["encrypted"] is encrypted
            assert first["moved_from"]["user_id"] == IDA["user_id"]
            assert first["moved_from"]["verified"] is False

            # The room is ours, so we may name what Alice started.
            target = {"room_id": room, "thread_id": root}
            await call("matrix_set_thread_name", **target, name="Train to Lviv")
            await call("matrix_set_thread_done", **target, done=False)
            [thread] = (await call("matrix_list_threads", room_id=room))["threads"]
            assert thread["marks"] == {"name": "Train to Lviv", "done": None}
            await call("matrix_set_thread_name", **target, name="")
            [thread] = (await call("matrix_list_threads", room_id=room))["threads"]
            assert thread["marks"]["name"] is None
            recent = await call("matrix_read_room_recent", room_id=room)
            assert {e["type"] for e in recent} == {"m.room.message"}, "marks are no messages"
            quiet = [r for r in await overrides() if r["rule_id"].startswith("app.kite.quiet.")]
            assert len(quiet) == 3

            for mode in ("mentions", "all", "off", "default"):
                assert await call("matrix_set_thread_notifications", **target, mode=mode) == {
                    "thread_id": root,
                    "mode": mode,
                }
                assert (await call("matrix_get_thread_notifications", **target))["mode"] == mode
                ours = [r["rule_id"] for r in await overrides() if root in r["rule_id"]]
                expected = push_rules.thread_rules(root, cast("Any", mode), me["user_id"])
                assert ours == [rule_id for rule_id, *_ in expected][::-1], "in this order"

            recording = tmp_path / "voice.ogg"
            recording.write_bytes(b"OggS not really")
            spoken = await call(
                "matrix_send_message",
                room_id=room,
                file_path=str(recording),
                voice=True,
                body="Running late!",
                words_ms=WORDS,
            )
            context = await call(
                "matrix_get_event_context", room_id=room, event_id=spoken["event_id"]
            )
            assert context["event"]["body"] == "Running late!"
            assert context["event"]["media"]["transcript"]["words_ms"] == WORDS
            assert context["event"]["media"]["encrypted"] is encrypted
        finally:
            await app.close()
