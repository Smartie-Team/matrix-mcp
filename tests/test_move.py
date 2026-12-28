"""Moving messages: nothing is lost, nothing is there twice, and nothing starts that cannot end."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import unquote

import pytest
from fastmcp import Client

from matrix_mcp.e2ee import DecryptedEvent
from matrix_mcp.matrix_client import MatrixAPIClient
from matrix_mcp.matrix_events import MatrixEvents
from matrix_mcp.matrix_http import MatrixHTTPError, MatrixNoResponseError
from matrix_mcp.matrix_move import MoveResult, move_messages
from matrix_mcp.mcp_server import create_mcp_server
from matrix_mcp.thread_marks import DONE_TYPE, NAME_TYPES, mark_content

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from matrix_mcp.matrix_client import MatrixDriver

ME, ANN, EVE = "@me:hs", "@ann:hs", "@eve:hs"
OLD, NEW, SECRET = "!old:hs", "!new:hs", "!secret:hs"
MOVED = "app.kite.moved_from"
POLL = "org.matrix.msc3381.poll.start"
KEY = {"url": "mxc://hs/file", "key": {"k": "k"}, "iv": "iv", "hashes": {"sha256": "h"}}

type Fault = Callable[[str, str], Exception | None]


class Homeserver:
    """Rooms with events, relations, redactions, and a memory for transaction IDs."""

    def __init__(self) -> None:
        self.user_id = ME
        self.events: dict[str, list[dict[str, Any]]] = {OLD: [], NEW: [], SECRET: []}
        self.levels: dict[str, dict[str, Any]] = {
            room: {"users": {ME: 50}, "users_default": 0} for room in self.events
        }
        self.joined = set(self.events)
        self.encrypted = {SECRET}
        self.names = {ANN: "Ann"}
        self.transactions: dict[tuple[str, str], str] = {}
        self.requests: list[tuple[str, str]] = []
        self.bodies: list[Any] = []
        self.count = 0
        # Asked before a request is carried out, and after: then only the answer is lost.
        self.refuse: Fault = lambda _method, _path: None
        self.lose: Fault = lambda _method, _path: None

    @contextlib.asynccontextmanager
    async def write_lock(self, *_: str) -> AsyncIterator[None]:
        yield

    def add(
        self, room: str, content: dict[str, Any], *, sender: str = ANN, kind: str = "m.room.message"
    ) -> str:
        self.count += 1
        event_id = f"$e{self.count}"
        self.events[room].append(
            {
                "type": kind,
                "event_id": event_id,
                "sender": sender,
                "origin_server_ts": 1000 + self.count,
                "content": content,
            }
        )
        return event_id

    def says(
        self, body: str, extra: dict[str, Any] | None = None, *, room: str = OLD, sender: str = ANN
    ) -> str:
        content = {"msgtype": "m.text", "body": body, **(extra or {})}
        return self.add(room, content, sender=sender)

    def replies(
        self, root: str, body: str, *, answers: str | None = None, sender: str = ANN
    ) -> str:
        """As clients send it: without a message it answers, that is only for older clients."""
        relation = {
            "rel_type": "m.thread",
            "event_id": root,
            "is_falling_back": answers is None,
            "m.in_reply_to": {"event_id": answers or root},
        }
        return self.says(body, {"m.relates_to": relation}, sender=sender)

    def get(self, room: str, event_id: str) -> dict[str, Any]:
        return next(event for event in self.events[room] if event["event_id"] == event_id)

    def redact(self, room: str, event_id: str) -> None:
        event = self.get(room, event_id)
        event["content"] = {}
        event["unsigned"] = {"redacted_because": {"type": "m.room.redaction"}}

    def alive(self, room: str) -> list[dict[str, Any]]:
        """The messages people see there."""
        kinds = {"m.room.message", "m.sticker", "m.room.encrypted", POLL}
        return [e for e in self.events[room] if e["type"] in kinds and e["content"]]

    def bodies_in(self, room: str) -> list[str]:
        return [event["content"]["body"] for event in self.alive(room)]

    def writes(self) -> list[str]:
        return [path for method, path in self.requests if method == "PUT" and "/rooms/" in path]

    async def room_is_encrypted(self, room: str) -> bool:
        return room in self.encrypted

    async def room_state(self, room: str, kind: str, key: str = "") -> dict[str, Any] | None:
        if kind == "m.room.power_levels":
            return self.levels[room]
        if kind == "m.room.member":
            if key == ME and room not in self.joined:
                return {"membership": "leave"}
            return {"membership": "join", "displayname": self.names.get(key)}
        return None

    async def json(self, method: str, path: str, **options: Any) -> dict[str, Any]:
        path = unquote(path)
        self.requests.append((method, path))
        if failure := self.refuse(method, path):
            raise failure
        answer = self.answer(method, path, options)
        if failure := self.lose(method, path):
            raise failure
        return answer

    def answer(self, method: str, path: str, options: dict[str, Any]) -> dict[str, Any]:
        if "/pushrules/" in path:
            return {"global": {"override": []}}
        room, _, rest = path.removeprefix("/_matrix/client/v3/rooms/").partition("/")
        if "/relations/" in path:
            room, _, rest = path.removeprefix("/_matrix/client/v1/rooms/").partition("/")
            return self.related(room, *rest.split("/")[1:], params=options["params"])
        if rest == "state/m.room.create":
            return {"content": {"room_version": "11"}, "sender": EVE}
        step, *parts = rest.split("/")
        if method == "PUT":
            self.bodies.append(options["body"])
            target, transaction = parts
            if (room, transaction) not in self.transactions:
                if step == "redact":
                    self.redact(room, target)
                    made = "$redaction"
                else:
                    made = self.add(room, options["body"], sender=ME, kind=target)
                self.transactions[room, transaction] = made
            return {"event_id": self.transactions[room, transaction]}
        for event in self.events[room]:
            if event["event_id"] == parts[0]:
                return {**event}
        raise http_error(404)

    def related(self, room: str, event_id: str, rel_type: str, *, params: Any) -> dict[str, Any]:
        relation = {"rel_type": rel_type, "event_id": event_id}
        found = [
            event
            for event in self.events[room]
            if event["content"].get("m.relates_to", {}).items() >= relation.items()
        ][::-1]
        start = int(params.get("from", 0))
        end = start + params["limit"]
        page: dict[str, Any] = {"chunk": found[start:end]}
        return {**page, "next_batch": str(end)} if end < len(found) else page


class Crypto:
    """ "Encryption" that can be looked into: the plaintext is in the event."""

    async def encrypt(
        self, room_id: str, event_type: str, content: dict[str, Any]
    ) -> tuple[str, dict[str, Any]]:
        assert room_id.startswith("!")
        sealed = {"ciphertext": {"type": event_type, "content": content}}
        if "m.relates_to" in content:
            sealed["m.relates_to"] = content["m.relates_to"]
        return "m.room.encrypted", sealed

    async def decrypt(self, room_id: str, raw: dict[str, Any]) -> DecryptedEvent:
        assert room_id.startswith("!")
        plain = raw["content"]["ciphertext"]
        if plain is None:
            return DecryptedEvent(raw, "missing room key")
        return DecryptedEvent({**raw, **plain})


def http_error(status: int, retry_after: float | None = None) -> MatrixHTTPError:
    msg = f"Matrix API request failed with HTTP {status}"
    return MatrixHTTPError(msg, status_code=status, retry_after=retry_after)


def fails(
    times: int, wanted: Callable[[str], bool], error: Callable[[], Exception], *, skip: int = 0
) -> Fault:
    """Fail the matching writes, `times` in a row, after letting `skip` of them through."""
    seen = 0

    def fault(method: str, path: str) -> Exception | None:
        nonlocal seen
        if method != "PUT" or not wanted(path):
            return None
        seen += 1
        return error() if skip < seen <= skip + times else None

    return fault


def sends(path: str) -> bool:
    return "/send/" in path


def redacts(path: str) -> bool:
    return "/redact/" in path


@pytest.fixture
def server() -> Homeserver:
    return Homeserver()


@pytest.fixture
def events(server: Homeserver) -> MatrixEvents:
    return MatrixEvents(cast("Any", server), crypto=Crypto())


@pytest.fixture(autouse=True)
def slept(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr("matrix_mcp.matrix_move.asyncio.sleep", sleep)
    return waits


def pairs(result: MoveResult) -> dict[str, str]:
    return {message.event_id: message.new_event_id for message in result.messages}


# -- what a copy says --------------------------------------------------------------------------


async def test_a_copy_names_its_author_and_the_original_goes(
    server: Homeserver, events: MatrixEvents
) -> None:
    one = server.says("one", {"m.mentions": {"user_ids": [EVE]}})
    two = server.says("two", sender=EVE)
    result = await move_messages(events, OLD, NEW, event_ids=[two, one])
    assert result.complete
    assert result.error is None
    assert (result.thread_id, result.not_moved, result.already_deleted) == (None, [], [])
    assert [message.event_id for message in result.messages] == [one, two], "oldest first"
    assert all(message.original_deleted for message in result.messages)
    assert server.alive(OLD) == []
    first, second = server.alive(NEW)
    assert first["content"] == {
        "msgtype": "m.text",
        "body": "one",
        "m.mentions": {},
        MOVED: {"user_id": ANN, "name": "Ann", "ts": 1001},
    }
    assert second["content"][MOVED] == {"user_id": EVE, "name": EVE, "ts": 1002}
    assert server.bodies[-1] == {"reason": "Moved"}


async def test_a_message_moved_twice_keeps_its_first_author(
    server: Homeserver, events: MatrixEvents
) -> None:
    ida = {"user_id": "@ida:hs", "name": "Ida", "ts": 5}
    moved = server.says("hi", {MOVED: ida}, sender=ME)
    forwarded = {"user_id": "@ida:hs", "name": "Ida"}
    other = server.says("fwd", {"app.kite.forwarded_from": forwarded}, sender=ME)
    server.add(
        OLD,
        {
            "body": "* fixed",
            "m.new_content": {"msgtype": "m.text", "body": "fixed"},
            "m.relates_to": {"rel_type": "m.replace", "event_id": moved},
        },
        sender=ME,
    )
    await move_messages(events, OLD, NEW, event_ids=[moved, other])
    first, second = (event["content"] for event in server.alive(NEW))
    assert (first["body"], first[MOVED]) == ("fixed", ida)
    assert second["app.kite.forwarded_from"] == forwarded


async def test_the_latest_edit_moves_and_not_someone_elses(
    server: Homeserver, events: MatrixEvents
) -> None:
    event_id = server.says("first")
    for body, sender in (("second", ANN), ("third", ANN), ("forged", EVE)):
        server.add(
            OLD,
            {
                "body": f"* {body}",
                "msgtype": "m.text",
                "m.new_content": {"msgtype": "m.text", "body": body},
                "m.relates_to": {"rel_type": "m.replace", "event_id": event_id},
            },
            sender=sender,
        )
    await move_messages(events, OLD, NEW, event_ids=[event_id])
    [copy] = server.alive(NEW)
    assert copy["content"]["body"] == "third"
    assert "m.new_content" not in copy["content"]


async def test_answers_point_at_the_moved_message_and_quotes_go(
    server: Homeserver, events: MatrixEvents
) -> None:
    question = server.says("question?")
    answer = server.says(
        "> <@ann:hs> question?\n\n> really\n\nyes",
        {
            "formatted_body": "<mx-reply><blockquote>q</blockquote></mx-reply><b>yes</b>",
            "m.relates_to": {"m.in_reply_to": {"event_id": question}},
        },
    )
    stays = server.says("stays")
    orphan = server.says(
        "> quoted\n\nmine", {"m.relates_to": {"m.in_reply_to": {"event_id": stays}}}
    )
    result = await move_messages(events, OLD, NEW, event_ids=[question, answer, orphan])
    _, moved, alone = (event["content"] for event in server.alive(NEW))
    assert moved["m.relates_to"] == {"m.in_reply_to": {"event_id": pairs(result)[question]}}
    assert (moved["body"], moved["formatted_body"]) == ("> really\n\nyes", "<b>yes</b>")
    assert "m.relates_to" not in alone, "what it answers is in another room"
    assert alone["body"] == "> quoted\n\nmine", "a quote of one's own stays"


# -- places --------------------------------------------------------------------------------------


async def test_messages_move_into_a_thread_and_back_to_main(
    server: Homeserver, events: MatrixEvents
) -> None:
    start = server.says("start")
    stays = server.says("stays")
    loose = server.says("loose", {"m.relates_to": {"m.in_reply_to": {"event_id": stays}}})
    result = await move_messages(events, OLD, OLD, event_ids=[loose], target_thread=start)
    assert result.thread_id == start
    copy = server.get(OLD, pairs(result)[loose])
    assert copy["content"]["m.relates_to"] == {
        "rel_type": "m.thread",
        "event_id": start,
        "is_falling_back": False,
        "m.in_reply_to": {"event_id": stays},
    }
    back = await move_messages(events, OLD, OLD, event_ids=[copy["event_id"]])
    again = server.get(OLD, pairs(back)[copy["event_id"]])
    assert again["content"]["m.relates_to"] == {"m.in_reply_to": {"event_id": stays}}
    assert again["content"][MOVED]["ts"] == 1003, "still when the original was written"
    assert server.bodies_in(OLD) == ["start", "stays", "loose"]


@pytest.mark.parametrize("by_event", [False, True])
async def test_a_thread_moves_with_its_replies_name_and_mark(
    server: Homeserver, events: MatrixEvents, *, by_event: bool
) -> None:
    root = server.says("root")
    first = server.replies(root, "first")
    second = server.replies(root, "second", answers=first, sender=EVE)
    reaction = {"rel_type": "m.annotation", "event_id": root, "key": "👍"}
    server.add(OLD, {"m.relates_to": reaction}, kind="m.reaction")
    server.add(OLD, mark_content(NAME_TYPES[0], root, {"name": "Trip"}), kind=NAME_TYPES[0])
    server.add(OLD, mark_content(DONE_TYPE, root, {"done": True}), kind=DONE_TYPE)
    # A reply that is listed too comes along once.
    what: Any = {"event_ids": [second, root]} if by_event else {"thread_id": root}
    result = await move_messages(events, OLD, NEW, **what)
    assert result.complete
    assert [message.event_id for message in result.messages] == [root, first, second]
    assert server.alive(OLD) == []
    new = pairs(result)
    assert result.thread_id == (None if by_event else new[root])
    assert "m.relates_to" not in server.get(NEW, new[root])["content"]
    thread = {"rel_type": "m.thread", "event_id": new[root], "is_falling_back": False}
    assert server.get(NEW, new[first])["content"]["m.relates_to"] == thread
    assert server.get(NEW, new[second])["content"]["m.relates_to"] == {
        **thread,
        "m.in_reply_to": {"event_id": new[first]},
    }
    marks = await events.thread_marks(NEW, new[root], starter=ME)
    assert marks is not None
    assert marks.name == "Trip"
    assert marks.done is not None
    assert not [event for event in server.events[NEW] if event["type"] == "m.reaction"]


async def test_a_thread_moved_into_another_joins_it(
    server: Homeserver, events: MatrixEvents
) -> None:
    root = server.says("root")
    server.replies(root, "reply")
    server.add(OLD, mark_content(NAME_TYPES[0], root, {"name": "Trip"}), kind=NAME_TYPES[0])
    there = server.says("there", room=NEW)
    result = await move_messages(events, OLD, NEW, thread_id=root, target_thread=there)
    assert result.thread_id == there
    copies = [server.get(NEW, new)["content"] for new in pairs(result).values()]
    assert [copy["m.relates_to"]["event_id"] for copy in copies] == [there, there]
    assert not [e for e in server.events[NEW] if e["type"] in NAME_TYPES], "it has its own name"


async def test_two_threads_that_join_another_are_mixed_by_time(
    server: Homeserver, events: MatrixEvents
) -> None:
    first, second = server.says("1"), server.says("2")
    server.replies(first, "3")
    server.replies(second, "4")
    server.replies(first, "5")
    there = server.says("there", room=NEW)
    await move_messages(events, OLD, NEW, event_ids=[second, first], target_thread=there)
    assert server.bodies_in(NEW) == ["there", "1", "2", "3", "4", "5"]


async def test_a_long_thread_is_read_to_its_end_in_the_servers_order(
    server: Homeserver, events: MatrixEvents
) -> None:
    root = server.says("root")
    for number in range(120):
        reply = server.replies(root, str(number))
    server.get(OLD, reply)["origin_server_ts"] = 1  # A clock that is wrong.
    result = await move_messages(events, OLD, NEW, thread_id=root)
    assert result.complete
    assert server.bodies_in(NEW) == ["root", *map(str, range(120))]


# -- encryption and media --------------------------------------------------------------------------


async def test_encrypted_rooms_and_files_keep_their_keys(
    server: Homeserver, events: MatrixEvents
) -> None:
    file = {"msgtype": "m.image", "body": "cat.png", "file": KEY, "info": {"w": 5}}
    sealed = {"ciphertext": {"type": "m.room.message", "content": file}}
    root = server.add(SECRET, sealed, kind="m.room.encrypted")
    relation = {"rel_type": "m.thread", "event_id": root}
    sticker = {"body": "wave", "url": "mxc://hs/wave", "info": {}, "m.relates_to": relation}
    server.add(
        SECRET,
        {"ciphertext": {"type": "m.sticker", "content": sticker}, "m.relates_to": relation},
        kind="m.room.encrypted",
    )
    server.encrypted.add(NEW)
    result = await move_messages(events, SECRET, NEW, thread_id=root)
    assert result.complete
    assert {event["type"] for event in server.alive(NEW)} == {"m.room.encrypted"}
    image, wave = (event["content"]["ciphertext"] for event in server.alive(NEW))
    assert image["content"] == {
        **file,
        "m.mentions": {},
        MOVED: {"user_id": ANN, "name": "Ann", "ts": 1001},
    }
    assert (wave["type"], wave["content"]["url"]) == ("m.sticker", "mxc://hs/wave")
    assert wave["content"]["m.relates_to"]["event_id"] == pairs(result)[root]


async def test_encrypted_messages_enter_a_plain_room_only_when_asked(
    server: Homeserver, events: MatrixEvents
) -> None:
    plain = {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "secret"}}
    event_id = server.add(SECRET, {"ciphertext": plain}, kind="m.room.encrypted")
    with pytest.raises(ValueError, match="allow_unencrypted"):
        await move_messages(events, SECRET, NEW, event_ids=[event_id])
    assert server.writes() == []
    await move_messages(events, SECRET, NEW, event_ids=[event_id], allow_unencrypted=True)
    assert server.bodies_in(NEW) == ["secret"]


async def test_what_cannot_be_read_is_not_moved(server: Homeserver, events: MatrixEvents) -> None:
    sealed = server.add(SECRET, {"ciphertext": None}, kind="m.room.encrypted")
    plain = {"type": "m.room.message", "content": {"msgtype": "m.text", "body": "old"}}
    edited = server.add(SECRET, {"ciphertext": plain}, kind="m.room.encrypted")
    relation = {"rel_type": "m.replace", "event_id": edited}
    server.add(SECRET, {"ciphertext": None, "m.relates_to": relation}, kind="m.room.encrypted")
    for event_id in (sealed, edited):
        with pytest.raises(ValueError, match="cannot be decrypted"):
            await move_messages(events, SECRET, SECRET, event_ids=[event_id], target_thread=None)
    without_keys = MatrixEvents(cast("Any", server))
    with pytest.raises(ValueError, match="not supported in this mode"):
        await move_messages(without_keys, OLD, SECRET, event_ids=[server.says("hi")])
    assert server.writes() == []


# -- refused before anything is sent -----------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "content", "why"),
    [
        (POLL, {"body": "?"}, "votes"),
        ("m.poll.start", {"body": "?"}, "votes"),
        ("org.matrix.msc3672.beacon_info", {"live": True}, "updates"),
        ("m.beacon", {"body": "."}, "updates"),
        ("m.call.invite", {"call_id": "1"}, "not a message"),
        ("m.room.message", {"msgtype": "m.key.verification.request", "body": "."}, "ordinary"),
    ],
)
@pytest.mark.parametrize("in_thread", [False, True])
async def test_polls_and_live_locations_are_refused_as_a_whole(  # noqa: PLR0913
    server: Homeserver, events: MatrixEvents, kind: str, content: Any, why: str, *, in_thread: bool
) -> None:
    root = server.says("root")
    relation = {"m.relates_to": {"rel_type": "m.thread", "event_id": root}} if in_thread else {}
    bad = server.add(OLD, {**content, **relation}, kind=kind)
    with pytest.raises(ValueError, match=why):
        await move_messages(events, OLD, NEW, event_ids=[root] if in_thread else [root, bad])
    assert server.writes() == []


async def test_without_the_right_to_delete_nothing_is_copied(
    server: Homeserver, events: MatrixEvents
) -> None:
    server.levels[OLD]["users"] = {ME: 49}
    mine = server.says("mine", sender=ME)
    server.replies(mine, "theirs")
    with pytest.raises(ValueError, match=r"No permission to delete 1 .*\$e2\)"):
        await move_messages(events, OLD, NEW, thread_id=mine)
    server.levels[OLD]["events"] = {"m.room.redaction": 60}
    alone = server.says("alone", sender=ME)
    with pytest.raises(ValueError, match="No permission to delete"):
        await move_messages(events, OLD, NEW, event_ids=[alone])
    assert server.writes() == []
    server.levels[OLD]["events"] = {}
    assert (await move_messages(events, OLD, NEW, event_ids=[alone])).complete, "one's own"


async def test_without_the_right_to_write_there_nothing_is_copied(
    server: Homeserver, events: MatrixEvents
) -> None:
    event_id = server.says("hi")
    server.levels[NEW]["events_default"] = 60
    with pytest.raises(ValueError, match="No permission to write"):
        await move_messages(events, OLD, NEW, event_ids=[event_id])
    server.joined.discard(NEW)
    with pytest.raises(ValueError, match="not in !new:hs"):
        await move_messages(events, OLD, NEW, event_ids=[event_id])
    assert server.writes() == []


async def test_places_that_make_no_sense_are_refused(
    server: Homeserver, events: MatrixEvents
) -> None:
    root = server.says("root")
    reply = server.replies(root, "reply")

    async def refused(why: str, room: str = OLD, **what: Any) -> None:
        with pytest.raises(ValueError, match=why):
            await move_messages(events, OLD, room, **what)

    await refused("Already in that place", event_ids=[root])
    await refused("Already in that place", event_ids=[reply], target_thread=root)
    await refused("the thread that starts from it", event_ids=[root], target_thread=root)
    await refused("is a reply in a thread", room=NEW, thread_id=reply)
    await refused("is a reply in a thread", event_ids=[root], target_thread=reply)
    await refused("exactly one", room=NEW)
    await refused("exactly one", room=NEW, event_ids=[root], thread_id=root)
    await refused("between 1 and 200", room=NEW, event_ids=[])
    for number in range(200):
        server.replies(root, str(number))
    await refused("more than 200", room=NEW, thread_id=root)
    assert server.writes() == []


# -- when something goes wrong halfway ---------------------------------------------------------


@pytest.mark.parametrize("lost", ["refused", "missing"])
async def test_an_original_stays_when_its_copy_did_not_arrive(
    server: Homeserver, events: MatrixEvents, monkeypatch: pytest.MonkeyPatch, lost: str
) -> None:
    ids = [server.says(body) for body in ("one", "two", "three")]
    if lost == "refused":
        server.refuse = fails(1, sends, lambda: http_error(403), skip=1)
    else:  # The server says it took the second message, but does not have it.
        add = server.add

        def forgets(room: str, content: dict[str, Any], **options: Any) -> str:
            event_id = add(room, content, **options)
            if content["body"] == "two":
                server.events[room].pop()
            return event_id

        monkeypatch.setattr(server, "add", forgets)
    result = await move_messages(events, OLD, NEW, event_ids=ids)
    assert not result.complete
    assert result.error is not None
    assert [message.event_id for message in result.messages] == ids[:1]
    assert result.messages[0].original_deleted
    assert result.not_moved == ids[1:]
    assert server.bodies_in(OLD) == ["two", "three"]
    assert server.bodies_in(NEW) == ["one"]


async def test_a_copy_whose_original_could_not_be_deleted_is_told(
    server: Homeserver, events: MatrixEvents
) -> None:
    ids = [server.says(body) for body in ("one", "two")]
    server.refuse = fails(1, redacts, lambda: http_error(403))
    result = await move_messages(events, OLD, NEW, event_ids=ids)
    assert not result.complete
    assert [message.original_deleted for message in result.messages] == [False]
    assert result.not_moved == ids[1:]
    assert (await move_messages(events, OLD, NEW, event_ids=ids)).complete
    assert server.bodies_in(NEW) == ["one", "two"]
    assert server.alive(OLD) == []


@pytest.mark.parametrize("error", [MatrixNoResponseError("lost"), http_error(502)])
@pytest.mark.parametrize("wanted", [sends, redacts])
async def test_a_lost_answer_does_not_make_a_second_copy(
    server: Homeserver, events: MatrixEvents, error: Exception, wanted: Callable[[str], bool]
) -> None:
    ids = [server.says(body) for body in ("one", "two")]
    server.lose = fails(2, wanted, lambda: error)
    result = await move_messages(events, OLD, NEW, event_ids=ids)
    assert result.complete
    assert server.bodies_in(NEW) == ["one", "two"]
    assert server.alive(OLD) == []


async def test_a_rate_limit_is_waited_out(
    server: Homeserver, events: MatrixEvents, slept: list[float]
) -> None:
    ids = [server.says(body) for body in ("one", "two")]
    server.refuse = fails(3, sends, lambda: http_error(429, 12.5), skip=1)
    assert (await move_messages(events, OLD, NEW, event_ids=ids)).complete
    assert slept == [12.5] * 3
    assert server.bodies_in(NEW) == ["one", "two"]
    # Always the same request, so the server can tell.
    assert len(set(server.writes())) == 4


async def test_a_rate_limit_without_end_stops_the_move(
    server: Homeserver, events: MatrixEvents, slept: list[float]
) -> None:
    ids = [server.says(body) for body in ("one", "two")]
    server.refuse = fails(1000, sends, lambda: http_error(429, 900), skip=1)
    result = await move_messages(events, OLD, NEW, event_ids=ids)
    assert not result.complete
    assert result.not_moved == ids[1:]
    assert slept == [30.0] * 8
    assert server.bodies_in(OLD) == ["two"]


@pytest.mark.parametrize("answered", [False, True], ids=["not carried out", "answer lost"])
async def test_a_thread_can_be_continued_after_every_possible_stop(
    server: Homeserver, events: MatrixEvents, *, answered: bool
) -> None:
    """Cut the move off at each of its writes in turn, as a killed process does."""

    class Killed(BaseException):
        pass

    for stop in range(1, 50):
        server.__init__()  # type: ignore[misc]
        root = server.says("root")
        for body in ("a", "b"):
            server.replies(root, body)
        server.add(OLD, mark_content(NAME_TYPES[0], root, {"name": "Trip"}), kind=NAME_TYPES[0])
        server.add(OLD, mark_content(DONE_TYPE, root, {"done": True}), kind=DONE_TYPE)
        fault = fails(1, lambda _path: True, cast("Any", Killed), skip=stop - 1)
        if answered:
            server.lose = fault
        else:
            server.refuse = fault
        try:
            await move_messages(events, OLD, NEW, thread_id=root)
        except Killed:
            pass
        else:
            break  # It has no more writes than that.
        if server.alive(OLD):
            assert (await move_messages(events, OLD, NEW, thread_id=root)).complete
        else:
            with pytest.raises(ValueError, match="moved by an earlier call"):
                await move_messages(events, OLD, NEW, thread_id=root)
        assert server.alive(OLD) == [], stop
        assert server.bodies_in(NEW) == ["root", "a", "b"], stop
        new_root, *replies = server.alive(NEW)
        assert {reply["content"]["m.relates_to"]["event_id"] for reply in replies} == {
            new_root["event_id"]
        }
        marks = await events.thread_marks(NEW, new_root["event_id"], starter=ME)
        assert marks is not None
        assert (marks.name, marks.done is not None) == ("Trip", True), stop
    assert stop > 7, "three copies, three deletions and two marks were cut off"


async def test_an_earlier_copy_that_was_deleted_does_not_count(
    server: Homeserver, events: MatrixEvents
) -> None:
    event_id = server.says("precious")
    server.refuse = fails(1, redacts, lambda: http_error(403))
    [copy] = (await move_messages(events, OLD, NEW, event_ids=[event_id])).messages
    server.redact(NEW, copy.new_event_id)
    result = await move_messages(events, OLD, NEW, event_ids=[event_id])
    assert result.complete
    assert result.messages[0].new_event_id != copy.new_event_id
    assert server.bodies_in(NEW) == ["precious"]


async def test_an_edit_between_two_tries_is_not_lost(
    server: Homeserver, events: MatrixEvents
) -> None:
    event_id = server.says("before")
    server.refuse = fails(1, redacts, lambda: http_error(403))
    await move_messages(events, OLD, NEW, event_ids=[event_id])
    new_content = {"msgtype": "m.text", "body": "after"}
    relation = {"rel_type": "m.replace", "event_id": event_id}
    server.says("* after", {"m.new_content": new_content, "m.relates_to": relation})
    await move_messages(events, OLD, NEW, event_ids=[event_id])
    assert server.bodies_in(NEW)[-1] == "after"


async def test_what_an_earlier_call_moved_is_passed_over(
    server: Homeserver, events: MatrixEvents
) -> None:
    ids = [server.says(body) for body in ("one", "two")]
    server.refuse = fails(1, sends, lambda: http_error(403), skip=1)
    await move_messages(events, OLD, NEW, event_ids=ids)
    result = await move_messages(events, OLD, NEW, event_ids=ids)
    assert result.complete
    assert result.already_deleted == ids[:1]
    assert server.bodies_in(NEW) == ["one", "two"]
    with pytest.raises(ValueError, match="Nothing to move"):
        await move_messages(events, OLD, NEW, event_ids=ids)


async def test_a_name_that_may_not_be_set_there_does_not_stop_the_move(
    server: Homeserver, events: MatrixEvents
) -> None:
    root = server.says("root")
    server.add(OLD, mark_content(NAME_TYPES[0], root, {"name": "Trip"}), kind=NAME_TYPES[0])
    server.refuse = fails(1, lambda path: NAME_TYPES[0] in path, lambda: http_error(403))
    result = await move_messages(events, OLD, NEW, thread_id=root)
    assert result.complete
    assert result.notes == ["No permission in the new room to set the thread's name 'Trip'"]
    assert server.alive(OLD) == []


# -- the tool ----------------------------------------------------------------------------------


async def test_the_tool_moves_and_reports(server: Homeserver, events: MatrixEvents) -> None:
    event_id = server.says("hi")
    driver = type("Driver", (), {"events": events})()

    def factory() -> MatrixAPIClient:
        return MatrixAPIClient(driver=cast("MatrixDriver", driver))

    async with Client(create_mcp_server(factory)) as client:
        [tool] = [t for t in await client.list_tools() if t.name == "matrix_move_messages"]
        assert tool.annotations is not None
        assert tool.annotations.destructiveHint is True
        result = await client.call_tool(
            "matrix_move_messages", {"room_id": OLD, "to_room_id": NEW, "event_ids": [event_id]}
        )
        assert result.structured_content is not None
        assert result.structured_content["complete"] is True
        assert result.structured_content["thread_id"] is None
        there = result.structured_content["messages"][0]["new_event_id"]
        start = server.says("start", room=NEW)
        arguments = {"room_id": NEW, "to_room_id": NEW, "event_ids": [there]}
        moved = await client.call_tool("matrix_move_messages", {**arguments, "to_thread_id": start})
    assert moved.structured_content is not None
    assert moved.structured_content["thread_id"] == start
    assert server.bodies_in(NEW) == ["start", "hi"]
