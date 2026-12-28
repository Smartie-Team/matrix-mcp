"""What the Kite client adds to messages: who a moved or forwarded message is from, when each word
of a voice message was said, and round video.

The formats are described in Kite's docs/MATRIX.md. All of them are fields inside an ordinary
message, so whoever sends the message writes them: nothing here is verified, and nothing here may
decide who is allowed to do something.
"""

from __future__ import annotations

import json
import math
import re
from typing import Any, Literal, cast

from pydantic import BaseModel, ConfigDict, Field

MOVED = "app.kite.moved_from"
FORWARDED = "app.kite.forwarded_from"
TRANSCRIPT = "app.kite.transcript"
ROUND_VIDEO = "app.kite.round_video"
VOICE_KEYS = ("org.matrix.msc3245.voice", "m.voice")

# Kite leaves the times out from this length of their JSON on (counted as JavaScript does).
MAX_WORDS_JSON = 20_000
MAX_WORDS = 5000
_MAX_CLAIM = 255  # The longest a Matrix user ID can be; names are cut to it too.
_WORD_PARTS = 3
_CONTROL = re.compile(r"[\x00-\x1f\x7f\u2028\u2029]+")

# The text, its start and its end in milliseconds; a fourth value 1: no space goes before it.
type Word = list[str | int]


class ClaimedAuthor(BaseModel):
    """Who a message is said to be from, by the person who moved or forwarded it."""

    model_config = ConfigDict(frozen=True)

    user_id: str | None = None
    name: str | None = None
    timestamp_ms: int | None = Field(
        default=None, description="When the original was sent, by the same claim."
    )
    verified: Literal[False] = Field(
        default=False,
        description=(
            "Always false: the event's sender wrote this into the message, and nobody can check "
            "it. The sender field is who really sent this event."
        ),
    )


class Transcript(BaseModel):
    """The words of a voice message, as its sender's client heard them."""

    model_config = ConfigDict(frozen=True)

    text: str
    word_count: int
    # Up to 20 KB for one message, so a page of messages goes without.
    words: list[Word] = Field(default_factory=list, exclude=True, repr=False)
    words_ms: list[Word] | None = Field(
        default=None,
        description=(
            "Each word with its start and end in milliseconds; a fourth value 1 means no space "
            "before it. Only matrix_get_event_context gives them, for the requested event."
        ),
    )


def as_dict(value: object) -> dict[str, Any]:
    """A JSON object from an event, or an empty one for anything else."""
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def _claim(value: object) -> str | None:
    """On one line and of bounded length: it is shown next to names that are real."""
    if not isinstance(value, str):
        return None
    return _CONTROL.sub(" ", value).strip()[:_MAX_CLAIM] or None


def _integer(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def moved_from(content: dict[str, Any]) -> ClaimedAuthor | None:
    """Kite counts it only with both a user ID and a time."""
    field = as_dict(content.get(MOVED))
    user_id, timestamp = _claim(field.get("user_id")), _integer(field.get("ts"))
    if user_id is None or timestamp is None:
        return None
    return ClaimedAuthor(
        user_id=user_id, name=_claim(field.get("name")) or user_id, timestamp_ms=timestamp
    )


def forwarded_from(content: dict[str, Any]) -> ClaimedAuthor | None:
    field = content.get(FORWARDED)
    if not isinstance(field, dict):
        return None
    return ClaimedAuthor(user_id=_claim(field.get("user_id")), name=_claim(field.get("name")))


def is_voice(content: dict[str, Any]) -> bool:
    return any(key in content for key in VOICE_KEYS)


def is_round_video(content: dict[str, Any]) -> bool:
    return content.get("msgtype") == "m.video" and content.get(ROUND_VIDEO) is True


def caption_of(content: dict[str, Any]) -> str | None:
    """Media captions share `body` with the file name; only a distinct `filename` makes it one."""
    body, filename = content.get("body"), content.get("filename")
    return body if isinstance(body, str) and body and filename and filename != body else None


def words_to_text(words: list[Word]) -> str:
    return "".join(
        ("" if index == 0 or (len(word) > _WORD_PARTS and word[3]) else " ") + str(word[0])
        for index, word in enumerate(words)
    ).strip()


def transcript_of(content: dict[str, Any]) -> Transcript | None:
    """The words of a voice message. They count only while they add up to its caption, so what is
    read is always the text itself, also after an edit."""
    raw = as_dict(content.get(TRANSCRIPT)).get("words_ms")
    text = caption_of(content)
    if text is None or not is_voice(content) or not isinstance(raw, list) or len(raw) > MAX_WORDS:
        return None
    try:
        words = compact_words(raw)
    except ValueError:
        return None
    if words_to_text(words) != text:
        return None
    return Transcript(text=text, word_count=len(words), words=words)


def _is_time(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def compact_words(raw: list[Any]) -> list[Word]:
    """Words the way Kite sends them; ValueError for anything that is not one."""
    words: list[Word] = []
    for item in raw:
        if (
            not isinstance(item, list | tuple)
            or len(item) < _WORD_PARTS
            or not isinstance(item[0], str)
            or not all(_is_time(time) for time in item[1:3])
        ):
            msg = "each of words_ms must be [text, start_ms, end_ms] or [text, start_ms, end_ms, 1]"
            raise ValueError(msg)
        # Whole milliseconds: Matrix allows no fractions, and servers turn such a message away.
        word: Word = [item[0], round(item[1]), round(item[2])]
        words.append([*word, 1] if len(item) > _WORD_PARTS and item[3] else word)
    return words


def times_left_out(words: list[Word], text: str) -> str | None:
    """Why the times cannot go with the text, or None if they can: they have to match it, and must
    not take too much of the 64 KB a message can have."""
    if words_to_text(words) != text:
        return "the words do not add up to the text"
    encoded = json.dumps(words, ensure_ascii=False, separators=(",", ":"))
    if len(encoded.encode("utf-16-le", "surrogatepass")) // 2 >= MAX_WORDS_JSON:
        return "they would take more than 20 KB"
    return None
