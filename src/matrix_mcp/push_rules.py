"""The account's push rules, and what a single thread notifies about.

A thread's rules are Kite's (docs/MATRIX.md there, "Notifications for one thread"): override rules
named `app.kite.thread.<root event id>` that match the thread relation, which is readable in
encrypted rooms too. The server applies them for every device of the account.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import quote

from matrix_mcp.matrix_http import quote_matrix_id

if TYPE_CHECKING:
    from matrix_mcp.matrix_http import MatrixHTTP

type ThreadMode = Literal["default", "all", "mentions", "off"]

THREAD_PREFIX = "app.kite.thread."
_OVERRIDE = "/_matrix/client/v3/pushrules/global/override/"
_ROOT_KEY = r"content.m\.relates_to.event_id"
_NOTIFY: list[Any] = ["notify", {"set_tweak": "sound", "value": "default"}]
_MENTION: list[Any] = [*_NOTIFY, {"set_tweak": "highlight"}]


async def override_rules(http: MatrixHTTP) -> list[dict[str, Any]]:
    response = await http.json("GET", "/_matrix/client/v3/pushrules/")
    scope = response.get("global")
    rules = scope.get("override") if isinstance(scope, dict) else None
    return [rule for rule in rules if isinstance(rule, dict)] if isinstance(rules, list) else []


async def add_override_rule(
    http: MatrixHTTP, rule_id: str, conditions: list[dict[str, Any]], actions: list[Any]
) -> None:
    """A new rule goes above the account's others."""
    body: dict[str, object] = {"conditions": conditions, "actions": actions}
    await http.json("PUT", _OVERRIDE + quote(rule_id, safe=""), body=body)


def thread_rule_id(thread_id: str) -> str:
    """Rule IDs can't have slashes, which the event IDs of very old rooms do."""
    return THREAD_PREFIX + re.sub(r"[/\\]", "_", thread_id)


def thread_rules(
    thread_id: str, mode: ThreadMode, me: str
) -> list[tuple[str, list[dict[str, Any]], list[Any]]]:
    """The rules for a mode, the most important one last: each new one goes above the others."""

    def property_is(key: str, value: object) -> dict[str, Any]:
        return {"kind": "event_property_is", "key": key, "value": value}

    if mode == "default":
        return []
    rule_id = thread_rule_id(thread_id)
    in_thread = [
        property_is(r"content.m\.relates_to.rel_type", "m.thread"),
        property_is(_ROOT_KEY, thread_id),
    ]
    whole = (rule_id, in_thread, _NOTIFY if mode == "all" else [])
    if mode != "mentions":
        return [whole]
    room = [
        *in_thread,
        property_is(r"content.m\.mentions.room", value=True),
        {"kind": "sender_notification_permission", "key": "room"},
    ]
    mine = [
        *in_thread,
        {
            "kind": "event_property_contains",
            "key": r"content.m\.mentions.user_ids",
            "value": me,
        },
    ]
    return [whole, (f"{rule_id}.room", room, _MENTION), (f"{rule_id}.me", mine, _MENTION)]


def mode_of(rules: list[dict[str, Any]], thread_id: str) -> ThreadMode:
    rule_id = thread_rule_id(thread_id)
    ours = {rule.get("rule_id"): rule for rule in rules if rule.get("enabled") is True}
    rule = ours.get(rule_id)
    if rule is None or not any(
        isinstance(c, dict) and c.get("key") == _ROOT_KEY and c.get("value") == thread_id
        for c in rule.get("conditions") or []
    ):
        return "default"
    if "notify" in (rule.get("actions") or []):
        return "all"
    return "mentions" if f"{rule_id}.me" in ours else "off"


async def thread_mode(http: MatrixHTTP, thread_id: str) -> ThreadMode:
    quote_matrix_id(thread_id, sigil="$", label="event ID")
    return mode_of(await override_rules(http), thread_id)


async def set_thread_mode(http: MatrixHTTP, thread_id: str, mode: ThreadMode) -> ThreadMode:
    """Replace the thread's rules; what the server has afterwards."""
    quote_matrix_id(thread_id, sigil="$", label="event ID")
    rule_id = thread_rule_id(thread_id)
    async with http.write_lock("push_rules"):
        # An existing rule would keep its place, and these have to stand in the right order.
        for rule in await override_rules(http):
            existing = rule.get("rule_id")
            if existing in {rule_id, f"{rule_id}.room", f"{rule_id}.me"}:
                await http.json("DELETE", _OVERRIDE + quote(str(existing), safe=""))
        for new_id, conditions, actions in thread_rules(thread_id, mode, http.user_id):
            await add_override_rule(http, new_id, conditions, actions)
        return await thread_mode(http, thread_id)
