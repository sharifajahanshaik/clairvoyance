"""SQL shape of the chat tables' builders after migration 091, and the
order the accessors run them in. No database: behaviour against real
Postgres is in test_chat_storage_db.py; this guards the shapes it relies on.
"""

import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, AsyncIterator, List, Tuple

import pytest

from app.database.accessor.breeze_buddy import chat_session as chats
from app.database.queries.breeze_buddy.chat_session import (
    claim_chat_turn_query,
    create_channel_chat_session_query,
    get_open_channel_chat_session_query,
    insert_chat_message_query,
    lock_chat_session_query,
    lock_claimed_chat_session_query,
    mark_chat_message_taken_query,
    release_chat_turn_claim_query,
    renew_chat_turn_claim_query,
    update_chat_session_answered_upto_idx_query,
    update_chat_session_enrollment_id_query,
)
from app.schemas.breeze_buddy.chat import ChatChannel, ChatMessageRole

NOW = datetime(2026, 11, 27, 10, 0, 41, tzinfo=timezone.utc)


def _flat(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


# -- chat_message --------------------------------------------------------------


def test_the_chat_lock_is_a_row_lock_on_the_chat() -> None:
    sql, params = lock_chat_session_query("s1")
    assert _flat(sql) == ("SELECT id FROM chat_session WHERE id = $1 FOR NO KEY UPDATE")
    assert params == ["s1"]


def test_a_plain_line_inserts_as_before_with_no_conflict_clause() -> None:
    """Website and widget lines: same columns as before, NULL for the new
    ones, created_at when the statement ran, and a primary-key clash still
    raises."""
    sql, params = insert_chat_message_query(session_id="s1", role="user", content="hi")
    flat = _flat(sql)
    assert "ON CONFLICT" not in flat
    assert "SELECT MAX(idx) + 1 FROM chat_message WHERE session_id = $1" in flat
    assert "COALESCE($10::timestamptz, statement_timestamp())" in flat
    assert params == ["s1", "user", "hi"] + [None] * 7


def test_her_line_is_skipped_when_meta_sends_it_again() -> None:
    sql, params = insert_chat_message_query(
        session_id="s1",
        role="user",
        content="size 9",
        sender_type="customer",
        provider_message_id="wamid.A5",
        created_at=NOW,
    )
    assert (
        "ON CONFLICT (session_id, provider_message_id) "
        "WHERE provider_message_id IS NOT NULL DO NOTHING"
    ) in _flat(sql)
    assert params[5:] == ["customer", None, "wamid.A5", None, NOW]


def test_our_line_is_skipped_when_its_send_record_is_saved_again() -> None:
    sql, params = insert_chat_message_query(
        session_id="s1",
        role="assistant",
        content="ok",
        sender_type="human",
        sender_user_id="u1",
        message_id="m1",
    )
    assert (
        "ON CONFLICT (session_id, message_id) WHERE message_id IS NOT NULL DO NOTHING"
    ) in _flat(sql)
    assert params[5:] == ["human", "u1", None, "m1", None]


class _Conn:
    """Records what the accessor runs, and whether it ran in a transaction."""

    def __init__(self) -> None:
        self.calls: List[Tuple[str, str, bool]] = []
        self.in_transaction = False

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        self.in_transaction = True
        try:
            yield
        finally:
            self.in_transaction = False

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append(("execute", _flat(sql), self.in_transaction))
        return "SELECT 1"

    async def fetch(self, sql: str, *args: Any) -> List[Any]:
        self.calls.append(("fetch", _flat(sql), self.in_transaction))
        return []


def _connection(monkeypatch: pytest.MonkeyPatch, module: Any) -> _Conn:
    conn = _Conn()

    @asynccontextmanager
    async def db_connection() -> AsyncIterator[_Conn]:
        yield conn

    monkeypatch.setattr(module, "db_connection", db_connection)
    return conn


async def test_every_line_is_numbered_under_the_chat_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An existing caller's arguments, unchanged: the lock comes first, and
    both statements share one transaction."""
    conn = _connection(monkeypatch, chats)

    await chats.insert_chat_message(
        session_id="s1", role=ChatMessageRole.ASSISTANT, content="hello"
    )

    [lock, insert] = conn.calls
    assert lock[1].endswith("FOR NO KEY UPDATE") and lock[2]
    assert insert[1].startswith("INSERT INTO chat_message") and insert[2]


def test_the_first_run_to_take_her_line_keeps_it() -> None:
    sql, params = mark_chat_message_taken_query("s1", "wamid.T1", "e1")
    flat = _flat(sql)
    assert "SET taken_by_run = $3" in flat
    assert (
        "WHERE session_id = $1 AND provider_message_id = $2 "
        "AND (taken_by_run IS NULL OR taken_by_run = $3)"
    ) in flat
    assert params == ["s1", "wamid.T1", "e1"]


# -- chat_session --------------------------------------------------------------


def test_a_whatsapp_chat_opens_once_per_number_and_customer() -> None:
    sql, params = create_channel_chat_session_query(
        reseller_id="r1",
        merchant_id="m1",
        binding_id="b1",
        customer_id=None,
        customer_address="+919876543210",
        channel="whatsapp",
        metadata_json="{}",
    )
    flat = _flat(sql)
    # No template: the agent node puts its agent in metadata.
    assert "template_id" not in flat.split("RETURNING")[0]
    # The target names migration 091's partial unique index exactly.
    assert (
        "ON CONFLICT (merchant_id, binding_id, customer_address) "
        "WHERE binding_id IS NOT NULL AND status <> 'ENDED' DO NOTHING"
    ) in flat
    assert params == ["r1", "m1", "b1", None, "+919876543210", "whatsapp", "{}"]


def test_her_open_chat_is_read_by_channel_number_and_customer() -> None:
    sql, params = get_open_channel_chat_session_query(
        ChatChannel.WHATSAPP.value, "m1", "b1", "+919876543210"
    )
    assert (
        "WHERE channel = $1 AND merchant_id = $2 AND binding_id = $3 "
        "AND customer_address = $4 AND status <> 'ENDED'"
    ) in _flat(sql)
    assert params == ["whatsapp", "m1", "b1", "+919876543210"]


def test_the_run_driving_the_chat_is_set_or_cleared() -> None:
    sql, params = update_chat_session_enrollment_id_query("s1", None)
    assert "SET enrollment_id = $2 WHERE id = $1" in _flat(sql)
    assert params == ["s1", None]


def test_answered_upto_idx_never_moves_back() -> None:
    sql, params = update_chat_session_answered_upto_idx_query("s1", 5)
    assert "SET answered_upto_idx = GREATEST(answered_upto_idx, $2)" in _flat(sql)
    assert params == ["s1", 5]


# -- the reply's claim ----------------------------------------------------------


def test_a_chat_is_claimed_only_while_open_with_no_live_claim() -> None:
    sql, params = claim_chat_turn_query("s1", 60)
    flat = _flat(sql)
    assert (
        "SET turn_claim = turn_claim + 1, "
        "turn_claimed_until = now() + make_interval(secs => $2)"
    ) in flat
    assert (
        "WHERE id = $1 AND status <> 'ENDED' "
        "AND (turn_claimed_until IS NULL OR turn_claimed_until < now())"
    ) in flat
    assert flat.endswith("RETURNING turn_claim")
    assert params == ["s1", 60]


def test_renew_release_and_the_save_lock_run_under_the_claim_number() -> None:
    renew, renew_params = renew_chat_turn_claim_query("s1", 3, 60)
    release, release_params = release_chat_turn_claim_query("s1", 3)
    lock, lock_params = lock_claimed_chat_session_query("s1", 3)
    assert (
        "WHERE id = $1 AND turn_claim = $2 AND turn_claimed_until IS NOT NULL"
    ) in _flat(renew)
    assert ("SET turn_claimed_until = NULL WHERE id = $1 AND turn_claim = $2") in _flat(
        release
    )
    assert _flat(lock).endswith("WHERE id = $1 AND turn_claim = $2 FOR NO KEY UPDATE")
    assert renew_params == ["s1", 3, 60]
    assert release_params == lock_params == ["s1", 3]
