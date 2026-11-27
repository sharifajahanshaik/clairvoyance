"""The reply's claim on chat_session (migration 091), against a real
Postgres: turn_claim and turn_claimed_until, and the in-transaction pieces
of the reply's one-transaction save.

As in test_chat_storage_db.py (whose fixture and helpers these share), the
races need a real row lock and a real snapshot:

  CRM_WEBHOOK_TEST_DSN=postgresql:///crm_webhook_test uv run pytest \\
      tests/database/test_chat_claim_db.py

The database needs every migration applied. Unset, these tests skip."""

import asyncio
import uuid
from typing import Optional

import asyncpg
import pytest

from app.database.accessor.breeze_buddy import chat_session as chats
from app.database.queries.breeze_buddy.chat_session import claim_chat_turn_query
from app.schemas.breeze_buddy.chat import (
    ChatEndedReason,
    ChatMessageRole,
    ChatSenderType,
    ChatSession,
)
from tests.crm.conftest import CRM_WEBHOOK_TEST_DSN as DSN

# db is the shared fixture: imported so pytest finds it in this module.
from tests.database.test_chat_storage_db import _chat, _idxs, db  # noqa: F401

pytestmark = pytest.mark.skipif(
    not DSN, reason="set CRM_WEBHOOK_TEST_DSN to run the DB-backed chat tests"
)

HOLD = 60


async def _lapse(conn: asyncpg.Connection, session_id: str) -> None:
    """The pod holding the claim stalled: its hold passes."""
    await conn.execute(
        "UPDATE chat_session SET turn_claimed_until = now() - interval '1 second'"
        " WHERE id = $1",
        uuid.UUID(session_id),
    )


async def test_two_claims_at_the_same_moment_one_wins(db: asyncpg.Connection) -> None:
    """The second claim's statement starts before the first commits, so its
    snapshot shows no hold: only the row lock, and the re-read of the row
    after it, keep the second from claiming too."""
    chat_id = await _chat()
    sql, values = claim_chat_turn_query(chat_id, HOLD)
    first = await asyncpg.connect(DSN)
    try:
        txn = first.transaction()
        await txn.start()
        assert await first.fetchval(sql, *values) == 1

        second = asyncio.create_task(chats.claim_chat_turn(chat_id, HOLD))
        await asyncio.sleep(0.3)
        assert not second.done()  # waiting on the chat row

        await txn.commit()
        assert await asyncio.wait_for(second, timeout=5) is None
    finally:
        await first.close()

    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.turn_claim == 1
    assert chat.turn_claimed_until is not None


async def test_an_expired_hold_is_claimed_again_with_the_next_number(
    db: asyncpg.Connection,
) -> None:
    chat_id = await _chat()
    assert await chats.claim_chat_turn(chat_id, HOLD) == 1
    assert await chats.claim_chat_turn(chat_id, HOLD) is None  # the hold is live
    await _lapse(db, chat_id)
    assert await chats.claim_chat_turn(chat_id, HOLD) == 2


async def test_renew_and_release_are_refused_under_an_old_claim_number(
    db: asyncpg.Connection,
) -> None:
    chat_id = await _chat()
    old = await chats.claim_chat_turn(chat_id, HOLD)
    await _lapse(db, chat_id)
    new = await chats.claim_chat_turn(chat_id, HOLD)
    assert old is not None and new is not None and new == old + 1

    assert await chats.renew_chat_turn_claim(chat_id, old, HOLD) is False
    assert await chats.release_chat_turn_claim(chat_id, old) is False
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.turn_claimed_until is not None  # still new's

    assert await chats.renew_chat_turn_claim(chat_id, new, HOLD) is True
    assert await chats.release_chat_turn_claim(chat_id, new) is True
    # A renewal landing after the release does not hold the chat again.
    assert await chats.renew_chat_turn_claim(chat_id, new, HOLD) is False
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.turn_claimed_until is None


async def test_a_claim_on_an_ended_chat_is_refused(db: asyncpg.Connection) -> None:
    chat_id = await _chat()
    ended = await chats.end_chat_session(chat_id, ChatEndedReason.EXPIRED)
    assert ended is not None and ended.ended_reason == ChatEndedReason.EXPIRED
    assert await chats.claim_chat_turn(chat_id, HOLD) is None


async def test_the_save_check_refuses_once_the_claim_moved_on(
    db: asyncpg.Connection,
) -> None:
    """Pod A's hold lapsed and pod B is claiming the chat. A's save checks
    its claim: the check waits on B's row, then re-reads it, and refuses."""
    chat_id = await _chat()
    mine = await chats.claim_chat_turn(chat_id, HOLD)
    assert mine is not None
    await _lapse(db, chat_id)

    async def check(turn_claim: int) -> Optional[ChatSession]:
        async with db.transaction():
            return await chats.lock_claimed_chat_session_on_conn(
                db, chat_id, turn_claim
            )

    sql, values = claim_chat_turn_query(chat_id, HOLD)
    pod_b = await asyncpg.connect(DSN)
    try:
        txn = pod_b.transaction()
        await txn.start()
        newer = await pod_b.fetchval(sql, *values)

        checking = asyncio.create_task(check(mine))
        await asyncio.sleep(0.3)
        assert not checking.done()  # waiting on the chat row

        await txn.commit()
        assert await asyncio.wait_for(checking, timeout=5) is None
    finally:
        await pod_b.close()

    locked = await check(newer)
    assert locked is not None and locked.turn_claim == newer == mine + 1


async def test_the_save_lands_with_the_callers_transaction_or_not_at_all(
    db: asyncpg.Connection,
) -> None:
    """The chat-side writes of the reply's save run on the caller's
    connection: a rollback (say its crm_message insert failed) undoes them."""
    chat_id = await _chat()
    await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.USER,
        content="size 9?",
        sender_type=ChatSenderType.CUSTOMER,
        provider_message_id="wamid.S1",
    )
    claim = await chats.claim_chat_turn(chat_id, HOLD)
    assert claim is not None

    async def save(claim: int) -> None:
        assert await chats.lock_claimed_chat_session_on_conn(db, chat_id, claim)
        for part in ("Size 9 is in stock.", "Shall I hold a pair?"):
            await chats.insert_chat_message_on_conn(
                db,
                chat_id,
                ChatMessageRole.ASSISTANT,
                part,
                sender_type=ChatSenderType.BOT,
                message_id=str(uuid.uuid4()),
            )
        await chats.update_chat_session_answered_upto_idx_on_conn(db, chat_id, 0)
        assert await chats.release_chat_turn_claim_on_conn(db, chat_id, claim)

    with pytest.raises(RuntimeError):
        async with db.transaction():
            await save(claim)
            raise RuntimeError("the crm_message insert failed")
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.answered_upto_idx is None
    assert chat.turn_claimed_until is not None
    assert await _idxs(db, chat_id) == [0]

    async with db.transaction():
        await save(claim)
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.answered_upto_idx == 0
    assert chat.turn_claimed_until is None
    assert await _idxs(db, chat_id) == [0, 1, 2]
