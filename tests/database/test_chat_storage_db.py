"""The chat tables after migration 091, against a real Postgres.

The races below are the reason the SQL is shaped the way it is, and no mock
can stand in for a row lock or a statement's snapshot:

  CRM_WEBHOOK_TEST_DSN=postgresql:///crm_webhook_test uv run pytest \\
      tests/database/test_chat_storage_db.py

The database needs every migration applied. Unset, these tests skip."""

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Callable, Coroutine, List, Optional, Tuple

import asyncpg
import pytest

from app.database.accessor.breeze_buddy import chat_session as chats
from app.database.queries.breeze_buddy.chat_session import (
    insert_chat_message_query,
    lock_chat_session_query,
)
from app.schemas.breeze_buddy.chat import (
    ChatChannel,
    ChatEndedReason,
    ChatMessageRole,
    ChatSenderType,
)
from tests.crm.conftest import CRM_WEBHOOK_TEST_DSN as DSN

pytestmark = pytest.mark.skipif(
    not DSN, reason="set CRM_WEBHOOK_TEST_DSN to run the DB-backed chat tests"
)

RESELLER = "itest-chat-reseller"
MERCHANT = "itest-chat-shop"
HER_PHONE = "+919876543210"
HER_BSUID = "IN.8fJq2xR7aZ09"  # Meta's business-scoped user id: letters and digits


@pytest.fixture
async def db() -> AsyncIterator[asyncpg.Connection]:
    """A connection for seeding and asserting, plus the app's own pool.

    The pool is assigned to app.database.pool directly, as in
    tests/crm/test_ingress_integration.py: asyncpg pools are loop-bound, and
    init_db_pool() would read the POSTGRES_* variables static config froze
    at import instead of this DSN.
    """
    import app.database as database

    pool = await asyncpg.create_pool(dsn=DSN, min_size=1, max_size=8)
    previous, database.pool = database.pool, pool  # type: ignore[assignment]
    conn = await asyncpg.connect(DSN)
    try:
        await _purge(conn)
        yield conn
    finally:
        await _purge(conn)
        await conn.close()
        database.pool = previous
        await pool.close()


async def _purge(conn: asyncpg.Connection) -> None:
    """Chats cascade to their lines."""
    await conn.execute("DELETE FROM chat_session WHERE reseller_id = $1", RESELLER)
    await conn.execute("DELETE FROM template WHERE reseller_id = $1", RESELLER)


async def _template(conn: asyncpg.Connection) -> str:
    return str(
        await conn.fetchval(
            "INSERT INTO template (name, reseller_id, merchant_id)"
            " VALUES ($1, $2, $3) RETURNING id",
            f"itest-chat-{uuid.uuid4()}",
            RESELLER,
            MERCHANT,
        )
    )


async def _chat(binding_id: str = "", customer_address: str = HER_PHONE) -> str:
    """A WhatsApp chat on a fresh number."""
    chat = await chats.create_channel_chat_session(
        ChatChannel.WHATSAPP,
        reseller_id=RESELLER,
        merchant_id=MERCHANT,
        binding_id=binding_id or str(uuid.uuid4()),
        customer_address=customer_address,
    )
    assert chat is not None
    return chat.id


async def _web_chat(conn: asyncpg.Connection) -> str:
    chat = await chats.create_chat_session(
        template_id=await _template(conn), reseller_id=RESELLER
    )
    assert chat is not None
    return chat.id


async def _idxs(conn: asyncpg.Connection, session_id: str) -> List[int]:
    rows = await conn.fetch(
        "SELECT idx FROM chat_message WHERE session_id = $1 ORDER BY idx",
        uuid.UUID(session_id),
    )
    return [row["idx"] for row in rows]


# -- chat_session ------------------------------------------------------------


async def test_a_website_chat_does_not_open_on_a_number() -> None:
    """A website chat has a template and no number: it opens with
    create_chat_session, never here."""
    with pytest.raises(ValueError):
        await chats.create_channel_chat_session(
            ChatChannel.WEB,
            reseller_id=RESELLER,
            merchant_id=MERCHANT,
            binding_id=str(uuid.uuid4()),
            customer_address=HER_PHONE,
        )


async def test_one_open_whatsapp_chat_per_number_and_customer(
    db: asyncpg.Connection,
) -> None:
    binding_id = str(uuid.uuid4())
    first = await _chat(binding_id)

    again = await chats.create_channel_chat_session(
        ChatChannel.WHATSAPP,
        reseller_id=RESELLER,
        merchant_id=MERCHANT,
        binding_id=binding_id,
        customer_address=HER_PHONE,
    )
    assert again is None  # a racing writer reads the open one instead

    open_chat = await chats.get_open_channel_chat_session(
        ChatChannel.WHATSAPP, MERCHANT, binding_id, HER_PHONE
    )
    assert open_chat is not None and open_chat.id == first
    assert open_chat.channel == ChatChannel.WHATSAPP.value
    assert open_chat.template_id is None  # the agent lives in metadata
    assert open_chat.binding_id == binding_id
    assert open_chat.customer_address == HER_PHONE

    ended = await chats.end_chat_session(first, ChatEndedReason.RESOLVED)
    assert ended is not None and ended.ended_reason == ChatEndedReason.RESOLVED
    assert (
        await chats.get_open_channel_chat_session(
            ChatChannel.WHATSAPP, MERCHANT, binding_id, HER_PHONE
        )
        is None
    )

    # Ending the chat frees the slot: her next message opens a new one.
    assert await _chat(binding_id) != first


async def test_her_id_is_a_phone_or_metas_business_scoped_id(
    db: asyncpg.Connection,
) -> None:
    by_bsuid = await chats.get_chat_session_by_id(
        await _chat(customer_address=HER_BSUID)
    )
    assert by_bsuid is not None and by_bsuid.customer_address == HER_BSUID
    for bad in ("919876543210", "+0123", "in.123", "IN.", "IN.ab-cd"):
        with pytest.raises(asyncpg.CheckViolationError):
            await _chat(customer_address=bad)


async def _insert_whatsapp_chat(
    conn: asyncpg.Connection,
    merchant_id: Optional[str],
    binding_id: Optional[uuid.UUID],
    customer_address: Optional[str],
) -> None:
    """A raw insert: the table must refuse what the accessor's types would."""
    await conn.execute(
        "INSERT INTO chat_session"
        " (reseller_id, merchant_id, channel, binding_id, customer_address)"
        " VALUES ($1, $2, 'whatsapp', $3, $4)",
        RESELLER,
        merchant_id,
        binding_id,
        customer_address,
    )


async def test_a_chat_off_the_website_names_its_merchant(
    db: asyncpg.Connection,
) -> None:
    with pytest.raises(
        asyncpg.CheckViolationError, match="chat_session_non_web_has_merchant"
    ):
        await _insert_whatsapp_chat(db, None, uuid.uuid4(), HER_PHONE)


async def test_a_whatsapp_chat_names_its_number_and_her_id(
    db: asyncpg.Connection,
) -> None:
    """A NULL in either would escape the one-open-chat index."""
    for binding_id, customer_address in ((uuid.uuid4(), None), (None, HER_PHONE)):
        with pytest.raises(
            asyncpg.CheckViolationError,
            match="chat_session_non_web_has_binding_and_address",
        ):
            await _insert_whatsapp_chat(db, MERCHANT, binding_id, customer_address)
    web = await chats.get_chat_session_by_id(await _web_chat(db))
    assert web is not None  # a website chat still saves without either
    assert web.binding_id is None and web.customer_address is None


async def test_a_website_chat_still_names_its_template(
    db: asyncpg.Connection,
) -> None:
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute("INSERT INTO chat_session (reseller_id) VALUES ($1)", RESELLER)
    web = await chats.get_chat_session_by_id(await _web_chat(db))
    assert web is not None and web.template_id is not None
    assert web.channel == ChatChannel.WEB.value
    assert web.binding_id is None and web.answered_upto_idx is None
    assert web.turn_claim == 0 and web.turn_claimed_until is None


async def test_a_chat_run_may_exit_as_reply_failed(
    db: asyncpg.Connection,
) -> None:
    """091 widens outreach's exit reasons and keeps every earlier one."""
    definition = await db.fetchval(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
        " WHERE conname = 'crm_workflow_enrollment_exit_reason_ck'"
    )
    assert definition is not None
    for reason in ("goal_met", "converted_elsewhere", "reply_failed"):
        assert f"'{reason}'" in definition


async def test_every_end_reason_the_table_allows_decodes(
    db: asyncpg.Connection,
) -> None:
    """091's resolved and expired included: the CHECK allows every reason
    the code writes, and each decodes back."""
    for reason in ChatEndedReason:
        ended = await chats.end_chat_session(await _web_chat(db), reason)
        assert ended is not None and ended.ended_reason == reason


async def test_answered_upto_idx_only_moves_forward(db: asyncpg.Connection) -> None:
    """Moved in a transaction on the caller's connection, as the save does."""
    chat_id = await _chat()
    for answered_upto_idx in (4, 2):  # 2: a smaller mark never moves it back
        async with db.transaction():
            await chats.update_chat_session_answered_upto_idx_on_conn(
                db, chat_id, answered_upto_idx
            )
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.answered_upto_idx == 4


async def test_the_run_driving_the_chat_is_named_and_cleared(
    db: asyncpg.Connection,
) -> None:
    chat_id = await _chat()
    run = str(uuid.uuid4())
    await chats.update_chat_session_enrollment_id(chat_id, run)
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.enrollment_id == run
    await chats.update_chat_session_enrollment_id(chat_id, None)
    chat = await chats.get_chat_session_by_id(chat_id)
    assert chat is not None and chat.enrollment_id is None


# -- chat_message: numbering under the chat row lock --------------------------


# The one-statement form: the lock and the MAX in one INSERT. Kept here
# only to show why insert_chat_message takes the lock in its own statement.
_ONE_STATEMENT_INSERT = """
    WITH chat AS (SELECT id FROM chat_session WHERE id = $1 FOR NO KEY UPDATE)
    INSERT INTO chat_message (session_id, idx, role, content)
    SELECT chat.id,
           (SELECT COALESCE(MAX(idx) + 1, 0)
            FROM chat_message WHERE session_id = chat.id),
           'assistant', 'Got it.'
    FROM chat
    RETURNING idx
"""


async def _write_while_the_chat_is_held(
    chat_id: str, second_writer: Callable[[], Coroutine[Any, Any, Any]]
) -> Tuple[Any, datetime]:
    """One writer holds the chat's row lock; ``second_writer`` arrives and
    must wait. While it waits, the holder writes line 0 and commits.
    Returns what the second writer returned and when the holder let go."""
    lock_sql, lock_values = lock_chat_session_query(chat_id)
    insert_sql, insert_values = insert_chat_message_query(
        session_id=chat_id, role="user", content="size 9"
    )
    holder = await asyncpg.connect(DSN)
    try:
        txn = holder.transaction()
        await txn.start()
        await holder.execute(lock_sql, *lock_values)

        second = asyncio.create_task(second_writer())
        await asyncio.sleep(0.3)
        assert not second.done()  # waiting on the chat row

        await holder.fetch(insert_sql, *insert_values)
        released_at = await holder.fetchval("SELECT clock_timestamp()")
        await txn.commit()
        return await asyncio.wait_for(second, timeout=5), released_at
    finally:
        await holder.close()


async def test_a_writer_waits_for_the_chat_lock_and_numbers_after_it(
    db: asyncpg.Connection,
) -> None:
    """The race the lock exists for: the second writer must wait, then read
    the MAX the first committed."""
    chat_id = await _chat()

    line, released_at = await _write_while_the_chat_is_held(
        chat_id,
        lambda: chats.insert_chat_message(
            session_id=chat_id,
            role=ChatMessageRole.ASSISTANT,
            content="Got it.",
            sender_type=ChatSenderType.BOT,
        ),
    )

    assert line is not None and line.idx == 1
    assert line.sender_type is ChatSenderType.BOT
    assert await _idxs(db, chat_id) == [0, 1]
    # Stamped after the wait, not before the line it waited for.
    assert line.created_at is not None and line.created_at > released_at


async def test_one_statement_reads_a_stale_max_and_collides(
    db: asyncpg.Connection,
) -> None:
    """The same race against the one-statement form. It waits on the lock
    too, but its snapshot was taken before the wait, so its MAX misses the
    holder's line and the insert hits the primary key."""
    chat_id = await _chat()

    async def one_statement() -> Any:
        conn = await asyncpg.connect(DSN)
        try:
            return await conn.fetchval(_ONE_STATEMENT_INSERT, uuid.UUID(chat_id))
        finally:
            await conn.close()

    with pytest.raises(asyncpg.UniqueViolationError, match="chat_message_pkey"):
        await _write_while_the_chat_is_held(chat_id, one_statement)
    assert await _idxs(db, chat_id) == [0]


async def test_concurrent_writers_never_share_a_number(db: asyncpg.Connection) -> None:
    chat_id = await _chat()
    lines = await asyncio.gather(
        *(
            chats.insert_chat_message(
                session_id=chat_id, role=ChatMessageRole.USER, content=str(n)
            )
            for n in range(20)
        )
    )
    assert sorted(line.idx for line in lines if line) == list(range(20))
    assert await _idxs(db, chat_id) == list(range(20))


async def test_a_website_line_is_numbered_as_before(db: asyncpg.Connection) -> None:
    chat_id = await _web_chat(db)
    first = await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.USER,
        content="hi",
        content_blocks=[{"type": "text", "text": "hi"}],
    )
    second = await chats.insert_chat_message(
        session_id=chat_id, role=ChatMessageRole.ASSISTANT, content="hello"
    )
    assert first is not None and first.idx == 0 and first.sender_type is None
    assert second is not None and second.idx == 1


async def test_a_repeated_meta_message_saves_one_line(db: asyncpg.Connection) -> None:
    chat_id = await _chat()
    sent_at = datetime(2026, 11, 27, 10, 0, 41, tzinfo=timezone.utc)

    first = await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.USER,
        content="size 9",
        sender_type=ChatSenderType.CUSTOMER,
        provider_message_id="wamid.A5",
        created_at=sent_at,
    )
    repeat = await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.USER,
        content="size 9",
        sender_type=ChatSenderType.CUSTOMER,
        provider_message_id="wamid.A5",
    )

    assert first is not None and first.created_at == sent_at  # WhatsApp's time
    assert first.provider_message_id == "wamid.A5"
    assert repeat is None
    assert await _idxs(db, chat_id) == [0]


async def test_a_repeated_send_record_saves_one_line(db: asyncpg.Connection) -> None:
    chat_id = await _chat()
    message_id = str(uuid.uuid4())
    first = await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.ASSISTANT,
        content="Here you go.",
        sender_type=ChatSenderType.HUMAN,
        sender_user_id="u-priya",
        message_id=message_id,
    )
    repeat = await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.ASSISTANT,
        content="Here you go.",
        message_id=message_id,
    )
    assert first is not None and first.message_id == message_id
    assert first.sender_user_id == "u-priya"
    assert repeat is None
    assert await _idxs(db, chat_id) == [0]


async def test_the_first_run_to_take_her_line_keeps_it(db: asyncpg.Connection) -> None:
    chat_id = await _chat()
    await chats.insert_chat_message(
        session_id=chat_id,
        role=ChatMessageRole.USER,
        content="Yes",
        sender_type=ChatSenderType.CUSTOMER,
        provider_message_id="wamid.T1",
    )
    run, other_run = str(uuid.uuid4()), str(uuid.uuid4())

    taken = await chats.mark_chat_message_taken(chat_id, "wamid.T1", run)
    again = await chats.mark_chat_message_taken(chat_id, "wamid.T1", run)
    other = await chats.mark_chat_message_taken(chat_id, "wamid.T1", other_run)
    missing = await chats.mark_chat_message_taken(chat_id, "wamid.NONE", run)

    assert taken is not None and taken.taken_by_run == run
    assert again is not None and again.taken_by_run == run
    assert other is None and missing is None
