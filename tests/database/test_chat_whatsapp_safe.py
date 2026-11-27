"""Website chat code beside WhatsApp chats in the same tables.

A WhatsApp chat lives in chat_session too (migration 091), with no template.
Website and widget routes must not find it, website-only views must not
count it, and Buddy's history window must not lose real lines to markers.

The SQL shapes run everywhere. The rest runs against a real Postgres:

  CRM_WEBHOOK_TEST_DSN=postgresql:///crm_webhook_test uv run pytest \\
      tests/database/test_chat_whatsapp_safe.py

The database needs every migration applied. Unset, those tests skip."""

import json
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, AsyncIterator, List

import asyncpg
import pytest
from fastapi import HTTPException

from app.ai.voice.agents.breeze_buddy.chat.turn_core import run_chat_turn
from app.api.routers.breeze_buddy.chat.handlers import (
    list_chat_sessions_handler,
    load_chat_session_or_404,
)
from app.api.routers.breeze_buddy.preview.uap.handlers import _scope
from app.api.routers.breeze_buddy.widget import handlers as widget
from app.api.security.breeze_buddy.widget_token import WidgetSessionContext
from app.database.accessor.breeze_buddy import chat_session as chats
from app.database.accessor.breeze_buddy.chat_analytics import (
    get_chat_summary_from_db,
    get_chat_trends_from_db,
    get_chats_by_hour_from_db,
)
from app.database.queries.breeze_buddy.chat_session import (
    get_web_chat_session_by_id_query,
    list_chat_messages_for_session_query,
    list_idle_chat_sessions_query,
)
from app.schemas import UserInfo, UserRole
from app.schemas.breeze_buddy.chat import (
    ChatChannel,
    ChatMessage,
    ChatMessageRole,
    ChatSenderType,
    ChatSessionStatus,
    SendChatMessageRequest,
)
from tests.crm.conftest import CRM_WEBHOOK_TEST_DSN as DSN

needs_db = pytest.mark.skipif(
    not DSN, reason="set CRM_WEBHOOK_TEST_DSN to run the DB-backed chat tests"
)

RESELLER = "itest-chat-safe-reseller"
MERCHANT = "itest-chat-safe-shop"
HER_PHONE = "+919876543210"
# Sees the shop's chats of every channel: only the channel keeps the
# WhatsApp chat out of the website views.
SHOP_USER = UserInfo(
    id="user-1",
    username="shop",
    role=UserRole.MERCHANT,
    reseller_ids=[RESELLER],
    merchant_ids=[MERCHANT],
)


# -- the SQL ------------------------------------------------------------------


def test_website_routes_load_website_and_widget_chats_only() -> None:
    query, values = get_web_chat_session_by_id_query("s1")
    assert "WHERE id = $1 AND channel = $2" in query
    assert values == ["s1", "web"]


def test_the_idle_sweep_reads_one_channel() -> None:
    cutoff = datetime(2026, 11, 1, tzinfo=timezone.utc)
    query, values = list_idle_chat_sessions_query(cutoff, ["ACTIVE"], "web", 5)
    assert "AND channel = $3" in query
    assert "LIMIT $4" in query
    assert values == [["ACTIVE"], cutoff, "web", 5]


def test_the_replay_leaves_out_markers_before_its_limit() -> None:
    query, values = list_chat_messages_for_session_query("s1", limit=5)
    inner = query.split(") recent")[0]
    # Inside the windowed SELECT, so markers are gone before LIMIT counts.
    assert inner.index("sender_type IS DISTINCT FROM $3") < inner.index("LIMIT $2")
    assert values == ["s1", 5, ChatSenderType.ACTIVITY.value]

    # The full log (transcript, resume) keeps every line.
    full, full_values = list_chat_messages_for_session_query("s1")
    assert "sender_type" not in full.split("FROM")[1]
    assert full_values == ["s1"]


# -- against Postgres ---------------------------------------------------------


@pytest.fixture
async def db() -> AsyncIterator[asyncpg.Connection]:
    """A connection for seeding, plus the app's own pool (assigned directly,
    as in tests/database/test_chat_storage_db.py)."""
    import app.database as database

    pool = await asyncpg.create_pool(dsn=DSN, min_size=1, max_size=4)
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
    await conn.execute("DELETE FROM chat_session WHERE reseller_id = $1", RESELLER)
    await conn.execute("DELETE FROM template WHERE reseller_id = $1", RESELLER)


async def _web_chat(conn: asyncpg.Connection) -> str:
    template_id = await conn.fetchval(
        "INSERT INTO template (name, reseller_id, merchant_id)"
        " VALUES ($1, $2, $3) RETURNING id",
        f"itest-chat-safe-{uuid.uuid4()}",
        RESELLER,
        MERCHANT,
    )
    chat = await chats.create_chat_session(
        template_id=str(template_id), reseller_id=RESELLER, merchant_id=MERCHANT
    )
    assert chat is not None
    return chat.id


async def _whatsapp_chat() -> str:
    chat = await chats.create_channel_chat_session(
        ChatChannel.WHATSAPP,
        reseller_id=RESELLER,
        merchant_id=MERCHANT,
        binding_id=str(uuid.uuid4()),
        customer_address=HER_PHONE,
    )
    assert chat is not None
    return chat.id


async def _line(session_id: str, sender_type: ChatSenderType, content: str) -> None:
    role = (
        ChatMessageRole.USER
        if sender_type is ChatSenderType.CUSTOMER
        else ChatMessageRole.ASSISTANT
    )
    await chats.insert_chat_message(
        session_id, role, content=content, sender_type=sender_type
    )


async def _line_count(conn: asyncpg.Connection, session_id: str) -> int:
    rows = await conn.fetch(
        "SELECT idx FROM chat_message WHERE session_id = $1", uuid.UUID(session_id)
    )
    return len(rows)


@needs_db
async def test_a_whatsapp_chat_is_not_found_on_website_routes(
    db: asyncpg.Connection,
) -> None:
    web = await _web_chat(db)
    whatsapp = await _whatsapp_chat()

    found = await chats.get_web_chat_session_by_id(web)
    assert found is not None and found.channel == ChatChannel.WEB.value
    assert await chats.get_web_chat_session_by_id(whatsapp) is None
    # Code that reads every chat still finds it.
    assert await chats.get_chat_session_by_id(whatsapp) is not None

    # The same 404 as a chat that does not exist, so its existence stays hidden.
    for session_id in (whatsapp, str(uuid.uuid4())):
        with pytest.raises(HTTPException) as refused:
            await load_chat_session_or_404(session_id)
        assert refused.value.status_code == 404
        assert refused.value.detail == f"Chat session '{session_id}' not found"
    assert (await load_chat_session_or_404(web)).id == web

    with pytest.raises(HTTPException) as unknown:
        await _scope(whatsapp, need_customer=False)
    assert unknown.value.status_code == 404

    # The turn the widget voice bridge drives refuses it before writing a line.
    events = [e async for e in run_chat_turn(session_id=whatsapp, user_content="hi")]
    assert [e.event for e in events] == ["error", "turn_end"]
    assert events[0].data["code"] == "session_not_found"
    assert await _line_count(db, whatsapp) == 0


@needs_db
async def test_a_whatsapp_chat_is_not_found_on_widget_routes(
    db: asyncpg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The widget's own ownership check would refuse a WhatsApp chat too, so
    the chat here names the token's widget: only the website-only loader
    stands between the widget's message route and a WhatsApp chat."""
    whatsapp = await _whatsapp_chat()
    widget_config_id = str(uuid.uuid4())
    await db.execute(
        "UPDATE chat_session SET metadata = $2::jsonb WHERE id = $1",
        uuid.UUID(whatsapp),
        json.dumps({"widget": {"widget_config_id": widget_config_id}}),
    )

    async def config(**_: Any) -> Any:
        return SimpleNamespace(id=widget_config_id, max_messages_per_ip_hour=100)

    async def no_ip_limit(**_: Any) -> None:
        return None

    monkeypatch.setattr(widget, "resolve_session_widget_config", config)
    monkeypatch.setattr(widget, "enforce_widget_ip_limit", no_ip_limit)
    ctx = WidgetSessionContext(
        session_id=whatsapp, widget_config_id=widget_config_id, subject="visitor"
    )
    with pytest.raises(HTTPException) as refused:
        await widget.send_widget_message_handler(
            whatsapp, SendChatMessageRequest(content="hi"), None, ctx  # type: ignore[arg-type]
        )
    assert refused.value.status_code == 404
    assert refused.value.detail == f"Widget session '{whatsapp}' not found"
    assert await _line_count(db, whatsapp) == 0


@needs_db
async def test_the_idle_sweep_skips_whatsapp_chats(db: asyncpg.Connection) -> None:
    web = await _web_chat(db)
    whatsapp = await _whatsapp_chat()
    await db.execute(
        "UPDATE chat_session SET last_activity_at = now() - interval '2 days'"
        " WHERE reseller_id = $1",
        RESELLER,
    )

    idle = await chats.list_idle_chat_sessions(
        cutoff=datetime.now(timezone.utc) - timedelta(days=1),
        statuses=[ChatSessionStatus.ACTIVE, ChatSessionStatus.IDLE],
        channel=ChatChannel.WEB,
    )
    ids = {chat.id for chat in idle}
    assert web in ids and whatsapp not in ids


@needs_db
async def test_the_log_rail_and_dashboard_count_website_chats_only(
    db: asyncpg.Connection,
) -> None:
    web = await _web_chat(db)
    await _line(web, ChatSenderType.CUSTOMER, "Where is my order?")
    whatsapp = await _whatsapp_chat()
    await _line(whatsapp, ChatSenderType.CUSTOMER, "Hi")
    await _line(whatsapp, ChatSenderType.BOT, "Hello!")

    listed = await list_chat_sessions_handler(SHOP_USER)
    assert [chat.id for chat in listed.sessions] == [web]
    assert listed.total == 1

    filters = {"reseller_id": RESELLER}
    [summary] = await get_chat_summary_from_db(filters)
    assert summary["total_conversations"] == 1
    assert summary["total_messages"] == 1
    assert summary["total_agents"] == 1
    per_agent = await get_chat_summary_from_db(filters, group_by="template")
    assert len(per_agent) == 1 and per_agent[0]["template_id"] is not None
    trends = await get_chat_trends_from_db(filters)
    assert sum(row["conversations_started"] for row in trends) == 1
    assert sum(row["total_messages"] for row in trends) == 1
    assert sum((await get_chats_by_hour_from_db(filters)).values()) == 1


@needs_db
async def test_the_replay_window_holds_real_lines_only(
    db: asyncpg.Connection,
) -> None:
    whatsapp = await _whatsapp_chat()
    await _line(whatsapp, ChatSenderType.CUSTOMER, "Hi")
    await _line(whatsapp, ChatSenderType.BOT, "Hello! How can I help?")
    await _line(whatsapp, ChatSenderType.ACTIVITY, "Handed to the team")
    await _line(whatsapp, ChatSenderType.ACTIVITY, "Taken back by Buddy")
    await _line(whatsapp, ChatSenderType.CUSTOMER, "Where is my order?")

    def contents(lines: List[ChatMessage]) -> List[str]:
        return [line.content or "" for line in lines]

    window = await chats.list_chat_messages_for_session(whatsapp, limit=3)
    assert contents(window) == ["Hi", "Hello! How can I help?", "Where is my order?"]
    assert len(await chats.list_chat_messages_for_session(whatsapp)) == 5

    # A website chat has no markers: its window is the last lines, as before.
    web = await _web_chat(db)
    for content in ("one", "two", "three"):
        await chats.insert_chat_message(web, ChatMessageRole.USER, content=content)
    window = await chats.list_chat_messages_for_session(web, limit=2)
    assert contents(window) == ["two", "three"]
