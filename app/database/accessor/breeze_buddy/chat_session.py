"""Async accessors for chat_session, chat_message, and agent_session_state.

Calls into queries/breeze_buddy/chat_session.py for SQL and
decoder/breeze_buddy/chat_session.py for row → Pydantic.
JSON serialization for JSONB columns happens here.

The ``*_on_conn`` accessors run on a caller's connection, inside its
transaction (as wallets.py does for merchants): the WhatsApp reply saves
its crm_message rows, Buddy's lines, the mark and the release in one
transaction, fenced by ``lock_claimed_chat_session_on_conn``.
"""

import json
from datetime import datetime
from typing import Any, Dict, List, Optional

import asyncpg

from app.core.logger import logger
from app.database import db_connection
from app.database.decoder.breeze_buddy.chat_session import (
    decode_agent_session_state,
    decode_chat_message,
    decode_chat_session,
    decode_chat_session_summary,
    decode_chat_turn_metrics,
)
from app.database.queries import run_parameterized_query, run_reader_query
from app.database.queries.breeze_buddy.chat_session import (
    claim_chat_turn_query,
    count_chat_sessions_query,
    create_channel_chat_session_query,
    create_chat_session_query,
    end_chat_session_query,
    flip_chat_session_channel_query,
    get_agent_session_state_query,
    get_chat_session_by_id_query,
    get_open_channel_chat_session_query,
    get_web_chat_session_by_id_query,
    insert_chat_message_query,
    list_chat_messages_for_session_query,
    list_chat_sessions_query,
    list_chat_turn_metrics_for_session_query,
    list_idle_chat_sessions_query,
    lock_chat_session_query,
    lock_claimed_chat_session_query,
    mark_chat_message_taken_query,
    merge_client_context_query,
    record_chat_turn_metrics_query,
    release_chat_turn_claim_query,
    renew_chat_turn_claim_query,
    set_chat_session_voice_lead_query,
    update_chat_session_after_turn_query,
    update_chat_session_answered_upto_idx_query,
    update_chat_session_enrollment_id_query,
    update_chat_session_outcome_query,
    upsert_agent_session_state_merge_query,
    upsert_agent_session_state_query,
)
from app.schemas.breeze_buddy.chat import (
    AgentSessionState,
    ChatChannel,
    ChatMessage,
    ChatMessageRole,
    ChatSenderType,
    ChatSession,
    ChatSessionStatus,
    ChatSessionSummary,
    ChatTurnMetrics,
    WidgetChannel,
)

# -- chat_session -------------------------------------------------------------


async def create_chat_session(
    template_id: str,
    reseller_id: str,
    merchant_id: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None,
) -> Optional[ChatSession]:
    """Insert a new ACTIVE chat session and return the full row."""
    query, values = create_chat_session_query(
        template_id=template_id,
        reseller_id=reseller_id,
        merchant_id=merchant_id,
        metadata_json=json.dumps(metadata or {}),
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        if row:
            session = decode_chat_session(row)
            if session:
                logger.info(
                    f"Created chat session {session.id} "
                    f"(template={template_id}, reseller={reseller_id})"
                )
            return session
        return None
    except Exception as e:
        logger.error(f"Error creating chat session for template {template_id}: {e}")
        raise


async def create_channel_chat_session(
    channel: ChatChannel,
    reseller_id: str,
    merchant_id: str,
    binding_id: str,
    customer_address: str,
    customer_id: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None,
) -> Optional[ChatSession]:
    """Open an ACTIVE chat for her on one of our numbers on a channel
    (WhatsApp today; any channel whose chats live on a number we hold).

    ``customer_address`` is her id on the channel: on WhatsApp, her phone in
    E.164 or Meta's business-scoped user id. The chat has no template; the
    agent node puts its agent in metadata. A website chat has a template and
    no number, so it opens with ``create_chat_session`` (a ValueError here).
    Returns None when she already has an open chat on that number (a racing
    writer opened it first); read it with ``get_open_channel_chat_session``.
    """
    if channel is ChatChannel.WEB:
        raise ValueError("a website chat opens with create_chat_session")
    query, values = create_channel_chat_session_query(
        reseller_id=reseller_id,
        merchant_id=merchant_id,
        binding_id=binding_id,
        customer_id=customer_id,
        customer_address=customer_address,
        channel=channel.value,
        metadata_json=json.dumps(metadata or {}),
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        session = decode_chat_session(row) if row else None
        if session:
            logger.info(
                f"Created {channel.value} chat session {session.id} "
                f"(merchant={merchant_id}, binding={binding_id})"
            )
        return session
    except Exception as e:
        logger.error(
            f"Error creating {channel.value} chat session (merchant={merchant_id}, "
            f"binding={binding_id}): {e}"
        )
        raise


async def get_open_channel_chat_session(
    channel: ChatChannel, merchant_id: str, binding_id: str, customer_address: str
) -> Optional[ChatSession]:
    """Her open chat on one of our numbers on a channel, or None.

    Open means not ENDED. A chat past its quiet limit is still returned: the
    caller decides whether to end it before opening a new one.
    """
    query, values = get_open_channel_chat_session_query(
        channel.value, merchant_id, binding_id, customer_address
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_session(row) if row else None
    except Exception as e:
        logger.error(
            f"Error fetching the open {channel.value} chat (merchant={merchant_id}, "
            f"binding={binding_id}): {e}"
        )
        raise


async def get_chat_session_by_id(session_id: str) -> Optional[ChatSession]:
    query, values = get_chat_session_by_id_query(session_id)
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_session(row) if row else None
    except Exception as e:
        logger.error(f"Error fetching chat session {session_id}: {e}")
        raise


async def get_web_chat_session_by_id(session_id: str) -> Optional[ChatSession]:
    """A website or widget chat by id, or None.

    Every website and widget route loads its chat here, so a chat on
    another channel (a WhatsApp chat) is not found there: those routes
    never serve it, and a 404 does not reveal that it exists.
    """
    query, values = get_web_chat_session_by_id_query(session_id)
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_session(row) if row else None
    except Exception as e:
        logger.error(f"Error fetching web chat session {session_id}: {e}")
        raise


async def update_chat_session_after_turn(
    session_id: str,
    current_node: Optional[str] = None,
) -> None:
    """Single post-turn UPDATE: bump activity + (optionally) set current_node.

    Pass ``current_node=None`` for turns that didn't transition or for
    direct-mode templates — the column is preserved via COALESCE.
    """
    query, values = update_chat_session_after_turn_query(session_id, current_node)
    try:
        await run_parameterized_query(query, values)
    except Exception as e:
        logger.error(f"Error updating chat session {session_id} after turn: {e}")
        raise


async def end_chat_session(
    session_id: str,
    ended_reason: str,
    outcome: Optional[str] = None,
) -> Optional[ChatSession]:
    """Idempotent end. Returns the updated row, or None if already ENDED."""
    query, values = end_chat_session_query(
        session_id=session_id,
        outcome=outcome,
        ended_reason=ended_reason,
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        if row:
            session = decode_chat_session(row)
            if session:
                logger.info(f"Ended chat session {session_id} (reason={ended_reason})")
            return session
        return None
    except Exception as e:
        logger.error(f"Error ending chat session {session_id}: {e}")
        raise


async def update_chat_session_outcome(
    session_id: str,
    outcome: str,
) -> Optional[str]:
    """Set the singular outcome on a chat_session WITHOUT ending it.

    Used by the chat-aware ``update_outcome_in_database`` hook so an assist /
    chat session records an outcome as soon as the LLM sets one. Returns the
    written outcome, or None if no row matched. Raises on DB error.
    """
    query, values = update_chat_session_outcome_query(session_id, outcome)
    try:
        result = await run_parameterized_query(query, values)
        if not result:
            return None
        return result[0]["outcome"]
    except Exception as e:
        logger.error(
            f"Error setting outcome '{outcome}' on chat session {session_id}: {e}"
        )
        raise


async def update_chat_session_answered_upto_idx_on_conn(
    conn: asyncpg.Connection, session_id: str, answered_upto_idx: int
) -> None:
    """Mark her lines up to ``answered_upto_idx`` answered (never moves back).

    Only inside the reply's save, after ``lock_claimed_chat_session_on_conn``:
    the claim fences the mark, and it moves only if the save commits.
    """
    query, values = update_chat_session_answered_upto_idx_query(
        session_id, answered_upto_idx
    )
    await conn.execute(query, *values)


async def update_chat_session_enrollment_id(
    session_id: str, enrollment_id: Optional[str]
) -> None:
    """Name the run driving the chat now (None: no run)."""
    query, values = update_chat_session_enrollment_id_query(session_id, enrollment_id)
    try:
        await run_parameterized_query(query, values)
    except Exception as e:
        logger.error(f"Error updating enrollment_id on chat session {session_id}: {e}")
        raise


# -- the reply's claim (migration 091) ----------------------------------------


async def claim_chat_turn(session_id: str, hold_seconds: int) -> Optional[int]:
    """Claim the chat for one Buddy reply, held for ``hold_seconds``.

    Returns the new claim number, which the reply passes to every later
    write, or None when the chat is ended or another reply holds it.
    """
    query, values = claim_chat_turn_query(session_id, hold_seconds)
    try:
        rows = await run_parameterized_query(query, values)
        return rows[0]["turn_claim"] if rows else None
    except Exception as e:
        logger.error(f"Error claiming chat session {session_id}: {e}")
        raise


async def renew_chat_turn_claim(
    session_id: str, turn_claim: int, hold_seconds: int
) -> bool:
    """Extend the hold of claim ``turn_claim`` by ``hold_seconds`` from now.

    False when the claim was lost (a newer claim took the chat) or already
    released: the reply must stop writing to the chat.
    """
    query, values = renew_chat_turn_claim_query(session_id, turn_claim, hold_seconds)
    try:
        return bool(await run_parameterized_query(query, values))
    except Exception as e:
        logger.error(
            f"Error renewing claim {turn_claim} on chat session {session_id}: {e}"
        )
        raise


async def release_chat_turn_claim(session_id: str, turn_claim: int) -> bool:
    """Release claim ``turn_claim`` so the next claim can take the chat at
    once. False when the claim was already lost to a newer one."""
    query, values = release_chat_turn_claim_query(session_id, turn_claim)
    try:
        return bool(await run_parameterized_query(query, values))
    except Exception as e:
        logger.error(
            f"Error releasing claim {turn_claim} on chat session {session_id}: {e}"
        )
        raise


async def release_chat_turn_claim_on_conn(
    conn: asyncpg.Connection, session_id: str, turn_claim: int
) -> bool:
    """``release_chat_turn_claim`` inside the caller's transaction: the
    release lands only with the reply's save."""
    query, values = release_chat_turn_claim_query(session_id, turn_claim)
    return bool(await conn.fetch(query, *values))


async def lock_claimed_chat_session_on_conn(
    conn: asyncpg.Connection, session_id: str, turn_claim: int
) -> Optional[ChatSession]:
    """Lock the chat row in the caller's transaction while ``turn_claim``
    is still its claim, and return the chat as it is now.

    The reply's save runs this first and writes nothing when it returns
    None (the claim moved on). Held until the transaction ends, so no newer
    claim lands between the check and the commit.
    """
    query, values = lock_claimed_chat_session_query(session_id, turn_claim)
    rows = await conn.fetch(query, *values)
    return decode_chat_session(rows[0]) if rows else None


async def list_idle_chat_sessions(
    cutoff: datetime,
    statuses: List[ChatSessionStatus],
    channel: ChatChannel,
    limit: int = 100,
) -> List[ChatSession]:
    """Find sessions on ``channel`` whose last_activity_at < cutoff and
    status ∈ statuses."""
    query, values = list_idle_chat_sessions_query(
        cutoff=cutoff,
        statuses=[s.value for s in statuses],
        channel=channel.value,
        limit=limit,
    )
    try:
        rows = await run_parameterized_query(query, values)
        sessions: List[ChatSession] = []
        for row in rows or []:
            decoded = decode_chat_session(row)
            if decoded:
                sessions.append(decoded)
        return sessions
    except Exception as e:
        logger.error(f"Error listing idle chat sessions: {e}")
        raise


# -- conversational-log listing (CHAT_ANALYTICS_PLAN.md, Phase 1A) -----------


async def list_chat_sessions(
    filters: Dict[str, Any], limit: int, offset: int
) -> List[ChatSessionSummary]:
    """Paginated session summaries for the conversational-log rail.

    ``filters`` is the post-RBAC dict (caller-scoped reseller/merchant already
    applied). Returns most-recently-active sessions with derived
    ``message_count`` + truncated ``preview``.
    """
    query, values = list_chat_sessions_query(filters, limit=limit, offset=offset)
    try:
        # Dashboard read, lag-tolerant. One page of rows, and each row's two
        # subqueries use chat_message's (session_id, idx) key: default timeout.
        rows = await run_reader_query(query, values)
        summaries: List[ChatSessionSummary] = []
        for row in rows or []:
            decoded = decode_chat_session_summary(row)
            if decoded:
                summaries.append(decoded)
        return summaries
    except Exception as e:
        logger.error(f"Error listing chat sessions: {e}")
        raise


async def count_chat_sessions(filters: Dict[str, Any]) -> int:
    """Total sessions matching the filters (pagination total)."""
    query, values = count_chat_sessions_query(filters)
    try:
        rows = await run_reader_query(query, values)
        row = rows[0] if rows else None
        return int(row["total"]) if row else 0
    except Exception as e:
        logger.error(f"Error counting chat sessions: {e}")
        raise


# -- chat_message -------------------------------------------------------------


async def insert_chat_message(
    session_id: str,
    role: ChatMessageRole,
    content: Optional[str] = None,
    content_blocks: Optional[List[Dict[str, Any]]] = None,
    ui_blocks: Optional[List[Dict[str, Any]]] = None,
    *,
    sender_type: Optional[ChatSenderType] = None,
    sender_user_id: Optional[str] = None,
    provider_message_id: Optional[str] = None,
    message_id: Optional[str] = None,
    created_at: Optional[datetime] = None,
) -> Optional[ChatMessage]:
    """Append one message, numbered under the chat's row lock.

    idx is MAX + 1, taken while this transaction holds the chat row, so
    writers in different processes (her lines from the event worker,
    Buddy's from a turn, a teammate's from the Inbox) never take the same
    number. The lock is held only for the insert.

    ``content_blocks`` is the canonical Anthropic content array (text +
    tool_use on assistant rows, text + tool_result on user rows). When
    supplied it's the source of truth for history replay; ``content``
    remains as a denormalised prose view. Pre-migration callers that
    pass only ``content`` still work — the column defaults to NULL and
    the loader synthesises a [text] block.

    ``ui_blocks`` (migration 030) is the SpecStream ui_op list emitted
    during an assistant turn. Consumed only by the widget resume path
    to repaint Tiles/Carousels — the LLM never sees this column. Pass
    ``None`` (default) on user turns and on assistant turns without UI.

    The keyword-only fields are for WhatsApp lines (migration 091).
    ``provider_message_id`` is Meta's id for her message and ``message_id``
    our crm_message send record; a repeat of either in the chat inserts
    nothing and returns None. ``created_at`` defaults to when the insert
    ran; her lines pass WhatsApp's own time. A line another workflow took
    is marked after it is saved (``mark_chat_message_taken``).
    """
    try:
        async with db_connection() as conn:
            async with conn.transaction():
                return await insert_chat_message_on_conn(
                    conn,
                    session_id=session_id,
                    role=role,
                    content=content,
                    content_blocks=content_blocks,
                    ui_blocks=ui_blocks,
                    sender_type=sender_type,
                    sender_user_id=sender_user_id,
                    provider_message_id=provider_message_id,
                    message_id=message_id,
                    created_at=created_at,
                )
    except Exception as e:
        logger.error(
            f"Error inserting chat message into session {session_id} "
            f"(role={role.value}): {e}"
        )
        raise


async def insert_chat_message_on_conn(
    conn: asyncpg.Connection,
    session_id: str,
    role: ChatMessageRole,
    content: Optional[str] = None,
    content_blocks: Optional[List[Dict[str, Any]]] = None,
    ui_blocks: Optional[List[Dict[str, Any]]] = None,
    *,
    sender_type: Optional[ChatSenderType] = None,
    sender_user_id: Optional[str] = None,
    provider_message_id: Optional[str] = None,
    message_id: Optional[str] = None,
    created_at: Optional[datetime] = None,
) -> Optional[ChatMessage]:
    """``insert_chat_message`` inside the caller's transaction, for a line
    saved with its crm_message row.

    MUST run in a transaction on ``conn``: the chat's row lock is what keeps
    two writers off one number, and the lock lasts only as long as that
    transaction. The lock and the insert are two statements so the insert's
    snapshot, taken after the lock, sees the line the last holder saved.
    """
    lock_query, lock_values = lock_chat_session_query(session_id)
    query, values = insert_chat_message_query(
        session_id=session_id,
        role=role.value,
        content=content,
        content_blocks_json=(
            json.dumps(content_blocks) if content_blocks is not None else None
        ),
        ui_blocks_json=(json.dumps(ui_blocks) if ui_blocks else None),
        sender_type=sender_type.value if sender_type else None,
        sender_user_id=sender_user_id,
        provider_message_id=provider_message_id,
        message_id=message_id,
        created_at=created_at,
    )
    await conn.execute(lock_query, *lock_values)
    rows = await conn.fetch(query, *values)
    return decode_chat_message(rows[0]) if rows else None


async def mark_chat_message_taken(
    session_id: str, provider_message_id: str, run_id: str
) -> Optional[ChatMessage]:
    """Mark her line (by Meta's id for it) as taken by another workflow's run.

    Buddy's turns skip a taken line. The first run to take it keeps it:
    returns None when another run already took the line, or no such line
    exists. The same run marking again gets the line back.
    """
    query, values = mark_chat_message_taken_query(
        session_id, provider_message_id, run_id
    )
    try:
        rows = await run_parameterized_query(query, values)
        return decode_chat_message(rows[0]) if rows else None
    except Exception as e:
        logger.error(
            f"Error marking line {provider_message_id} taken in session "
            f"{session_id}: {e}"
        )
        raise


async def list_chat_messages_for_session(
    session_id: str, limit: Optional[int] = None
) -> List[ChatMessage]:
    """Return chat messages for a session, oldest-first.

    ``limit=None`` returns the full log (transcript / resume use). Pass
    a positive int to cap to the N most recent messages — used by the
    per-turn LLM-context replay so reads don't grow with conversation
    length. That replay leaves out markers (activity lines) before the
    cap, so they never push a real line out of it; the full log keeps
    them.
    """
    query, values = list_chat_messages_for_session_query(session_id, limit=limit)
    try:
        rows = await run_parameterized_query(query, values)
        messages: List[ChatMessage] = []
        for row in rows or []:
            decoded = decode_chat_message(row)
            if decoded:
                messages.append(decoded)
        return messages
    except Exception as e:
        logger.error(f"Error listing chat messages for session {session_id}: {e}")
        raise


# -- widget-mode channel state mutations (migration 030) --------------------


async def bind_voice_lead_to_chat_session(
    session_id: str, voice_lead_id: str
) -> Optional[ChatSession]:
    """First-time bind of a voice lead to a chat_session.

    Conditioned on ``voice_lead_id IS NULL`` so a concurrent
    /voice/connect can't overwrite an already-bound lead. Returns
    the updated row, or None when the row already had a
    voice_lead_id (caller should reuse the existing lead).
    """
    query, values = set_chat_session_voice_lead_query(session_id, voice_lead_id)
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_session(row) if row else None
    except Exception as e:
        logger.error(
            f"Error binding voice lead {voice_lead_id} to chat_session "
            f"{session_id}: {e}"
        )
        raise


async def flip_chat_session_to_voice(session_id: str) -> Optional[ChatSession]:
    """Flip current_channel CHAT → VOICE.

    Conditioned on the row currently being CHAT. Returns the updated
    row, or None when the precondition failed (409 from caller).
    Used by POST /widget/session/{id}/voice/connect.
    """
    query, values = flip_chat_session_channel_query(
        session_id,
        new_channel=WidgetChannel.VOICE.value,
        expected_channel=WidgetChannel.CHAT.value,
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_session(row) if row else None
    except Exception as e:
        logger.error(f"Error flipping chat_session {session_id} to VOICE: {e}")
        raise


async def flip_chat_session_to_chat(
    session_id: str, voice_lead_id: Optional[str]
) -> Optional[ChatSession]:
    """Flip current_channel VOICE → CHAT. Used as the /voice/end
    rollback path (when end_conversation drain isn't going to happen).

    Conditioned on (current_channel=VOICE AND voice_lead_id matches)
    so a stale callback for an old lead can't clobber a re-attached
    session. voice_lead_id is preserved (the lead is still bound to
    this conversation).

    Pass ``voice_lead_id=None`` for the orphan-state path
    (`current_channel=VOICE` but `voice_lead_id` is NULL) — the query
    builder omits the voice_lead_id predicate when None, so the
    conditional UPDATE still matches the inconsistent row by id +
    current_channel alone.
    """
    query, values = flip_chat_session_channel_query(
        session_id,
        new_channel=WidgetChannel.CHAT.value,
        expected_channel=WidgetChannel.VOICE.value,
        expected_voice_lead_id=voice_lead_id,
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_session(row) if row else None
    except Exception as e:
        logger.error(f"Error flipping chat_session {session_id} to CHAT: {e}")
        raise


# -- agent_session_state ------------------------------------------------------


async def get_agent_session_state(
    chat_session_id: str,
) -> Optional[AgentSessionState]:
    """Read the agent state row for a session. Returns None if absent.

    The runtime treats `data` as opaque — what's inside is determined
    by template-declared reducers.
    """
    query, values = get_agent_session_state_query(chat_session_id)
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_agent_session_state(row) if row else None
    except Exception as e:
        logger.error(f"Error reading agent_session_state for {chat_session_id}: {e}")
        raise


async def upsert_agent_session_state(
    chat_session_id: str,
    data: Dict[str, Any],
) -> Optional[AgentSessionState]:
    """INSERT-or-REPLACE the full data dict for a session.

    Caller is responsible for computing the merged next state via the
    reducer engine. This accessor is a dumb store — keeps merging logic
    pure-Python and easy to test.
    """
    query, values = upsert_agent_session_state_query(
        chat_session_id=chat_session_id,
        data_json=json.dumps(data),
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_agent_session_state(row) if row else None
    except Exception as e:
        logger.error(f"Error upserting agent_session_state for {chat_session_id}: {e}")
        raise


async def upsert_agent_session_state_merge(
    chat_session_id: str,
    patch: Dict[str, Any],
) -> Optional[AgentSessionState]:
    """Shallow top-level MERGE of ``patch`` into the session's data.

    For turn / drain writers: persists only the keys the caller owns
    (reducer-built state, sans the client-context keys) so it never clobbers
    a concurrent ``/context`` push. See ``strip_client_context_keys``.
    """
    query, values = upsert_agent_session_state_merge_query(
        chat_session_id=chat_session_id,
        patch_json=json.dumps(patch),
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_agent_session_state(row) if row else None
    except Exception as e:
        logger.error(f"Error merging agent_session_state for {chat_session_id}: {e}")
        raise


async def merge_client_context(
    chat_session_id: str,
    *,
    state_patch: Dict[str, Any],
    facts_patch: Optional[Dict[str, Any]],
    revision: Optional[int],
    replace_facts: bool,
) -> Optional[AgentSessionState]:
    """Atomically merge a client-context patch (lock-free, clobber-free).

    Top-level state keys overlay; the ``_client_context`` facts namespace is
    deep-merged (or replaced when ``replace_facts``); ``revision`` is the
    monotonic guard. ``facts_patch is None`` => the namespace is left
    untouched (e.g. a state-only ``merge='replace'`` push must not wipe
    facts). Returns the updated row, or ``None`` when a stale revision was
    skipped (caller treats that as ``applied=false``).
    """
    touch_facts = facts_patch is not None
    top_patch: Dict[str, Any] = dict(state_patch)
    if touch_facts:
        # Included so the first-INSERT row is complete; the UPDATE branch
        # recomputes _client_context via jsonb_set (see the query docstring).
        # Literals (not an import) keep the DB layer free of the agent module;
        # source of truth is chat/client_context.py.
        top_patch["_client_context"] = facts_patch
    if revision is not None:
        top_patch["_client_context_rev"] = revision

    query, values = merge_client_context_query(
        chat_session_id=chat_session_id,
        top_patch_json=json.dumps(top_patch),
        facts_patch_json=json.dumps(facts_patch or {}),
        revision=revision,
        replace_facts=replace_facts,
        touch_facts=touch_facts,
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_agent_session_state(row) if row else None
    except Exception as e:
        logger.error(f"Error merging client context for {chat_session_id}: {e}")
        raise


# -- chat_turn_metrics (migration 032) --------------------------------------


async def record_chat_turn_metrics(
    session_id: str,
    idx: int,
    *,
    ttft_ms: Optional[float],
    ttfui_ms: Optional[float],
    ttlui_ms: Optional[float],
    total_ms: Optional[float],
    ui_ops: int,
    ui_dropped: int,
    healer_applied: int,
    tool_calls: int,
    prose_chars: int,
    ui_chars: int,
    status: Optional[str],
    phase: str,
    drops: Optional[List[Dict[str, Any]]] = None,
) -> Optional[ChatTurnMetrics]:
    """Upsert one turn's structural metrics, keyed by the assistant idx.

    Mirrors the router's ``[CHAT_METRICS]`` log line into a joinable row,
    plus the per-drop evidence array (``drops``, migration 041). The
    caller (router stream ``finally``) treats this as best-effort — it wraps
    the call so a write failure never affects the turn. Per accessor
    convention this still logs + re-raises; the router swallows.
    """
    query, values = record_chat_turn_metrics_query(
        session_id,
        idx,
        ttft_ms=ttft_ms,
        ttfui_ms=ttfui_ms,
        ttlui_ms=ttlui_ms,
        total_ms=total_ms,
        ui_ops=ui_ops,
        ui_dropped=ui_dropped,
        healer_applied=healer_applied,
        tool_calls=tool_calls,
        prose_chars=prose_chars,
        ui_chars=ui_chars,
        status=status,
        phase=phase,
        drops_json=json.dumps(drops) if drops else None,
    )
    try:
        result = await run_parameterized_query(query, values)
        row = result[0] if result else None
        return decode_chat_turn_metrics(row) if row else None
    except Exception as e:
        logger.error(
            f"Error recording chat turn metrics (session={session_id}, idx={idx}): {e}"
        )
        raise


async def list_chat_turn_metrics_for_session(
    session_id: str,
) -> List[ChatTurnMetrics]:
    """All turn metrics for a session, ordered by idx — the transcript join."""
    query, values = list_chat_turn_metrics_for_session_query(session_id)
    try:
        rows = await run_parameterized_query(query, values)
        metrics: List[ChatTurnMetrics] = []
        for row in rows or []:
            decoded = decode_chat_turn_metrics(row)
            if decoded:
                metrics.append(decoded)
        return metrics
    except Exception as e:
        logger.error(f"Error listing chat turn metrics for session {session_id}: {e}")
        raise
