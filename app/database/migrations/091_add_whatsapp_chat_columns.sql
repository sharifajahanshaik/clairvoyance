-- 091: buddy — WhatsApp chats in Buddy's chat tables.
-- Owner: buddy, except the last section (outreach's exit reasons).
--
-- The inbox keeps a WhatsApp chat in chat_session / chat_message (090
-- dropped the thread tables). A chat is one customer on one of our numbers;
-- its lines come from her, Buddy, a teammate and the workflow. The
-- workflow's agent node holds the chat for the whole session and copies its
-- agent and settings into the chat's metadata, so a WhatsApp chat has no
-- template. Buddy's reply runs on the API pods: a pod claims the chat on
-- chat_session itself (turn_claim, turn_claimed_until). No table stores a
-- reply request: what Buddy owes is read from her lines.
--
-- Every new column is nullable, except turn_claim (0 on every row), and
-- website and widget rows keep NULLs. Vocabulary (sender_type) lives in
-- code, with no CHECK (the migration-027 scar).
--
-- Locks: this file runs in one transaction, so it cannot build an index
-- CONCURRENTLY. Each ALTER holds its table's ACCESS EXCLUSIVE lock until the
-- file commits, so chat_message's two unique indexes build while the
-- migration holds that lock, and website chat waits for the build. The
-- chat_session CHECKs are added NOT VALID so they add no scan under that
-- lock: every existing row passes them (see each), and new and updated rows
-- are checked as usual.
--
-- lock_timeout (first statement) makes the file give up after 5s waiting
-- for a lock, say behind a long read on crm_workflow_enrollment (taken
-- last), instead of holding website chat's tables locked while it waits;
-- nothing is applied then, and the file can simply be run again (086).


SET LOCAL lock_timeout = '5s';


-- ===========================================================================
-- chat_session
-- ===========================================================================

-- binding_id        our number (crm_channel_binding).
-- customer_id       her customer (crm_customer).
-- customer_address  her id on the channel: her phone in E.164, or Meta's
--                   business-scoped user id when WhatsApp withholds it.
-- enrollment_id     the run whose agent node holds the chat (the node stamps
--                   it on entry). The once-a-minute reconciler checks the
--                   chat against its run.
-- No foreign keys: connectivity, identity and outreach own those tables,
-- and a reference from buddy's table would import the boundary into the DDL
-- (the 050 precedent).
--
-- Who answers is read from status, assignee_user_id and waiting_since, never
-- stored as a word:
-- assignee_user_id   the teammate holding the chat (users.id is VARCHAR).
-- waiting_since      when Buddy asked for a person; NULL otherwise.
-- answered_upto_idx  the last of her lines already handled: what Buddy owes
--                    her is after it.
ALTER TABLE chat_session
    ADD COLUMN binding_id uuid,
    ADD COLUMN customer_id uuid,
    ADD COLUMN customer_address text,
    ADD COLUMN enrollment_id uuid,
    ADD COLUMN assignee_user_id text,
    ADD COLUMN waiting_since timestamptz,
    ADD COLUMN answered_upto_idx integer;

-- The claim: at most one reply runs for a chat. An API pod claims the chat
-- in one conditional update that passes only while the chat is open and no
-- live claim holds it.
-- turn_claim          the claim number, one more per claim. The reply
--                     renews, saves and releases only under its own number,
--                     so a pod that stalled past its hold and lost the chat
--                     to a newer claim writes nothing.
-- turn_claimed_until  the hold, normally 60 s, renewed while the reply runs
--                     and cleared by the release. NULL or past: no reply is
--                     running, and the next claim takes the chat.
-- integer, not smallint: the number only grows, one per claim, for as long
-- as the chat is open. The constant default is kept in the catalog, so
-- adding the NOT NULL column rewrites no rows.
ALTER TABLE chat_session
    ADD COLUMN turn_claim integer NOT NULL DEFAULT 0,
    ADD COLUMN turn_claimed_until timestamptz;

-- A WhatsApp chat has no template: its agent is in metadata. A template
-- purge reaches only the chats that name the template, so it never deletes
-- a WhatsApp chat. Website and widget chats still always name one, and
-- their readers rely on it; every existing row does (the column was NOT
-- NULL), so existing rows pass.
ALTER TABLE chat_session
    ALTER COLUMN template_id DROP NOT NULL,
    ADD CONSTRAINT chat_session_web_has_template
    CHECK (channel <> 'web' OR template_id IS NOT NULL) NOT VALID;

-- Every reply and Inbox read is scoped to the shop, so a chat on any
-- channel but the website names its merchant. Every row before this one is
-- 'web' (087's default; nothing writes channel yet), so existing rows pass.
ALTER TABLE chat_session
    ADD CONSTRAINT chat_session_non_web_has_merchant
    CHECK (channel = 'web' OR merchant_id IS NOT NULL) NOT VALID;

-- ...and its number and her id: a NULL would escape the one-open-chat index.
ALTER TABLE chat_session
    ADD CONSTRAINT chat_session_non_web_has_binding_and_address
    CHECK (
        channel = 'web'
        OR (binding_id IS NOT NULL AND customer_address IS NOT NULL)
    ) NOT VALID;

-- Her id is normalized at the writer; the format is checked here. Existing
-- rows have none, so they pass.
ALTER TABLE chat_session
    ADD CONSTRAINT chat_session_customer_address_format
    CHECK (
        customer_address IS NULL
        OR customer_address ~ '^(\+[1-9][0-9]{6,14}|[A-Z]{2}\.[A-Za-z0-9]{1,128})$'
    ) NOT VALID;

-- resolved: a teammate resolved the chat after a handoff.
-- expired: the session ran out, her last message older than the agent
-- node's expire_after_minutes (by default the channel's window).
-- Dropped and re-added as 087 did; every value 087 allowed is still allowed,
-- so existing rows pass.
ALTER TABLE chat_session
    DROP CONSTRAINT IF EXISTS chat_session_ended_reason_check,
    ADD CONSTRAINT chat_session_ended_reason_check
    CHECK (
        ended_reason IS NULL
        OR ended_reason IN (
            'user_ended',
            'idle_timeout',
            'window_closed',
            'taken_over',
            'binding_changed',
            'resolved',
            'expired'
        )
    ) NOT VALID;

-- One open chat per customer on one of our numbers: her next message lands
-- in it, and two event workers saving her lines at once cannot open two.
-- Ending the chat frees the slot for the next one.
CREATE UNIQUE INDEX chat_session_open_channel_chat_uq
    ON chat_session (merchant_id, binding_id, customer_address)
    WHERE binding_id IS NOT NULL AND status <> 'ENDED';


-- ===========================================================================
-- chat_message
-- ===========================================================================

-- sender_type          who wrote the line: customer · bot · human ·
--                      workflow · activity. role stays user | assistant for
--                      the chat engine.
-- sender_user_id       the teammate behind a human line or a marker.
-- provider_message_id  Meta's id for her message, so a repeated webhook
--                      saves one line.
-- message_id           our send record in crm_message, for a line we sent.
-- taken_by_run         the other workflow's run that took this message of
--                      hers (a tap, a quote, an answer its wait took).
--                      Buddy's replies skip such lines.
-- No foreign keys: connectivity owns crm_message and outreach the runs.
ALTER TABLE chat_message
    ADD COLUMN sender_type text,
    ADD COLUMN sender_user_id text,
    ADD COLUMN provider_message_id text,
    ADD COLUMN message_id uuid,
    ADD COLUMN taken_by_run uuid;

-- One line per Meta message per chat...
CREATE UNIQUE INDEX chat_message_provider_message_uq
    ON chat_message (session_id, provider_message_id)
    WHERE provider_message_id IS NOT NULL;

-- ...and one per send record.
CREATE UNIQUE INDEX chat_message_message_uq
    ON chat_message (session_id, message_id)
    WHERE message_id IS NOT NULL;


-- ===========================================================================
-- crm_workflow_enrollment (outreach)
-- ===========================================================================

-- exit_reason gains 'reply_failed': a chat run ends this way when Buddy's
-- reply failed for good and its agent node has handoff off (the merchant
-- chose no team). The reasons are a closed enum, so the CHECK is amended as
-- 063 did, never dropped. NOT VALID: every existing row passes the wider
-- list, so the swap adds no scan under the lock.
ALTER TABLE crm_workflow_enrollment
    DROP CONSTRAINT crm_workflow_enrollment_exit_reason_ck;

ALTER TABLE crm_workflow_enrollment
    ADD CONSTRAINT crm_workflow_enrollment_exit_reason_ck
    CHECK (exit_reason IN ('goal_met', 'timed_out', 'withdrawn',
                           'ejected', 'completed', 'converted_elsewhere',
                           'reply_failed')) NOT VALID;
