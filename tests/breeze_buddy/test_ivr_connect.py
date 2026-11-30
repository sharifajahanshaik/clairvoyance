"""
Tests for the IVR template ``connect`` action.

A ``connect`` option hands the call from an IVR (flow.mode=ivr) template to
another template's voice agent on the same call and lead. What must hold:

- the option shape: ``target_template_id`` is required and must be a UUID;
- an allowed target stages a hand-off (``PendingAgentTransfer``) and records
  the caller's choice on the lead, without finalising the call;
- on an INBOUND call the target's full inbound checks run (rate limit
  included); a block ends the call with its message and BLOCKED_REJECT, and an
  error in the checks is a NO (fail closed); an OUTBOUND call skips them;
- a target that can never take the call (IVR template, inactive, another
  merchant) ends it with IVR_ERROR, not a retryable outcome;
- ``run()`` returns the hand-off and leaves the socket open; any other ending
  still finalises as before.

Loader, policy, accessors and TTS are patched: nothing touches Postgres,
Redis or a telephony provider.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, Optional
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

# dispatch must import first: managers.calls and dispatch.worker import each
# other, and only this order resolves it (see tests/breeze_buddy/test_vobiz_inbound.py).
from app.ai.voice.agents.breeze_buddy import dispatch as _dispatch  # noqa: F401
from app.ai.voice.agents.breeze_buddy.ivr import walker as walker_mod
from app.ai.voice.agents.breeze_buddy.services.inbound_policy import PolicyResult
from app.ai.voice.agents.breeze_buddy.template.types import IvrAction, IvrOption
from app.schemas import CallDirection, InboundBlockAction, LeadCallTracker

TARGET_ID = str(uuid.uuid4())
MERCHANT = "merchant-1"
RESELLER = "reseller-1"


def _lead(direction: CallDirection = CallDirection.INBOUND) -> LeadCallTracker:
    return LeadCallTracker(
        id=str(uuid.uuid4()),
        reseller_id=RESELLER,
        merchant_id=MERCHANT,
        template="menu",
        payload={"customer_mobile_number": "+919876543210"},
        metaData={},
        call_direction=direction,
        call_id="call-1",
    )


def _target(**overrides: Any) -> SimpleNamespace:
    fields = dict(
        id=TARGET_ID,
        name="support-agent",
        is_active=True,
        reseller_id=RESELLER,
        merchant_id=MERCHANT,
        flow={"mode": "direct", "system_prompt": "hi", "functions": []},
        supported_channels=["voice"],
    )
    fields.update(overrides)
    return SimpleNamespace(**fields)


def _walker(lead: LeadCallTracker) -> walker_mod.IvrWalker:
    agent = SimpleNamespace(
        ws=object(),
        stream_sid="stream-1",
        provider="plivo",
        lead=lead,
        errors=[],
        template=SimpleNamespace(
            name="menu",
            id=str(uuid.uuid4()),
            flow={
                "mode": "ivr",
                "initial_node": "main",
                "nodes": {
                    "main": {
                        "name": "main",
                        "prompt": "Press 1 for support.",
                        "options": [
                            {
                                "digit": "1",
                                "action": "connect",
                                "target_template_id": TARGET_ID,
                            }
                        ],
                    }
                },
            },
        ),
        configurations=None,
        accounts=None,
        call_sid="call-1",
        greeting_text=None,
        prior_generation_messages=[],
    )
    walker = walker_mod.IvrWalker(agent)  # type: ignore[arg-type]
    walker._play = AsyncMock(return_value=0.0)  # type: ignore[method-assign]
    return walker


def _played(walker: walker_mod.IvrWalker) -> AsyncMock:
    play = walker._play
    assert isinstance(play, AsyncMock)
    return play


def _meta(lead: LeadCallTracker) -> dict:
    assert lead.metaData is not None
    return lead.metaData


def _option(**overrides: Any) -> IvrOption:
    fields: dict = dict(
        digit="1",
        action="connect",
        label="Support",
        target_template_id=TARGET_ID,
        message="Connecting you now.",
    )
    fields.update(overrides)
    return IvrOption(**fields)


@pytest.fixture
def patched(monkeypatch):
    """Loader returns _target(); policy has a config and allows; DB writes inert."""
    state = SimpleNamespace(
        target=_target(),
        policy=PolicyResult(allowed=True),
        config=SimpleNamespace(template="support-agent"),
        policy_calls=[],
        policy_error=None,
    )

    async def load_template(self, reseller_id, template_id, call_payload=None):
        return state.target, {"customer_mobile_number": "+919876543210"}

    async def get_config(template_id):
        return state.config

    async def check(config, caller, skip_rate_limit=False):
        state.policy_calls.append((config, caller, skip_rate_limit))
        if state.policy_error:
            raise state.policy_error
        return state.policy

    monkeypatch.setattr(walker_mod.FlowConfigLoader, "load_template", load_template)
    monkeypatch.setattr(walker_mod, "validate_template_compat", lambda t: None)
    monkeypatch.setattr(
        walker_mod, "get_call_execution_config_by_template_id", get_config
    )
    monkeypatch.setattr(walker_mod, "check_inbound_policy", check)
    monkeypatch.setattr(
        walker_mod, "update_lead_call_completion_details", AsyncMock(return_value=None)
    )
    return state


# ── option shape ─────────────────────────────────────────────────────────────


def test_connect_option_requires_a_target():
    with pytest.raises(ValidationError, match="target_template_id is required"):
        IvrOption(digit="1", action="connect")


def test_connect_option_target_must_be_a_uuid():
    with pytest.raises(ValidationError, match="is not a UUID"):
        IvrOption(digit="1", action="connect", target_template_id="support")


def test_connect_option_valid():
    option = _option()
    assert option.action == IvrAction.CONNECT
    assert option.target_template_id == TARGET_ID


# ── connect decisions ────────────────────────────────────────────────────────


async def test_inbound_allowed_runs_full_checks_and_stages_handoff(patched):
    lead = _lead(CallDirection.INBOUND)
    walker = _walker(lead)

    kind, target = await walker._apply_option(_option())

    assert (kind, target) == (walker_mod._CONNECT, None)
    # Full checks: the rate limit is NOT skipped, and the caller is the lead's phone.
    assert patched.policy_calls == [(patched.config, "+919876543210", False)]
    assert walker.handoff is not None
    assert walker.handoff.template is patched.target
    assert "pressed 1 (Support)" in walker.handoff.handoff_messages[0]["content"]
    assert _meta(lead)["ivr_choice"] == {
        "digit": "1",
        "label": "Support",
        "target_template_id": TARGET_ID,
        "target_template": "support-agent",
    }
    _played(walker).assert_awaited_once_with("Connecting you now.", wait=True)


async def test_outbound_skips_inbound_checks(patched):
    walker = _walker(_lead(CallDirection.OUTBOUND))

    kind, _ = await walker._apply_option(_option())

    assert kind == walker_mod._CONNECT
    assert patched.policy_calls == []
    assert walker.handoff is not None


async def test_target_without_config_is_allowed(patched):
    patched.config = None
    walker = _walker(_lead())

    kind, _ = await walker._apply_option(_option())

    assert kind == walker_mod._CONNECT
    assert patched.policy_calls == []


async def test_inbound_blocked_ends_with_block_message(patched):
    patched.policy = PolicyResult(
        allowed=False,
        action=InboundBlockAction.REJECT,
        message="We are closed now.",
        reason="outside_business_hours",
    )
    lead = _lead()
    walker = _walker(lead)

    kind, _ = await walker._apply_option(_option())

    assert kind == walker_mod._END
    assert walker.handoff is None
    assert lead.outcome == walker_mod.BLOCKED_OUTCOME
    assert _meta(lead)["block_reason"] == "outside_business_hours"
    assert _meta(lead)["blocked_template_id"] == TARGET_ID
    assert "ivr_choice" not in _meta(lead)
    # The block message is spoken; the connect message is not.
    _played(walker).assert_awaited_once_with("We are closed now.", wait=True)


async def test_check_error_fails_closed(patched):
    patched.policy_error = RuntimeError("redis down")
    lead = _lead()
    walker = _walker(lead)

    kind, _ = await walker._apply_option(_option())

    assert kind == walker_mod._END
    assert walker.handoff is None
    assert lead.outcome == walker_mod.IVR_ERROR_OUTCOME


async def test_load_failure_ends_with_ivr_error(patched, monkeypatch):
    async def missing(self, reseller_id, template_id, call_payload=None):
        raise ValueError("No template found")

    monkeypatch.setattr(walker_mod.FlowConfigLoader, "load_template", missing)
    lead = _lead()
    walker = _walker(lead)

    kind, _ = await walker._apply_option(_option())

    assert kind == walker_mod._END
    assert lead.outcome == walker_mod.IVR_ERROR_OUTCOME
    _played(walker).assert_awaited_once_with(
        walker_mod.CONNECT_FAILED_MESSAGE, wait=True
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"flow": {"mode": "ivr", "initial_node": "m", "nodes": {}}},
        {"is_active": False},
        {"merchant_id": "other-merchant"},
        {"reseller_id": "other-reseller"},
        {"supported_channels": ["chat"]},
    ],
    ids=["ivr-target", "inactive", "other-merchant", "other-reseller", "chat-only"],
)
async def test_unusable_target_is_refused(patched, overrides):
    patched.target = _target(**overrides)
    lead = _lead()
    walker = _walker(lead)

    kind, _ = await walker._apply_option(_option())

    assert kind == walker_mod._END
    assert walker.handoff is None
    assert lead.outcome == walker_mod.IVR_ERROR_OUTCOME
    # Refused before any inbound check runs.
    assert patched.policy_calls == []


# ── run(): hand-off vs ending ────────────────────────────────────────────────


def _run_ready(walker: walker_mod.IvrWalker, monkeypatch) -> AsyncMock:
    async def voice(cfg):
        return SimpleNamespace(credential_id=None)

    monkeypatch.setattr(walker_mod, "resolve_voice_config", voice)
    finalize = AsyncMock(return_value=None)
    walker._finalize_and_close = finalize  # type: ignore[method-assign]
    return finalize


async def test_run_returns_handoff_without_finalising(patched, monkeypatch):
    walker = _walker(_lead())
    finalize = _run_ready(walker, monkeypatch)
    handoff = SimpleNamespace(template=patched.target)

    async def walk(flow) -> str:
        walker.transcript.append({"role": "user", "content": "Pressed 1"})
        walker.handoff = handoff  # type: ignore[assignment]
        return "agent"

    walker._walk = walk  # type: ignore[method-assign]

    result: Optional[Any] = await walker.run()

    assert result is handoff
    finalize.assert_not_awaited()
    messages = walker.agent.prior_generation_messages
    assert {"role": "user", "content": "Pressed 1"} in messages
    assert messages[-1]["role"] == "system"
    assert "support-agent" in messages[-1]["content"]


async def test_run_without_handoff_still_finalises(patched, monkeypatch):
    walker = _walker(_lead())
    finalize = _run_ready(walker, monkeypatch)

    async def walk(flow) -> str:
        return "customer"

    walker._walk = walk  # type: ignore[method-assign]

    assert await walker.run() is None
    finalize.assert_awaited_once_with(call_ended_by="customer")
