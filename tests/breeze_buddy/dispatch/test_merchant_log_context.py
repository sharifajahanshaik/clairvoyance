"""A dispatch worker handles lead after lead in one task: one lead's merchant
must not tag the next lead's log lines."""

import pytest

from app.ai.voice.agents.breeze_buddy.dispatch.worker import Worker
from app.core.logger.context import (
    clear_log_context,
    get_log_context,
    set_log_context,
    update_log_context,
)


@pytest.fixture(autouse=True)
def _clean_log_context():
    clear_log_context()
    yield
    clear_log_context()


def test_merchant_merges_into_existing_context():
    set_log_context(call_sid="c1")
    update_log_context(merchant_id="nammayatri", lead_id="l1")
    assert get_log_context() == {
        "call_sid": "c1",
        "merchant_id": "nammayatri",
        "lead_id": "l1",
    }


async def test_worker_does_not_leak_merchant_to_next_lead(monkeypatch):
    worker = Worker("w-test")
    leads = iter(["l1", "l2"])
    seen = []

    async def pop():
        return next(leads)

    async def noop(*_):
        return None

    async def not_disabled():
        return False

    async def dispatch(lead_id, _session):
        seen.append(get_log_context())
        if lead_id == "l1":
            update_log_context(merchant_id="m1", lead_id=lead_id)

    monkeypatch.setattr(worker, "_dispatch_globally_disabled", not_disabled)
    monkeypatch.setattr(worker, "_pop_ready", pop)
    monkeypatch.setattr(worker, "_rpush_processing", noop)
    monkeypatch.setattr(worker, "_lrem_processing", noop)
    monkeypatch.setattr(worker, "_dispatch", dispatch)

    # A worker-level field set before any lead must survive every lead.
    set_log_context(worker="w-test")
    await worker._iteration(None)
    await worker._iteration(None)

    # Lead 2 starts with only the worker's field: no merchant/lead of lead 1.
    assert seen == [{"worker": "w-test"}, {"worker": "w-test"}]
    assert get_log_context() == {"worker": "w-test"}
