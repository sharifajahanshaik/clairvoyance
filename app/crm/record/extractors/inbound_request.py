"""inbound.request — a phone call ringing on a merchant's number, as an
in-memory workflow sees it (docs/crm/proposals/in-memory-workflows.md).

This topic is never recorded as an event: Buddy hands these facts straight
to outreach's start_in_memory while the call rings, and the entry consumer
ignores the topic (outreach/inmemory.py IN_MEMORY_TOPICS). It is declared
here so a plan's door on it is checked like any other door at publish —
its `where` and the facts its squares name come only from these fields.

The fixture under tests/crm/fixtures/inbound-call/ is the payload Buddy
builds from the provider's answer request.
"""

from typing import Any, Dict, List

from app.crm.record.extractors.engine import Deriver
from app.crm.record.schemas import CatalogEntry, CatalogField

SOURCE = "inbound-call"
GROUP = "Calls"
TOPIC_INBOUND_REQUEST = "inbound.request"


def _f(path: str, type: str, label: str, **flags: Any) -> CatalogField:
    """One declared field; flags mirror CatalogField's keywords."""
    return CatalogField(path=path, type=type, label=label, **flags)  # type: ignore[arg-type]


DERIVERS: Dict[str, Deriver] = {}

ENTRIES: List[CatalogEntry] = [
    CatalogEntry(
        source=SOURCE,
        topic=TOPIC_INBOUND_REQUEST,
        label="Inbound call request",
        group=GROUP,
        layer="code",
        # Nothing ends a run on a call that is still ringing: the call's
        # outcome arrives later, as call.completed.
        goalable=False,
        fields=[
            # The merchant's number that was dialled: what a door picks its
            # calls by. Text, not phone — it is the merchant's line, never
            # the person the run is about.
            _f("payload.to_number", "text", "Number called"),
            _f("payload.from_number", "phone", "Caller", identity="phone"),
            _f(
                "payload.customer_name",
                "text",
                "Caller name",
                identity="name",
                variable=True,
            ),
            _f("payload.call_id", "text", "Call id"),
        ],
    )
]

__all__ = ["SOURCE", "ENTRIES", "DERIVERS", "TOPIC_INBOUND_REQUEST"]
