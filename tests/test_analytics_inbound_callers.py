"""Tests for the inbound caller counts on the call-based analytics summary.

The ungrouped summary and the per-day trend return ``unique_callers``
(distinct caller numbers on INBOUND rows) and ``answered_callers`` (callers
with more finished calls than NO_ANSWER calls, where a call the platform
refused is not a finished call).
The console uses them for the Inbound view, where ``request_id`` cannot
identify a customer.
"""

from __future__ import annotations

from typing import Any

import app.database.accessor.breeze_buddy.analytics.analytics as accessor
from app.ai.voice.agents.breeze_buddy.services.inbound_policy import (
    CAPACITY_REJECTED_OUTCOME,
)
from app.database.queries.breeze_buddy.analytics.analytics import (
    get_analytics_summary_query,
    get_analytics_trends_query,
)


def test_summary_and_trends_queries_return_caller_counts():
    summary_query, _ = get_analytics_summary_query({})
    trends_query, _ = get_analytics_trends_query({})
    for query in (summary_query, trends_query):
        assert "as unique_callers" in query
        assert "as answered_callers" in query
        for refused in (
            "BLOCKED_REJECT",
            "BLOCKED_REDIRECT",
            CAPACITY_REJECTED_OUTCOME,
        ):
            assert f"'{refused}'" in query


async def test_summary_accessor_passes_caller_counts(monkeypatch):
    row: Any = {
        "total_calls": 1892,
        "outbound_calls": 0,
        "inbound_calls": 1892,
        "completed_calls": 1892,
        "failed_calls": 0,
        "average_duration": 61.1,
        "total_templates": 2,
        "total_shops": 1,
        "unique_callers": 1182,
        "answered_callers": 1137,
        "outcome_breakdown": {"NO_ANSWER": 95},
    }

    async def fake_reader_query(*_):
        return [row]

    monkeypatch.setattr(accessor, "run_reader_query", fake_reader_query)
    summary = await accessor.get_summary_analytics_from_db({})
    assert summary["unique_callers"] == 1182
    assert summary["answered_callers"] == 1137


async def test_summary_accessor_empty_result_has_zero_callers(monkeypatch):
    async def fake_reader_query(*_):
        return []

    monkeypatch.setattr(accessor, "run_reader_query", fake_reader_query)
    summary = await accessor.get_summary_analytics_from_db({})
    assert summary["unique_callers"] == 0
    assert summary["answered_callers"] == 0
