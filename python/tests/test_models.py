from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from baid.models import (
    ErrorBody,
    RecallRequest,
    RecallResponse,
    RememberRequest,
    RememberResponse,
    StaleWrite,
)


def test_recall_response_accepts_unknown_fields_and_cache_values() -> None:
    r = RecallResponse.model_validate(
        {
            "items": [
                {
                    "id": "m1",
                    "text": "Acme renews on 1 March 2027.",
                    "score": 0.9,
                    "tokens": 9,
                    "entities": ["acme"],
                    "as_of": None,
                    "source": "bolt",
                    "added_later": True,
                }
            ],
            "tokens": 9,
            "dropped": 0,
            "cache": "warm",
            "also_added_later": 1,
        }
    )
    assert r.cache == "warm"
    assert r.items[0].as_of is None
    assert r.age_ms is None


def test_remember_response_findings_default_to_empty_when_omitted() -> None:
    r = RememberResponse.model_validate(
        {"id": "f1", "entities": ["acme"], "version": None, "replayed": False}
    )
    assert (r.stale_writes, r.stale_reads, r.unchecked) == ([], [], [])
    assert r.version is None


def test_remember_response_version_is_required_even_though_it_may_be_null() -> None:
    with pytest.raises(ValidationError):
        RememberResponse.model_validate({"id": "f1", "entities": [], "replayed": False})


def test_stale_write_error_body_carries_the_changed_entities() -> None:
    body = ErrorBody.model_validate(
        {
            "error": {
                "code": "stale_write",
                "message": "acme changed since this session last read it",
                "retryable": False,
                "stale_writes": [{"entity": "acme", "seen": 3, "latest": 7, "by": "planner-1"}],
            }
        }
    )
    assert body.error.stale_writes == [StaleWrite(entity="acme", seen=3, latest=7, by="planner-1")]
    assert body.error.stale_reads == []


def test_error_body_accepts_a_code_this_sdk_does_not_know() -> None:
    body = ErrorBody.model_validate(
        {"error": {"code": "quota_exceeded", "message": "over quota", "retryable": True}}
    )
    assert (body.error.code, body.error.retryable) == ("quota_exceeded", True)


def test_requests_refuse_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        RecallRequest.model_validate({"session_id": "s", "query": "q", "tenant": "acme"})


def test_requests_refuse_times_without_an_offset() -> None:
    # RFC 3339 needs an offset; a naive time would be read in the server's zone.
    with pytest.raises(ValidationError):
        RememberRequest(session_id="s", text="t", as_of=datetime(2026, 11, 17, 10))


def test_requests_leave_out_unset_fields() -> None:
    r = RememberRequest(
        session_id="s", text="t", as_of=datetime(2026, 11, 17, 10, tzinfo=timezone.utc)
    )
    assert r.model_dump(mode="json", exclude_none=True) == {
        "session_id": "s",
        "text": "t",
        "as_of": "2026-11-17T10:00:00Z",
    }


def test_models_are_immutable() -> None:
    r = RecallRequest(session_id="s", query="q")
    with pytest.raises(ValidationError):
        r.query = "other"  # type: ignore[misc]
