import pytest

from baid import errors
from baid.models import KNOWN_ERROR_CODES, ErrorDetail, StaleWrite


def test_every_error_code_maps_to_its_own_exception() -> None:
    assert set(errors.ERROR_TYPES) == KNOWN_ERROR_CODES
    kinds = list(errors.ERROR_TYPES.values())
    assert len(set(kinds)) == len(kinds), "two codes share one exception"
    assert errors.BaidError not in kinds
    assert errors.BaidUnavailable not in kinds
    assert all(issubclass(k, errors.BaidError) for k in kinds)


@pytest.mark.parametrize("code", sorted(KNOWN_ERROR_CODES))
def test_error_from_body_builds_the_mapped_exception(code: str) -> None:
    e = errors.error_from_body(418, ErrorDetail(code=code, message="m", retryable=False))
    assert type(e) is errors.ERROR_TYPES[code]
    assert (e.code, e.message, e.retryable, e.status) == (code, "m", False, 418)


def test_unknown_code_is_a_plain_baid_error_that_keeps_the_retry_flag() -> None:
    e = errors.error_from_body(503, ErrorDetail(code="warming_up", message="later", retryable=True))
    assert type(e) is errors.BaidError
    assert (e.code, e.retryable) == ("warming_up", True)


def test_budget_too_small_is_also_an_invalid_argument() -> None:
    assert issubclass(errors.BudgetTooSmall, errors.InvalidArgument)


def test_stale_write_error_lists_every_changed_entity_once() -> None:
    w = StaleWrite(entity="acme", seen=1, latest=4, by="writer-1")
    r1 = StaleWrite(entity="policy", seen=2, latest=5, by="writer-2")
    r2 = StaleWrite(entity="acme", seen=1, latest=4, by="writer-1")
    e = errors.error_from_body(
        409,
        ErrorDetail(
            code="stale_write",
            message="changed",
            retryable=False,
            stale_writes=[w],
            stale_reads=[r1, r2],
        ),
    )
    assert isinstance(e, errors.StaleWriteError)
    assert e.stale_writes == [w]
    assert e.stale_reads == [r1, r2]
    assert e.entities == ["acme", "policy"]


def test_unavailable_is_retryable_and_says_there_was_no_answer() -> None:
    e = errors.BaidUnavailable("could not reach BAiD")
    assert (e.code, e.retryable, e.status) == ("baid_unavailable", True, None)
    assert str(e) == "baid_unavailable (no response): could not reach BAiD"
