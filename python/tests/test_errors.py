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


def refusal(*findings: StaleWrite) -> errors.StaleWriteError:
    return errors.StaleWriteError(
        "stale_write", "m", retryable=False, status=409, stale_writes=[*findings], stale_reads=[]
    )


def pending(entity: str, expires_in_ms: int, latest: int = 2) -> StaleWrite:
    return StaleWrite(
        entity=entity,
        seen=1,
        latest=latest,
        by="coder-1",
        pending=True,
        expires_in_ms=expires_in_ms,
    )


def test_a_refusal_is_pending_only_if_every_finding_is() -> None:
    confirmed = StaleWrite(entity="b", seen=1, latest=2, by="coder-1")
    assert refusal(pending("a", 100)).pending
    assert not refusal(pending("a", 100), confirmed).pending
    assert not refusal(confirmed).pending
    assert not refusal().pending


def test_backoff_is_zero_when_not_pending() -> None:
    confirmed = StaleWrite(entity="b", seen=1, latest=2, by="coder-1")
    assert [refusal(confirmed).backoff(a) for a in (1, 5, 20)] == [0.0, 0.0, 0.0]


def test_backoff_doubles_from_10_ms_with_jitter_up_to_a_second() -> None:
    e = refusal(pending("a", 2_000), pending("b", 7_500))
    for attempt in range(1, 8):
        top = 0.01 * 2 ** (attempt - 1)
        for _ in range(50):
            assert top / 2 <= e.backoff(attempt) <= top
    worst = sum(0.01 * 2 ** (a - 1) for a in range(1, 8))
    assert worst < 1.3
    # 10 ms doubled seven times would be 1.28 s: from then on, 0.5 to 1 s...
    for attempt in (8, 9, 30):
        for _ in range(50):
            assert 0.5 <= e.backoff(attempt) <= 1.0


def test_backoff_waits_for_the_reservation_when_the_same_one_blocks_again() -> None:
    # A reservation still pending a second later: its holder most likely stopped.
    before = refusal(pending("a", 2_600, latest=7))
    again = refusal(pending("a", 2_000, latest=7), pending("b", 7_500, latest=9))
    assert again.backoff(8, previous=before) == 7.5
    assert again.backoff(30, previous=before) == 7.5
    # Earlier attempts keep doubling, whatever the previous refusal was.
    assert again.backoff(1, previous=before) <= 0.01


def test_backoff_keeps_to_a_second_when_each_refusal_is_a_new_write() -> None:
    # Under contention each refusal names a different teammate's write, landing in a moment.
    before = refusal(pending("a", 29_000, latest=7))
    newer_write = refusal(pending("a", 29_900, latest=8))
    other_entity = refusal(pending("b", 29_900, latest=7))
    for e in (newer_write, other_entity):
        for _ in range(50):
            assert 0.5 <= e.backoff(8, previous=before) <= 1.0
    # The same write, confirmed by the previous refusal, is not a reservation still blocking.
    confirmed = refusal(StaleWrite(entity="a", seen=1, latest=7, by="coder-1"))
    assert 0.5 <= refusal(pending("a", 2_000, latest=7)).backoff(8, previous=confirmed) <= 1.0


def test_backoff_counts_attempts_from_one() -> None:
    with pytest.raises(ValueError, match="from 1"):
        refusal(pending("a", 100)).backoff(0)
