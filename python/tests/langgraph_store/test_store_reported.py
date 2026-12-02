"""Runs after `test_store.py` (files are collected in name order) and guards against a
vacuous pass: the wrapped store must have made every kind of ledger call."""

from langgraph_store.wrapped import LEDGER_CALLS


def test_the_wrapper_reported_every_kind_of_call_to_baid() -> None:
    assert set(LEDGER_CALLS) == {"reads", "check", "writes"}, LEDGER_CALLS
