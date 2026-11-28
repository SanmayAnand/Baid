# ADR-009: Fail open on any internal error

## Context

A failure inside BAiD (its cache, index, packer, session tracker or Guard check) must never
make an agent less available than its backend. This covers failures inside a running BAiD,
not BAiD being down: an agent that calls BAiD over HTTP cannot write through it while BAiD is
unreachable, and an uncaught panic still returns HTTP 500. See ADR-013 and ADR-015.

## Decision

Fail open on any internal error.

## Consequences

Trade-off accepted: A bug can silently remove the speed-up; needs alerting.

## Status

Accepted. Scope stated by [ADR-013](013-direction-safety-and-speed.md) (2026-11-28).

Source: architecture.md section 13. Change this decision only with a new ADR.
