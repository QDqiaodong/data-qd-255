"""Cross-boundary deadline envelopes (transit-time evidence mode).

A Deadline's absolute expiration is only meaningful inside one process:
monotonic clocks on different machines are not comparable. This module
therefore carries only the *remaining relative budget* across a service
boundary, as JSON-encodable plain data, and re-anchors it on the
receiver's own monotonic clock. The sender's monotonic absolute time is
never put on the wire and never restored.

Latency-evidence premise (chosen mode): the boundary adapter supplies a
trusted per-hop transit time ``transit_ms`` for the hop just completed
(e.g. measured by the transport client from send to receive). The
receiver's conservative budget is ``budget_ms - transit_ms``. The
alternative premise (a configured bound on pairwise wall-clock offset)
is intentionally not implemented; neither premise can be derived from
relative durations alone.

Payload v1 — plain JSON-encodable data, all budgets in milliseconds; the
only unit conversion point is milliseconds -> seconds when the local
(seconds-based) Deadline is built::

    {"version": 1, "unit": "ms", "budget_ms": <finite number in (0, MAX_BUDGET_MS]>}

Budgets only shrink across hops: export reads the *current* (possibly
child-narrowed) remaining budget, transit is subtracted on import, and
deadline_scope_from_envelope narrows the imported budget against any
active parent scope.
"""
from contextlib import contextmanager
import math
import time

from deadline import Deadline, DeadlineExceeded, current_deadline, deadline_scope

__all__ = [
    "PROTOCOL_VERSION",
    "UNIT_MS",
    "MAX_BUDGET_MS",
    "EnvelopeError",
    "EnvelopeVersionError",
    "EnvelopeSchemaError",
    "EnvelopeRangeError",
    "EnvelopeTransitError",
    "EnvelopeExhaustedError",
    "NoActiveDeadlineError",
    "export_envelope",
    "import_envelope",
    "deadline_scope_from_envelope",
]

PROTOCOL_VERSION = 1
UNIT_MS = "ms"
MAX_BUDGET_MS = 3_600_000  # 1 hour; protocol-wide upper bound on budget_ms


class EnvelopeError(Exception):
    """Base class for deadline-envelope export/import failures."""


class EnvelopeVersionError(EnvelopeError, ValueError):
    """Payload version is missing or not supported by this implementation."""


class EnvelopeSchemaError(EnvelopeError, ValueError):
    """Payload is malformed: not an object, missing field, wrong unit,
    or a budget that is not a finite number (booleans included)."""


class EnvelopeRangeError(EnvelopeError, ValueError):
    """Budget is a finite number outside the protocol range (0, MAX_BUDGET_MS]."""


class EnvelopeTransitError(EnvelopeError, ValueError):
    """Transit-time input from the boundary adapter is invalid
    (not a finite nonnegative number)."""


class EnvelopeExhaustedError(EnvelopeError, DeadlineExceeded):
    """Budget was fully consumed in transit; no downstream work may start."""


class NoActiveDeadlineError(EnvelopeError):
    """Export was attempted without an active local deadline scope."""


_MISSING = object()


def _is_number(value):
    # bool is a subclass of int but is never a valid budget or transit value.
    return not isinstance(value, bool) and isinstance(value, (int, float))


def _validate_payload(payload):
    """Return the payload's budget in milliseconds, or raise."""
    if isinstance(payload, bool) or not isinstance(payload, dict):
        raise EnvelopeSchemaError(
            f"envelope payload must be a JSON object, got {payload!r}")
    version = payload.get("version", _MISSING)
    if version is _MISSING:
        raise EnvelopeVersionError("envelope payload is missing required field 'version'")
    if isinstance(version, bool) or not isinstance(version, int) or version != PROTOCOL_VERSION:
        raise EnvelopeVersionError(f"unsupported envelope version: {version!r}")
    unit = payload.get("unit", _MISSING)
    if unit is _MISSING:
        raise EnvelopeSchemaError("envelope payload is missing required field 'unit'")
    if unit != UNIT_MS:
        raise EnvelopeSchemaError(
            f"unsupported budget unit {unit!r}; protocol unit is {UNIT_MS!r}")
    budget = payload.get("budget_ms", _MISSING)
    if budget is _MISSING:
        raise EnvelopeSchemaError("envelope payload is missing required field 'budget_ms'")
    if not _is_number(budget):
        raise EnvelopeSchemaError(f"budget_ms must be a number, got {budget!r}")
    if not math.isfinite(budget):
        raise EnvelopeSchemaError(f"budget_ms must be finite, got {budget!r}")
    if budget <= 0:
        raise EnvelopeRangeError(f"budget_ms must be positive, got {budget!r}")
    if budget > MAX_BUDGET_MS:
        raise EnvelopeRangeError(
            f"budget_ms {budget!r} exceeds protocol maximum {MAX_BUDGET_MS}")
    return float(budget)


def _validate_transit(transit_ms):
    """Return the trusted hop transit time in milliseconds, or raise."""
    if not _is_number(transit_ms) or not math.isfinite(transit_ms) or transit_ms < 0:
        raise EnvelopeTransitError(
            f"transit_ms must be a finite nonnegative number, got {transit_ms!r}")
    return float(transit_ms)


def _received_budget_seconds(payload, transit_ms):
    """Validated, transit-adjusted remaining budget in seconds (> 0)."""
    budget_ms = _validate_payload(payload)
    transit = _validate_transit(transit_ms)
    received_ms = budget_ms - transit
    if received_ms <= 0:
        raise EnvelopeExhaustedError(
            f"budget exhausted in transit: budget_ms={budget_ms!r} transit_ms={transit!r}")
    return received_ms / 1000.0


def export_envelope():
    """Export the current scope's remaining budget as a JSON-encodable payload.

    Reads the *current* deadline, so a relay exports its already-narrowed
    remaining budget, never the originally imported one. Raises
    NoActiveDeadlineError without an active scope, DeadlineExceeded if the
    current scope is already expired, and EnvelopeRangeError if the
    remaining budget exceeds the protocol maximum.
    """
    deadline = current_deadline()
    if deadline is None:
        raise NoActiveDeadlineError("no active deadline scope to export")
    budget_ms = deadline.remaining() * 1000.0
    if budget_ms > MAX_BUDGET_MS:
        raise EnvelopeRangeError(
            f"remaining budget {budget_ms!r}ms exceeds protocol maximum {MAX_BUDGET_MS}")
    return {"version": PROTOCOL_VERSION, "unit": UNIT_MS, "budget_ms": budget_ms}


def import_envelope(payload, *, transit_ms, clock=time.monotonic):
    """Validate an envelope and return a local Deadline anchored on ``clock``.

    ``transit_ms`` is the trusted per-hop transit time supplied by the
    boundary adapter; it is subtracted from the carried budget before the
    local deadline is anchored on the receiver's monotonic clock. The
    shared ContextVar is not touched.
    """
    seconds = _received_budget_seconds(payload, transit_ms)
    return Deadline.after(seconds, clock=clock)


@contextmanager
def deadline_scope_from_envelope(payload, *, transit_ms, clock=time.monotonic):
    """Restore a local deadline scope from an inbound envelope.

    All validation (payload, transit, exhaustion) completes before the
    shared ContextVar is touched, so a rejected envelope never pollutes
    the current context. The imported budget is narrowed against any
    active parent scope (via deadline_scope), and the parent context is
    restored on both normal and exceptional exit.
    """
    seconds = _received_budget_seconds(payload, transit_ms)
    with deadline_scope(seconds, clock=clock) as active:
        yield active
