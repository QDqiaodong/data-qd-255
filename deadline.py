"""Monotonic absolute deadlines that can be narrowed, never widened, by child calls."""
from contextlib import contextmanager
from contextvars import ContextVar
import math
import time


class DeadlineExceeded(TimeoutError):
    pass


_current = ContextVar("deadline", default=None)


class Deadline:
    def __init__(self, expires_at, *, clock=time.monotonic):
        if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)) or not math.isfinite(expires_at):
            raise ValueError("expiration must be monotonic seconds")
        self.expires_at = float(expires_at)
        self.clock = clock

    @classmethod
    def after(cls, seconds, *, clock=time.monotonic):
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds < 0:
            raise ValueError("budget must be nonnegative")
        return cls(clock() + seconds, clock=clock)

    def remaining(self):
        return max(0.0, self.expires_at - self.clock())

    def check(self):
        remaining = self.remaining()
        if remaining <= 0:
            raise DeadlineExceeded("operation deadline expired")
        return remaining

    def child(self, seconds=None):
        expires = self.expires_at
        if seconds is not None:
            if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds < 0:
                raise ValueError("child budget must be nonnegative")
            expires = min(expires, self.clock() + seconds)
        return Deadline(expires, clock=self.clock)

    def timeout(self, configured_max=None):
        remaining = self.check()
        if configured_max is None:
            return remaining
        if isinstance(configured_max, bool) or not isinstance(configured_max, (int, float)) or not math.isfinite(configured_max) or configured_max <= 0:
            raise ValueError("configured timeout must be positive")
        return min(remaining, configured_max)


@contextmanager
def deadline_scope(seconds, *, clock=time.monotonic):
    parent = _current.get()
    candidate = Deadline.after(seconds, clock=clock)
    active = candidate if parent is None else Deadline(min(parent.expires_at, candidate.expires_at), clock=clock)
    token = _current.set(active)
    try:
        yield active
    finally:
        _current.reset(token)


def current_deadline():
    deadline = _current.get()
    if deadline is None:
        return None
    deadline.check()
    return deadline


def timeout_for_call(configured_max=None):
    deadline = current_deadline()
    if deadline is None:
        return configured_max
    return deadline.timeout(configured_max)
