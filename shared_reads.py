"""Shared, publish-aware configuration reads with bounded origin concurrency.

``SharedReads`` merges concurrent reads of the same configuration key onto a
single in-flight origin ``load`` while keeping three concerns strictly apart:

1. A reader's own deadline/cancellation only ever ends *that reader's wait*;
   it never cancels another reader and never stops an origin callback.
2. An origin ``load`` callback owns its read-capacity slot until the callback
   itself returns or raises, even if every reader has left and even if a
   publication has made its eventual result undeliverable.
3. A successful ``replace`` (the caller's ``store`` callback returning
   normally) is the only event that invalidates the old configuration: it
   bumps the key's generation, so a late old snapshot or old exception from a
   previously started ``load`` can never be delivered afterwards. A rejected
   ``store`` (ordinary exception) changes no state and preserves the
   eligibility of every in-flight read.

Origin ``load`` callbacks run as independent tasks with no request deadline in
their context (the propagated-deadline ContextVar is reset inside the task),
so a reader expiring cannot cancel shared origin work. State is only ever
mutated from the single event loop the instance lives on, so the synchronous
sections between awaits need no locks.
"""
import asyncio
import time

from deadline import DeadlineExceeded, current_deadline

# The deadline ContextVar is module-private in deadline.py by convention.
# Load tasks must run outside every request deadline: there is no public API
# to clear the current context, so the task copies the caller context and then
# resets this var inside the task itself (the reset only affects the task's own
# copied context, never the reader's context).
from deadline import _current as _deadline_var

__all__ = ["SharedReads", "DeadlineExceeded"]

_MIN_LOADS = 1
_MAX_LOADS = 64


class _Waiter:
    """One reader's personal wait on a shared load attempt."""

    __slots__ = ("future", "deadline", "watchdog")

    def __init__(self, deadline):
        self.future = asyncio.get_running_loop().create_future()
        # Snapshot the entering deadline once; None means no active scope.
        self.deadline = deadline
        self.watchdog = None


class _LoadAttempt:
    """One origin load plus the readers currently sharing it."""

    __slots__ = ("generation", "waiters", "started", "done")

    def __init__(self, generation):
        self.generation = generation
        self.waiters = []
        self.started = False
        self.done = False


class _KeyState:
    __slots__ = ("generation", "attempt", "has_published", "published")

    def __init__(self):
        # Bumped only by a successfully committed replace.
        self.generation = 0
        # The currently shared (queued or running) load attempt, if any.
        self.attempt = None
        self.has_published = False
        self.published = None


class SharedReads:
    """Merge same-key reads, bound origin concurrency, and honor publications.

    Arguments:
        load: async ``load(key) -> bytes`` origin adapter. A load may snapshot
            the value first and block before returning, so its result can
            arrive after a later successful ``store``; such a stale result is
            never delivered.
        store: async ``store(key, value)`` origin adapter. A normal return
            means the value was committed exactly as given and subsequent
            origin loads can observe it; an ordinary exception means it was
            definitively not committed.
        max_loads: hard cap (1..64) on the number of ``load`` callbacks
            actually running at any instant. Capacity is returned only when a
            callback itself exits.
        clock: monotonic clock in the same time domain as the caller's
            deadline scopes; defaults to ``time.monotonic``.
        wait_until: optional async ``wait_until(when)`` returning when the
            clock reaches the absolute time ``when``; cancellable, intended
            for deterministic tests. When omitted the real event loop sleeps
            against the default monotonic clock.
    """

    def __init__(self, load, store, *, max_loads, clock=time.monotonic, wait_until=None):
        if isinstance(max_loads, bool) or not isinstance(max_loads, int):
            raise TypeError("max_loads must be an integer")
        if not _MIN_LOADS <= max_loads <= _MAX_LOADS:
            raise ValueError(
                f"max_loads must be between {_MIN_LOADS} and {_MAX_LOADS}, got {max_loads}")
        if not callable(load) or not callable(store):
            raise TypeError("load and store must be callable")
        self._load = load
        self._store = store
        self._clock = clock
        self._wait_until = wait_until
        self._slots = max_loads
        self._states = {}
        # Queued attempts awaiting a capacity slot (one entry per needed load).
        self._pending = None  # created lazily on the running loop

    # ------------------------------------------------------------------ read

    async def read(self, key) -> bytes:
        """Return the current configuration for ``key``.

        Shares an eligible in-flight same-key load when one exists; otherwise
        joins or starts a load, subject to the capacity cap. The deadline
        inherited on entry (if any) bounds queueing, waiting and delivery;
        reaching it raises ``DeadlineExceeded`` and only ends this reader's
        wait. Explicit cancellation follows ordinary ``asyncio`` semantics.
        """
        deadline = current_deadline()  # raises DeadlineExceeded if already due
        state = self._states.get(key)
        if state is None:
            state = _KeyState()
            self._states[key] = state
        if state.has_published:
            # Direct delivery of the latest committed value. No general result
            # caching is required beyond the committed publication point.
            return state.published

        attempt = state.attempt
        if attempt is None or attempt.done or attempt.generation != state.generation:
            attempt = _LoadAttempt(state.generation)
            state.attempt = attempt
            needs_enqueue = True
        else:
            needs_enqueue = False

        waiter = _Waiter(deadline)
        attempt.waiters.append(waiter)
        if deadline is not None:
            waiter.watchdog = asyncio.ensure_future(
                self._watch_deadline(waiter))
        # Register before dispatching so the pump always sees a live reader.
        if needs_enqueue:
            self._enqueue(key, state, attempt)
        else:
            self._pump()
        try:
            return await waiter.future
        finally:
            self._detach(key, state, attempt, waiter)

    def _detach(self, key, state, attempt, waiter):
        # Always cancel the personal watchdog; a finished one raises
        # CancelledError which is harmless here.
        if waiter.watchdog is not None:
            waiter.watchdog.cancel()
        try:
            attempt.waiters.remove(waiter)
        except ValueError:
            pass
        # An attempt that never even got a slot and has nobody left must not
        # start an origin load later: retire it in place.
        if not attempt.started and not attempt.done and not attempt.waiters:
            attempt.done = True
            if state.attempt is attempt:
                state.attempt = None
            self._pump()

    async def _watch_deadline(self, waiter):
        deadline = waiter.deadline
        try:
            if self._wait_until is not None:
                await self._wait_until(deadline.expires_at)
            else:
                await asyncio.sleep(max(0.0, deadline.expires_at - self._clock()))
        except asyncio.CancelledError:
            return
        if not waiter.future.done():
            waiter.future.set_exception(
                DeadlineExceeded("read deadline exceeded while waiting for shared load"))

    # --------------------------------------------------------------- publish

    async def replace(self, key, value) -> None:
        """Publish ``value`` for ``key`` through the origin ``store``.

        On a normal return the write is confirmed committed and every older
        configuration for the key loses delivery eligibility: waiting and
        subsequent readers can only receive this value or a newer published
        one, even if the old ``load`` callback is still running. An ordinary
        exception from ``store`` is propagated unchanged and changes no
        state, so existing in-flight reads stay deliverable.
        """
        # The write uses its own independent channel: it never takes a read
        # slot, so publishing completes while all load slots are busy.
        await self._store(key, value)

        state = self._states.get(key)
        if state is None:
            state = _KeyState()
            self._states[key] = state
        state.generation += 1
        state.has_published = True
        state.published = value
        # Wake everyone currently waiting; stale queued entries are skipped by
        # the pump, stale running loads become undeliverable when they settle.
        attempt = state.attempt
        if attempt is not None:
            self._deliver_all(attempt, value, None)
        self._pump()

    # ------------------------------------------------------------- scheduling

    def _enqueue(self, key, state, attempt):
        if self._pending is None:
            self._pending = []
        self._pending.append((key, state, attempt))
        self._pump()

    def _pump(self):
        """Dispatch every queued attempt that still deserves a slot."""
        if self._pending is None:
            return
        kept = []
        for entry in self._pending:
            key, state, attempt = entry
            # Drop entries made obsolete while queued: superseded by a
            # publication/retirement, or left with no eligible reader.
            if attempt.done or attempt.generation != state.generation or not attempt.waiters:
                continue
            if self._slots == 0:
                kept.append(entry)
                continue
            self._slots -= 1
            attempt.started = True
            # Origin work runs as its own task: no request deadline is in
            # effect inside it, and reader cancellation cannot reach it.
            asyncio.ensure_future(self._run_load(key, state, attempt))
        self._pending = kept

    async def _run_load(self, key, state, attempt):
        # Run the shared origin callback outside any request deadline scope.
        token = _deadline_var.set(None)
        try:
            try:
                result = await self._load(key)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # ordinary origin failure: hand to readers
                self._settle(key, state, attempt, None, exc)
            except BaseException as exc:  # e.g. SystemExit: notify then propagate
                self._settle(key, state, attempt, None, exc)
                raise
            else:
                self._settle(key, state, attempt, result, None)
        finally:
            _deadline_var.reset(token)
            # Capacity is returned only when the callback itself exits. A
            # callback that keeps cleaning up after cancellation keeps its
            # slot until this point.
            self._slots += 1
            self._pump()

    def _settle(self, key, state, attempt, result, error):
        attempt.done = True
        if state.attempt is attempt:
            state.attempt = None
        # A successful publication after this load started supersedes it: the
        # late snapshot or late exception must never reach any later read.
        if attempt.generation != state.generation:
            return
        if error is not None:
            # Eligible readers all observe the origin exception; the next read
            # is free to start a fresh load.
            self._deliver_all(attempt, None, error)
        else:
            self._deliver_all(attempt, result, None)

    def _deliver_all(self, attempt, value, error):
        for waiter in attempt.waiters:
            future = waiter.future
            if future.done():
                continue  # reader already expired or was cancelled
            # Same-instant tie: the reader's own deadline wins over any value
            # or exception becoming deliverable at that moment.
            if waiter.deadline is not None and waiter.deadline.remaining() <= 0:
                future.set_exception(
                    DeadlineExceeded("read deadline exceeded before delivery"))
            elif error is not None:
                future.set_exception(error)
            else:
                future.set_result(value)
