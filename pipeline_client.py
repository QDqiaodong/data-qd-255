"""Ordered, pipelined requests over one replayable long-lived channel.

The upstream channel carries requests and responses as a four-byte big-endian
length followed by that many body bytes. Responses come back in write order and
carry no request id, so the client matches them purely by write order. One read
may return part of a frame or several frames; a partial frame is never handed
to anybody, and bytes left on a discarded channel can never reach a new one.

Failure semantics -- what a caller may do after an error:

* ``OutcomeUnknown`` -- the request had already been written on a channel whose
  response stream ended (``reason="disconnect"``), or its write had started when
  the call's deadline was reached (``reason="deadline"``), and the request is
  not replayable. The upstream may already have executed it: verify the effect
  before deciding anything, and never blindly resend it.
* ``PipelineDisconnected`` -- the request was not delivered at all, or a
  replayable request was written twice and both attempts failed. Nothing extra
  to verify beyond the caller's ``replayable`` premise (at most two runs).
* ``DeadlineExceeded`` -- the entering deadline expired before this request was
  written, or before a replay of a replayable request. Safe to retry later.

All waiting for one call is bounded by the single deadline captured on entry;
recovering onto a fresh channel never extends it.
"""
import asyncio
import struct
import time

from deadline import DeadlineExceeded, current_deadline

__all__ = [
    "PipelineClient",
    "PipelineError",
    "OutcomeUnknown",
    "PipelineDisconnected",
]

_MIN_WINDOW = 1
_MAX_WINDOW = 8
_MAX_BODY = 65536
_HEADER_SIZE = 4
_MAX_FRAME = _HEADER_SIZE + _MAX_BODY


class PipelineError(Exception):
    """Base class for pipeline delivery failures."""


class OutcomeUnknown(PipelineError):
    """A non-replayable request may already have been executed upstream.

    ``reason`` is ``"disconnect"`` when the response stream ended first and
    ``"deadline"`` when the call's deadline was reached first. The request is
    never written again automatically; check the upstream effect first.
    """

    def __init__(self, reason):
        self.reason = reason
        super().__init__(
            f"request may already have been executed upstream ({reason})")


class PipelineDisconnected(PipelineError):
    """The request was not delivered, or its two allowed writes both failed."""


class _Request:
    """One ``call`` plus the write/response state it carries across channels."""

    __slots__ = ("payload", "replayable", "deadline", "order", "future",
                 "writes", "pending")

    def __init__(self, payload, replayable, deadline, order):
        self.payload = payload
        self.replayable = replayable
        self.deadline = deadline
        self.order = order
        self.future = asyncio.get_running_loop().create_future()
        # Write attempts accounted for: a confirmed write, or a write that was
        # started but whose channel ended before it settled. At most 2.
        self.writes = 0
        # The _Pending frame whose write is in progress right now, if any.
        self.pending = None


class _Pending:
    """A frame reserved on one channel, awaiting its response."""

    __slots__ = ("attempt", "request", "started", "confirmed",
                 "header", "needed", "body")

    def __init__(self, attempt, request):
        self.attempt = attempt
        # None means the caller already finished: the frame still occupies its
        # order slot so later frames stay aligned, but its bytes are dropped.
        self.request = request
        # True once ``channel.write`` was actually entered for this frame.
        self.started = False
        # True once ``write`` returned normally on this channel.
        self.confirmed = False
        self.header = bytearray()
        self.needed = None
        self.body = bytearray()


class _Attempt:
    """One channel and the ordered frames outstanding on it."""

    __slots__ = ("channel", "responses", "reader", "finished")

    def __init__(self, channel):
        self.channel = channel
        self.responses = []
        self.reader = None
        self.finished = False


class PipelineClient:
    """Pipeline ordered requests over one upstream channel with recovery.

    Arguments:
        connect: async ``connect() -> channel``. A channel offers
            ``await write(frame)``, ``await read(limit) -> bytes`` and
            ``await close()``; ``read`` returning ``b''`` means EOF.
        window: 1..8. A slot is held from the start of a request's write until
            its complete response frame arrives; a caller timing out does not
            release that slot on the old channel immediately.
        clock: monotonic clock in the same time domain as the deadline
            scopes; defaults to ``time.monotonic``.
        wait_until: optional async ``wait_until(when)`` used for deadline
            wake-ups; cancellable, intended for deterministic tests.
    """

    def __init__(self, connect, *, window, clock=time.monotonic, wait_until=None):
        if isinstance(window, bool) or not isinstance(window, int):
            raise TypeError("window must be an integer")
        if not _MIN_WINDOW <= window <= _MAX_WINDOW:
            raise ValueError(
                f"window must be between {_MIN_WINDOW} and {_MAX_WINDOW}, got {window}")
        if not callable(connect):
            raise TypeError("connect must be callable")
        self._connect = connect
        self._window = window
        self._clock = clock
        self._wait_until = wait_until

        self._closed = False
        self._order = 0
        # Requests waiting for a channel/window slot, sorted by arrival order.
        self._queue = []

        self._active = None     # current _Attempt
        self._stopping = None   # _Attempt whose close/drain is in progress

        self._writer = None     # task running the current channel write
        self._writer_attempt = None
        self._writer_request = None

        self._connect_task = None
        self._connect_seq = 0
        self._stop_tasks = set()

    # ------------------------------------------------------------- public API

    async def call(self, payload, *, replayable) -> bytes:
        """Send ``payload`` and return its response body.

        The request is written in arrival order subject to ``window``; the
        deadline inherited on entry bounds queueing, every write, response
        collection and channel recovery. See the module docstring for what
        each raised error means for retrying.
        """
        if self._closed:
            raise RuntimeError("PipelineClient is closed")
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            raise TypeError("payload must be bytes")
        if not isinstance(replayable, bool):
            raise TypeError("replayable must be a bool")
        payload = bytes(payload)
        if len(payload) > _MAX_BODY:
            raise ValueError(f"payload exceeds {_MAX_BODY} bytes")
        deadline = current_deadline()  # raises if the scope is already due

        self._order += 1
        request = _Request(payload, replayable, deadline, self._order)
        watchdog = None
        if deadline is not None:
            watchdog = asyncio.ensure_future(self._watch(request))
        self._enqueue(request)
        try:
            return await request.future
        finally:
            if watchdog is not None:
                watchdog.cancel()
            try:
                self._queue.remove(request)
            except ValueError:
                pass
            if request.future.done() and not request.future.cancelled():
                # Retrieve a failure we are not ourselves returning (e.g. a
                # cancellation landing at the same instant).
                request.future.exception()

    async def aclose(self):
        """Stop accepting calls, then close the current channel.

        Idempotent. The current channel is closed (ending its reads and
        writes) before this returns; no channel is opened afterwards.
        """
        if self._closed:
            return
        self._closed = True
        if self._connect_task is not None and not self._connect_task.done():
            self._connect_task.cancel()
        if self._writer is not None and not self._writer.done():
            self._writer.cancel()

        # Let any in-progress disconnect recovery finish closing its channel
        # first: at most one channel is open or closing at a time.
        while self._stop_tasks:
            await asyncio.gather(*list(self._stop_tasks), return_exceptions=True)

        attempt = self._active
        if attempt is not None:
            self._active = None
            attempt.finished = True
            if attempt.reader is not None and not attempt.reader.done():
                attempt.reader.cancel()
            await self._close_channel(attempt.channel)
            writer = self._writer
            if writer is not None:
                self._writer = None
                self._writer_attempt = None
                self._writer_request = None
                await asyncio.gather(writer, return_exceptions=True)
            if attempt.reader is not None:
                await asyncio.gather(attempt.reader, return_exceptions=True)
            self._settle(attempt, "disconnect")

        if self._connect_task is not None:
            await asyncio.gather(self._connect_task, return_exceptions=True)
        if self._writer is not None:
            await asyncio.gather(self._writer, return_exceptions=True)
        # A connect that resolved during shutdown schedules its own close.
        while self._stop_tasks:
            await asyncio.gather(*list(self._stop_tasks), return_exceptions=True)

        leftover, self._queue = self._queue, []
        for request in leftover:
            self._fail(request, PipelineDisconnected("client closed"))

    # ------------------------------------------------------------- scheduling

    def _enqueue(self, request):
        if request not in self._queue:
            self._queue.append(request)
            self._queue.sort(key=lambda item: item.order)
        self._pump()

    def _pump(self):
        """Hand queued requests to the channel writer, in arrival order."""
        if self._closed or self._stopping is not None:
            return
        if self._writer is not None:
            return  # one write in flight at a time; completion pumps again
        attempt = self._active
        if attempt is None:
            if self._queue and self._connect_task is None:
                self._start_connect()
            return
        while self._queue:
            # Re-check on every pass: resolving an expired request re-enters
            # ``_pump`` and may already have dispatched the next frame.
            if self._closed or self._stopping is not None or self._writer is not None:
                return
            if len(attempt.responses) >= self._window:
                return
            request = self._queue[0]
            if self._deadline_reached(request):
                self._queue.pop(0)
                self._expire(request)
                continue
            self._queue.pop(0)
            self._start_write(attempt, request)
            return

    def _start_connect(self):
        self._connect_seq += 1
        seq = self._connect_seq
        self._connect_task = asyncio.ensure_future(self._connect_once(seq))

    async def _connect_once(self, seq):
        try:
            channel = await self._connect()
        except asyncio.CancelledError:
            raise
        except Exception:
            if seq == self._connect_seq and not self._closed:
                self._connect_task = None
                failed, self._queue = self._queue, []
                for request in failed:
                    self._fail(request, PipelineDisconnected("connect failed"))
            return
        if self._closed or seq != self._connect_seq:
            # Closing an already-established channel must not itself be
            # cancelled by the closing client; track it so ``aclose`` waits.
            task = asyncio.ensure_future(self._close_channel(channel))
            self._stop_tasks.add(task)
            task.add_done_callback(self._stop_tasks.discard)
            return
        self._connect_task = None
        attempt = _Attempt(channel)
        self._active = attempt
        attempt.reader = asyncio.ensure_future(self._read_loop(attempt))
        self._pump()

    # ------------------------------------------------------------ channel I/O

    def _start_write(self, attempt, request):
        pending = _Pending(attempt, request)
        attempt.responses.append(pending)
        request.pending = pending
        if attempt.reader is None or attempt.reader.done():
            attempt.reader = asyncio.ensure_future(self._read_loop(attempt))
        frame = struct.pack(">I", len(request.payload)) + request.payload
        self._writer_attempt = attempt
        self._writer_request = request
        self._writer = asyncio.ensure_future(
            self._write_once(attempt, request, pending, frame))

    def _clear_writer(self, me):
        if self._writer is me:
            self._writer = None
            self._writer_attempt = None
            self._writer_request = None

    async def _write_once(self, attempt, request, pending, frame):
        me = asyncio.current_task()
        try:
            try:
                # From here on the upstream may have received the frame.
                pending.started = True
                await attempt.channel.write(frame)
            except asyncio.CancelledError:
                raise
            except Exception:
                self._clear_writer(me)
                self._on_write_error(attempt, request, pending)
                return
            self._clear_writer(me)
            self._on_write_success(attempt, request, pending)
        finally:
            self._clear_writer(me)

    def _on_write_success(self, attempt, request, pending):
        pending.confirmed = True
        if request.pending is pending:
            request.pending = None
            request.writes += 1
        self._pump()

    def _on_write_error(self, attempt, request, pending):
        """``write`` raised: it may or may not have reached the upstream."""
        counted = request.pending is pending
        if counted:
            request.pending = None
            if pending.started and not request.future.done():
                request.writes += 1  # a started write counts, confirmed or not
        try:
            attempt.responses.remove(pending)
        except ValueError:
            pass
        # End the failed stream first, so a replay is never queued onto it.
        self._stop(attempt, "disconnect")
        if counted and not request.future.done():
            if pending.started:
                self._resolve_lost(request, "disconnect")
            else:
                # ``write`` was cancelled before it ran: nothing was sent.
                self._enqueue(request)
        self._pump()

    async def _read_loop(self, attempt):
        try:
            while True:
                try:
                    data = await attempt.channel.read(_MAX_FRAME)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._stop(attempt, "disconnect")
                    return
                if not data:
                    self._stop(attempt, "disconnect")
                    return
                if isinstance(data, (bytearray, memoryview)):
                    data = bytes(data)
                if len(data) > _MAX_FRAME:
                    self._stop(attempt, "disconnect")
                    return
                self._feed(attempt, data)
                if attempt.finished:
                    return
                self._pump()
        finally:
            attempt.reader = None

    def _feed(self, attempt, data):
        view = memoryview(data)
        offset = 0
        while offset < len(view):
            if not attempt.responses:
                # Bytes with no outstanding frame can never be matched.
                self._stop(attempt, "disconnect")
                return
            pending = attempt.responses[0]
            if pending.needed is None:
                take = min(_HEADER_SIZE - len(pending.header), len(view) - offset)
                pending.header += view[offset:offset + take]
                offset += take
                if len(pending.header) < _HEADER_SIZE:
                    continue
                (pending.needed,) = struct.unpack(">I", bytes(pending.header))
                if pending.needed > _MAX_BODY:
                    # Over the protocol limit ends this channel's stream.
                    self._stop(attempt, "disconnect")
                    return
            take = min(pending.needed - len(pending.body), len(view) - offset)
            pending.body += view[offset:offset + take]
            offset += take
            if len(pending.body) < pending.needed:
                continue
            attempt.responses.pop(0)
            self._deliver(pending.request, bytes(pending.body))

    def _deliver(self, request, body):
        if request is None or request.future.done():
            return  # a finished caller's bytes are consumed only for alignment
        if self._deadline_reached(request):
            self._expire(request)
            return
        request.future.set_result(body)

    # ------------------------------------------------------- failure handling

    def _stop(self, attempt, reason):
        """End ``attempt``'s response stream and recover its remaining work."""
        if attempt is None or attempt.finished or attempt is not self._active:
            return
        attempt.finished = True
        self._active = None
        self._stopping = attempt
        writer = None
        if self._writer_attempt is attempt and self._writer is not None:
            writer = self._writer
            self._writer = None
            self._writer_attempt = None
            self._writer_request = None
            if not writer.done():
                writer.cancel()
        task = asyncio.ensure_future(self._drain(attempt, reason, writer))
        self._stop_tasks.add(task)
        task.add_done_callback(self._stop_tasks.discard)

    async def _drain(self, attempt, reason, writer):
        try:
            if attempt.reader is not None and not attempt.reader.done():
                attempt.reader.cancel()
            await self._close_channel(attempt.channel)
            if writer is not None:
                await asyncio.gather(writer, return_exceptions=True)
            if attempt.reader is not None:
                await asyncio.gather(attempt.reader, return_exceptions=True)
        finally:
            self._settle(attempt, reason)

    def _settle(self, attempt, reason):
        """Resolve every frame whose response can no longer arrive."""
        unsettled = list(attempt.responses)
        attempt.responses.clear()
        if self._stopping is attempt:
            self._stopping = None
        for pending in unsettled:
            request = pending.request
            if request is None or request.future.done():
                continue
            request.pending = None
            if not pending.confirmed and pending.started:
                request.writes += 1
            if not pending.started:
                # Cancelled before ``write`` ran: the frame never left, so it
                # may be written on the next channel regardless of replayability.
                self._enqueue(request)
                continue
            self._resolve_lost(request, reason)
        if not self._closed:
            self._pump()

    def _resolve_lost(self, request, reason):
        """A written frame will never receive a response."""
        request.pending = None
        if request.future.done():
            return
        try:
            self._queue.remove(request)
        except ValueError:
            pass
        if request.replayable and request.writes < 2:
            self._enqueue(request)
        elif not request.replayable:
            self._fail(request, OutcomeUnknown(reason))
        else:
            self._fail(request, PipelineDisconnected(
                "replayable request failed on both writes"))

    def _fail(self, request, error):
        try:
            self._queue.remove(request)
        except ValueError:
            pass
        if not request.future.done():
            request.future.set_exception(error)

    # ------------------------------------------------------------- deadlines

    def _deadline_reached(self, request):
        return request.deadline is not None and request.deadline.remaining() <= 0

    async def _watch(self, request):
        deadline = request.deadline
        try:
            if self._wait_until is not None:
                await self._wait_until(deadline.expires_at)
            else:
                await asyncio.sleep(max(0.0, deadline.expires_at - self._clock()))
        except asyncio.CancelledError:
            return
        self._expire(request)

    def _expire(self, request):
        if request.future.done():
            return
        try:
            self._queue.remove(request)
        except ValueError:
            pass
        pending = request.pending
        if pending is not None and not pending.started:
            # The writer task was dispatched but never entered ``write``, so
            # the upstream cannot have seen this frame. Cancelling it now
            # guarantees the write does not start at or after the deadline.
            if self._writer is not None and not self._writer.done() \
                    and self._writer_request is request:
                self._writer.cancel()
                self._writer = None
                self._writer_attempt = None
                self._writer_request = None
            try:
                pending.attempt.responses.remove(pending)
            except ValueError:
                pass
            request.pending = None
            request.future.set_exception(
                DeadlineExceeded("call deadline exceeded before write"))
            self._pump()
            return
        if pending is not None or request.writes > 0:
            # The frame is (or may be) on the wire; its slot stays until the
            # response frame fully arrives, keeping later responses aligned.
            if not request.replayable:
                request.future.set_exception(OutcomeUnknown("deadline"))
            else:
                request.future.set_exception(
                    DeadlineExceeded("deadline reached before replay"))
            if pending is not None:
                pending.request = None  # discard bytes, keep the slot
                request.pending = None
            return
        request.future.set_exception(
            DeadlineExceeded("call deadline exceeded before write"))
        self._pump()

    # ------------------------------------------------------------- shutdown

    async def _close_channel(self, channel):
        try:
            await channel.close()
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
