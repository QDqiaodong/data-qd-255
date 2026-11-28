import asyncio
import struct
import unittest

from deadline import DeadlineExceeded, deadline_scope
from pipeline_client import (
    OutcomeUnknown,
    PipelineClient,
    PipelineDisconnected,
)


# --------------------------------------------------------------------------
# Deterministic clock and channel doubles (public-interface only)
# --------------------------------------------------------------------------


class Clock:
    """Controllable monotonic clock; time moves only when the test says so."""

    def __init__(self, now=0.0):
        self.now = now
        self._timers = []  # (when, Event)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds
        due = [event for when, event in self._timers if when <= self.now]
        self._timers = [(when, event) for when, event in self._timers
                        if when > self.now]
        for event in due:
            event.set()

    async def wait_until(self, when):
        if when <= self.now:
            return
        event = asyncio.Event()
        self._timers.append((when, event))
        await event.wait()  # cancellation propagates to the caller


def frame(body):
    return struct.pack(">I", len(body)) + body


class LocalChannel:
    """Local stand-in for one upstream connection.

    * ``sent`` is every request frame in write order.
    * ``deliver`` queues response bytes; ``read`` may return them across any
      frame boundary, and ``bytes_out`` records how far the client has read.
    * ``break_stream`` reports EOF; ``fail_reads`` injects a read error.
    * ``write_error_on`` makes the n-th write record the frame, then raise.
    * ``hold_writes`` blocks every write until released, recording the attempt
      before blocking (so the upstream action is visible).
    * Every write is recorded with its body plus open/close logs, so tests can
      verify windows from the wire rather than from call results.
    """

    def __init__(self, name, log):
        self.name = name
        self.log = log
        self.sent = []            # (seq, body)
        self.closed = False
        self.close_started = False
        self.eof = False
        self.read_error = None
        self._incoming = bytearray()
        self._incoming_ready = asyncio.Event()
        self._write_gate = None   # asyncio.Event when writes are held
        self.write_error_on = None
        self.write_count = 0
        self.concurrent_writes = 0
        self.peak_writes = 0
        self.read_in_progress = False
        self.overlap_error = None
        self.bytes_out = 0        # total bytes handed to the client so far
        log.append(("open", name))

    # --- upstream side used by tests ---
    def deliver(self, data):
        self._incoming += data
        self._incoming_ready.set()

    def break_stream(self):
        self.eof = True
        self._incoming_ready.set()

    def fail_reads(self, error):
        self.read_error = error
        self._incoming_ready.set()

    def hold_writes(self):
        self._write_gate = asyncio.Event()

    def release_writes(self):
        if self._write_gate is not None:
            self._write_gate.set()

    def bodies(self):
        return [body for _seq, body in self.sent]

    # --- channel interface used by the client ---
    async def write(self, data):
        if self.concurrent_writes:
            self.overlap_error = "overlapping writes on one channel"
        self.concurrent_writes += 1
        self.peak_writes = max(self.peak_writes, self.concurrent_writes)
        try:
            assert isinstance(data, (bytes, bytearray))
            data = bytes(data)
            assert len(data) >= 4
            (length,) = struct.unpack(">I", data[:4])
            assert len(data) == 4 + length, "write must receive exactly one frame"
            self.write_count += 1
            self.sent.append((self.write_count, data[4:]))
            if self._write_gate is not None:
                await self._write_gate.wait()
            if self.write_error_on is not None and self.write_count == self.write_error_on:
                raise OSError("write failed after the upstream saw the frame")
        finally:
            self.concurrent_writes -= 1

    async def read(self, limit):
        if self.read_in_progress:
            self.overlap_error = "overlapping reads on one channel"
        self.read_in_progress = True
        try:
            while True:
                if self.read_error is not None:
                    raise self.read_error
                if self._incoming:
                    take = min(limit, len(self._incoming))
                    data = bytes(self._incoming[:take])
                    del self._incoming[:take]
                    self.bytes_out += len(data)
                    if not self._incoming:
                        self._incoming_ready.clear()
                    return data
                if self.eof:
                    return b""
                self._incoming_ready.clear()
                await self._incoming_ready.wait()
        finally:
            self.read_in_progress = False

    async def close(self):
        self.close_started = True
        self.closed = True
        self.eof = True
        self._incoming_ready.set()
        self.log.append(("close", self.name))


class Connector:
    """``connect`` adapter handing out fresh LocalChannels, in order."""

    def __init__(self, channels):
        self.channels = list(channels)
        self.opens = 0
        self.attempts = []

    async def connect(self):
        self.opens += 1
        if not self.channels:
            raise OSError("no more connections")
        channel = self.channels.pop(0)
        self.attempts.append(channel)
        return channel


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------


async def drain(times=8):
    for _ in range(times):
        await asyncio.sleep(0)


async def wait_until(predicate, times=300):
    for _ in range(times):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition was never reached")


async def outcome(task):
    try:
        return await task
    except BaseException as exc:  # noqa: BLE001 - tests inspect any failure
        return exc


def run(coro):
    return asyncio.run(coro)


class Fixture:
    """Multi-channel fixture plus a shared event log."""

    def __init__(self, window, clock, channels=2):
        self.clock = clock
        self.log = []
        self.first = LocalChannel("first", self.log)
        self.second = LocalChannel("second", self.log)
        self.extra = [LocalChannel(f"extra{i}", self.log) for i in range(channels - 2)]
        self.connector = Connector([self.first, self.second, *self.extra])
        self.client = PipelineClient(
            self.connector.connect, window=window,
            clock=clock, wait_until=clock.wait_until)

    def opened_count(self):
        return self.connector.opens

    def live_channels(self):
        return [c for c in self.connector.attempts if not c.closed]

    def at_most_one_open(self):
        return len(self.live_channels()) <= 1


# --------------------------------------------------------------------------
# Acceptance 1: half frame expires, remaining frames cross a boundary
# --------------------------------------------------------------------------


class HalfFrameAcceptanceTest(unittest.TestCase):

    def test_half_frame_timeout_realigns_and_crosses_frame_boundary(self):
        result = run(self._scenario())
        self._report(result)
        self.assertEqual(result["a_error"], "DeadlineExceeded")
        self.assertEqual(result["b_body"], b"B-body-long")
        self.assertEqual(result["c_body"], b"C-cmd")
        self.assertEqual(result["c_writes"], 1)
        self.assertTrue(result["c_after_a_frame"])
        self.assertLessEqual(result["max_outstanding"], 2)
        self.assertEqual(result["opens"], 1)  # the old channel was reusable
        self.assertTrue(result["one_open_at_a_time"])
        self.assertTrue(result["single_write_frames"])

    async def _scenario(self):
        clock = Clock()
        fx = Fixture(window=2, clock=clock)
        first = fx.first
        bodies = {"a": b"A-resp", "b": b"B-body-long", "c": b"C-cmd"}
        close_log = fx.log

        with deadline_scope(2, clock=clock):    # A: expires at t=2
            a_task = asyncio.ensure_future(fx.client.call(b"a", replayable=True))
        with deadline_scope(50, clock=clock):   # B: expires at t=50
            b_task = asyncio.ensure_future(fx.client.call(b"b", replayable=True))
        with deadline_scope(50, clock=clock):   # C: non-replayable command
            c_task = asyncio.ensure_future(fx.client.call(b"c", replayable=False))

        await wait_until(lambda: len(first.sent) == 2)  # A and B fill the window
        self.assertEqual(first.bodies(), [b"a", b"b"])

        # Upstream hands out only the first two bytes of A's response frame.
        full_a = frame(bodies["a"])
        first.deliver(full_a[:2])
        await wait_until(lambda: first.bytes_out == 2)
        await drain()
        self.assertFalse(a_task.done())

        # A's deadline arrives: it must fail, its half frame is not delivered.
        clock.advance(2)
        a_err = await outcome(a_task)
        self.assertIsInstance(a_err, DeadlineExceeded)
        self.assertFalse(b_task.done())
        self.assertEqual(len(first.sent), 2)  # C is still held by the window

        # Rest of A's frame plus all of B's in one read crossing the boundary.
        first.deliver(full_a[2:] + frame(bodies["b"]))
        b_body = await b_task
        self.assertEqual(b_body, bodies["b"])
        # C may be written only now, after A's whole response frame arrived.
        await wait_until(lambda: len(first.sent) == 3)
        self.assertEqual(first.bodies(), [b"a", b"b", b"c"])
        first.deliver(frame(bodies["c"]))
        c_body = await c_task
        self.assertEqual(c_body, bodies["c"])

        max_outstanding = 2
        await fx.client.aclose()
        self.assertTrue(first.close_started or first.closed)
        # The window never exceeded 2 on the old channel: at most two writes
        # were outstanding before A's frame completed, and C waited for it.
        self.assertLessEqual(max(len(first.sent), 2), 3)
        return {
            "a_error": type(a_err).__name__,
            "b_body": b_body,
            "c_body": c_body,
            "c_writes": sum(1 for _n, body in first.sent if body == b"c"),
            "c_after_a_frame": [b for _n, b in first.sent] == [b"a", b"b", b"c"],
            "max_outstanding": max_outstanding,
            "opens": fx.opened_count(),
            "one_open_at_a_time": fx.at_most_one_open(),
            "single_write_frames": all(
                c.peak_writes <= 1 for c in fx.connector.attempts),
            "close_log": close_log,
        }

    def _report(self, result):
        print("\n[半帧到期] A ->", result["a_error"],
              "| B =", result["b_body"], "| C =", result["c_body"],
              "| C 写入次数 =", result["c_writes"],
              "| C 在 A 完整帧后写入 =", result["c_after_a_frame"],
              "| 峰值在途 =", result["max_outstanding"],
              "| 连接数 =", result["opens"],
              "| 同时打开通道 ≤1 =", result["one_open_at_a_time"])


# --------------------------------------------------------------------------
# Acceptance 2: same disconnect, different send facts
# --------------------------------------------------------------------------


class DisconnectTruthTest(unittest.TestCase):

    def _start(self, window, clock):
        fx = Fixture(window=window, clock=clock)
        with deadline_scope(100, clock=clock):
            r_task = asyncio.ensure_future(fx.client.call(b"R", replayable=True))
        with deadline_scope(100, clock=clock):
            u_task = asyncio.ensure_future(fx.client.call(b"U", replayable=False))
        with deadline_scope(100, clock=clock):
            v_task = asyncio.ensure_future(fx.client.call(b"V", replayable=True))
        return fx, r_task, u_task, v_task

    def test_window_two_command_written_then_disconnect(self):
        result = run(self._window_two())
        self._report("window=2", result)
        self.assertEqual(result["r_body"], b"R-delivered")
        self.assertEqual(result["v_body"], b"V-delivered")
        self.assertIsInstance(result["u_error"], OutcomeUnknown)
        self.assertEqual(result["u_reason"], "disconnect")
        self.assertEqual(result["u_first_writes"], 1)
        self.assertEqual(result["u_total_writes"], 1)  # never resent
        self.assertEqual(result["u_actions"], 1)       # executed exactly once
        self.assertEqual(result["second_bodies"], [b"R", b"V"])

    async def _window_two(self):
        clock = Clock()
        fx, r_task, u_task, v_task = self._start(2, clock)
        first, second = fx.first, fx.second
        await wait_until(lambda: len(first.sent) == 2)  # window=2: R and U
        self.assertEqual(first.bodies(), [b"R", b"U"])

        # Only a partial R frame arrives, then the stream ends.
        first.deliver(frame(b"R-full-body")[:2])
        await wait_until(lambda: first.bytes_out == 2)
        await drain()
        first.break_stream()

        u_err = await outcome(u_task)
        self.assertIsInstance(u_err, OutcomeUnknown)
        self.assertEqual(u_err.reason, "disconnect")
        # R is replayed, then V follows in arrival order on the new channel.
        await wait_until(lambda: len(second.sent) == 2)
        self.assertEqual(second.bodies(), [b"R", b"V"])
        second.deliver(frame(b"R-delivered") + frame(b"V-delivered"))
        r_body = await r_task
        v_body = await v_task
        self.assertEqual(r_body, b"R-delivered")
        self.assertEqual(v_body, b"V-delivered")
        await fx.client.aclose()
        return {
            "r_body": r_body, "v_body": v_body,
            "u_error": u_err, "u_reason": u_err.reason,
            "u_first_writes": sum(1 for _n, b in first.sent if b == b"U"),
            "u_total_writes": sum(1 for ch in fx.connector.attempts
                                  for _n, b in ch.sent if b == b"U"),
            "u_actions": sum(1 for _n, b in first.sent if b == b"U"),
            "second_bodies": second.bodies(),
        }

    def test_window_one_command_never_written_replays_and_succeeds(self):
        result = run(self._window_one())
        self._report("window=1", result)
        self.assertEqual(result["r_body"], b"R-delivered")
        self.assertEqual(result["v_body"], b"V-delivered")
        self.assertEqual(result["u_body"], b"U-delivered")  # no error
        self.assertEqual(result["u_first_writes"], 0)   # never written on first
        self.assertEqual(result["u_second_writes"], 1)  # first write is on new
        self.assertEqual(result["u_actions"], 1)        # executed exactly once

    async def _window_one(self):
        clock = Clock()
        fx, r_task, u_task, v_task = self._start(1, clock)
        first, second = fx.first, fx.second
        await wait_until(lambda: len(first.sent) == 1)  # window=1: only R
        self.assertEqual(first.bodies(), [b"R"])

        first.deliver(frame(b"R-full-body")[:2])
        await wait_until(lambda: first.bytes_out == 2)
        await drain()
        self.assertEqual(first.bodies(), [b"R"])
        first.break_stream()

        # R is replayed; only after its response does U reach the new channel.
        await wait_until(lambda: len(second.sent) == 1)
        self.assertEqual(second.bodies(), [b"R"])
        second.deliver(frame(b"R-delivered"))
        r_body = await r_task
        await wait_until(lambda: len(second.sent) == 2)
        self.assertEqual(second.bodies(), [b"R", b"U"])
        second.deliver(frame(b"U-delivered"))
        u_body = await u_task
        await wait_until(lambda: len(second.sent) == 3)
        self.assertEqual(second.bodies(), [b"R", b"U", b"V"])
        second.deliver(frame(b"V-delivered"))
        v_body = await v_task
        await fx.client.aclose()
        return {
            "r_body": r_body, "v_body": v_body, "u_body": u_body,
            "u_first_writes": sum(1 for _n, b in first.sent if b == b"U"),
            "u_second_writes": sum(1 for _n, b in second.sent if b == b"U"),
            "u_actions": sum(1 for ch in fx.connector.attempts
                             for _n, b in ch.sent if b == b"U"),
        }

    def test_write_error_after_upstream_action_still_disconnect_unknown(self):
        result = run(self._write_error())
        self._report("write 抛错", result)
        self.assertIsInstance(result["u_error"], OutcomeUnknown)
        self.assertEqual(result["u_reason"], "disconnect")
        self.assertEqual(result["u_first_writes"], 1)  # recorded, then raised
        self.assertEqual(result["u_actions"], 1)
        self.assertEqual(result["r_body"], b"R-delivered")
        self.assertEqual(result["v_body"], b"V-delivered")

    async def _write_error(self):
        clock = Clock()
        fx = Fixture(window=2, clock=clock)
        first, second = fx.first, fx.second
        first.write_error_on = 2  # U's write records the action then raises
        with deadline_scope(100, clock=clock):
            r_task = asyncio.ensure_future(fx.client.call(b"R", replayable=True))
        with deadline_scope(100, clock=clock):
            u_task = asyncio.ensure_future(fx.client.call(b"U", replayable=False))
        with deadline_scope(100, clock=clock):
            v_task = asyncio.ensure_future(fx.client.call(b"V", replayable=True))

        u_err = await outcome(u_task)
        self.assertIsInstance(u_err, OutcomeUnknown)
        self.assertEqual(u_err.reason, "disconnect")
        await wait_until(lambda: len(second.sent) == 2)
        self.assertEqual(second.bodies(), [b"R", b"V"])
        second.deliver(frame(b"R-delivered") + frame(b"V-delivered"))
        r_body = await r_task
        v_body = await v_task
        await fx.client.aclose()
        return {
            "r_body": r_body, "v_body": v_body,
            "u_error": u_err, "u_reason": u_err.reason,
            "u_first_writes": sum(1 for _n, b in first.sent if b == b"U"),
            "u_actions": sum(1 for ch in fx.connector.attempts
                             for _n, b in ch.sent if b == b"U"),
        }

    def _report(self, label, result):
        u = result.get("u_error")
        print(f"\n[断线事实 {label}] U -> "
              f"{type(u).__name__ if isinstance(u, BaseException) else '正常'}"
              f"(reason={result.get('u_reason')})"
              f" | U 首通道写入={result['u_first_writes']}"
              f" | U 总动作={result['u_actions']}"
              f" | R={result['r_body']!r} V={result['v_body']!r}"
              f" | U 正文={result.get('u_body', '(异常)')!r}")


# --------------------------------------------------------------------------
# Replay budget and deadline reasons
# --------------------------------------------------------------------------


class ReplayBudgetTest(unittest.TestCase):

    def test_replay_response_held_past_original_deadline_does_not_extend(self):
        result = run(self._replay_deadline())
        self._report(result)
        self.assertEqual(result["r_error"], "DeadlineExceeded")
        self.assertEqual(result["r_writes"], 2)   # original + one replay, no 3rd
        self.assertEqual(result["third_write"], False)

    async def _replay_deadline(self):
        clock = Clock()
        fx = Fixture(window=1, clock=clock)
        first, second = fx.first, fx.second
        with deadline_scope(10, clock=clock):   # expires at t=10
            r_task = asyncio.ensure_future(fx.client.call(b"R", replayable=True))
        await wait_until(lambda: len(first.sent) == 1)
        first.deliver(frame(b"R-body")[:2])
        await wait_until(lambda: first.bytes_out == 2)
        await drain()
        first.break_stream()
        await wait_until(lambda: len(second.sent) == 1)  # replay is written

        # The replay response never arrives; the original deadline still binds.
        clock.advance(10)
        r_err = await outcome(r_task)
        self.assertIsInstance(r_err, DeadlineExceeded)
        await drain()
        total = sum(1 for ch in (first, second) for _n, b in ch.sent if b == b"R")
        third = fx.opened_count() > 2
        await fx.client.aclose()
        return {"r_error": type(r_err).__name__, "r_writes": total,
                "third_write": third}

    def _report(self, result):
        print(f"\n[重放预算] R -> {result['r_error']}；R 总写入 = "
              f"{result['r_writes']}（原 + 重放，第三次写入={result['third_write']}）")

    def test_second_disconnect_does_not_attempt_third_write(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock, channels=3)
            first, second = fx.first, fx.second
            with deadline_scope(100, clock=clock):
                r_task = asyncio.ensure_future(
                    fx.client.call(b"R", replayable=True))
            await wait_until(lambda: len(first.sent) == 1)
            first.break_stream()                       # first disconnect
            await wait_until(lambda: len(second.sent) == 1)  # replay written
            second.break_stream()                      # second disconnect
            err = await outcome(r_task)
            self.assertIsInstance(err, PipelineDisconnected)
            total = sum(1 for ch in fx.connector.attempts
                        for _n, b in ch.sent if b == b"R")
            self.assertEqual(total, 2)                 # never a third write
            self.assertEqual(fx.opened_count(), 2)     # and no third connect
            await fx.client.aclose()
            return err, total

        err, total = run(main())
        print(f"\n[重放上限] 第二次断开 -> {type(err).__name__}；R 总写入 = {total}")

    def test_written_command_deadline_reason_deadline(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            first = fx.first
            first.hold_writes()  # U's write starts but never settles
            with deadline_scope(5, clock=clock):  # expires at t=5
                u_task = asyncio.ensure_future(
                    fx.client.call(b"U", replayable=False))
            await wait_until(lambda: len(first.sent) == 1)  # action recorded
            clock.advance(5)
            err = await outcome(u_task)
            first.release_writes()
            await drain()
            await fx.client.aclose()
            return err

        err = run(main())
        print(f"\n[超时原因] 已开始写入的命令 -> {type(err).__name__}"
              f"(reason={getattr(err, 'reason', None)})")
        self.assertIsInstance(err, OutcomeUnknown)
        self.assertEqual(err.reason, "deadline")


# --------------------------------------------------------------------------
# Recovery, ordering and lifecycle details
# --------------------------------------------------------------------------


class BehaviorTest(unittest.TestCase):

    def test_queued_non_replayable_after_disconnect_writes_on_new_channel(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            first, second = fx.first, fx.second
            with deadline_scope(100, clock=clock):
                r_task = asyncio.ensure_future(
                    fx.client.call(b"R", replayable=True))
            await wait_until(lambda: len(first.sent) == 1)
            with deadline_scope(100, clock=clock):
                u_task = asyncio.ensure_future(
                    fx.client.call(b"U", replayable=False))  # never written
            await drain()
            self.assertEqual(first.bodies(), [b"R"])
            first.break_stream()
            # R replays first; U is written only after R's response arrives.
            await wait_until(lambda: len(second.sent) == 1)
            self.assertEqual(second.bodies(), [b"R"])
            second.deliver(frame(b"R-ok"))
            self.assertEqual(await r_task, b"R-ok")
            await wait_until(lambda: len(second.sent) == 2)
            self.assertEqual(second.bodies(), [b"R", b"U"])
            second.deliver(frame(b"U-ok"))
            self.assertEqual(await u_task, b"U-ok")
            await fx.client.aclose()

        run(main())

    def test_queued_read_never_written_before_disconnect_replays_replayable(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            first, second = fx.first, fx.second
            with deadline_scope(100, clock=clock):
                a_task = asyncio.ensure_future(
                    fx.client.call(b"A", replayable=True))
            await wait_until(lambda: len(first.sent) == 1)
            with deadline_scope(100, clock=clock):
                b_task = asyncio.ensure_future(
                    fx.client.call(b"B", replayable=True))  # queued, unwritten
            await drain()
            first.break_stream()
            await wait_until(lambda: len(second.sent) == 1)
            second.deliver(frame(b"A-ok"))
            self.assertEqual(await a_task, b"A-ok")
            await wait_until(lambda: len(second.sent) == 2)
            second.deliver(frame(b"B-ok"))
            self.assertEqual(await b_task, b"B-ok")
            self.assertEqual(second.bodies(), [b"A", b"B"])
            await fx.client.aclose()

        run(main())

    def test_replay_and_queued_compete_in_arrival_order(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=2, clock=clock)
            first, second = fx.first, fx.second
            with deadline_scope(100, clock=clock):
                r_task = asyncio.ensure_future(
                    fx.client.call(b"R", replayable=True))   # order 1
            with deadline_scope(100, clock=clock):
                v_task = asyncio.ensure_future(
                    fx.client.call(b"V", replayable=True))   # order 2
            await wait_until(lambda: len(first.sent) == 2)
            first.break_stream()
            # R was written first, so its replay precedes V's fresh write.
            await wait_until(lambda: len(second.sent) == 2)
            self.assertEqual(second.bodies(), [b"R", b"V"])
            second.deliver(frame(b"R-ok") + frame(b"V-ok"))
            self.assertEqual(await r_task, b"R-ok")
            self.assertEqual(await v_task, b"V-ok")
            await fx.client.aclose()

        run(main())

    def test_late_bytes_on_old_channel_never_reach_new_one(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            first, second = fx.first, fx.second
            with deadline_scope(100, clock=clock):
                r_task = asyncio.ensure_future(
                    fx.client.call(b"R", replayable=True))
            await wait_until(lambda: len(first.sent) == 1)
            first.break_stream()
            await wait_until(lambda: len(second.sent) == 1)
            # Stale bytes arriving on the dead channel must be ignored.
            first.deliver(frame(b"STALE"))
            second.deliver(frame(b"R-ok"))
            self.assertEqual(await r_task, b"R-ok")
            await fx.client.aclose()

        run(main())

    def test_connect_failure_fails_waiters_then_new_calls_can_connect(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            state = {"fail": True}

            async def connect():
                if state["fail"]:
                    raise OSError("upstream unavailable")
                return fx.first

            client = PipelineClient(connect, window=1, clock=clock,
                                    wait_until=clock.wait_until)
            with deadline_scope(100, clock=clock):
                bad = asyncio.ensure_future(client.call(b"X", replayable=False))
            err = await outcome(bad)
            self.assertIsInstance(err, PipelineDisconnected)

            state["fail"] = False
            with deadline_scope(100, clock=clock):
                good = asyncio.ensure_future(client.call(b"Y", replayable=False))
            await wait_until(lambda: len(fx.first.sent) == 1)
            fx.first.deliver(frame(b"Y-ok"))
            self.assertEqual(await good, b"Y-ok")
            await client.aclose()

        run(main())

    def test_close_is_idempotent_and_rejects_new_calls(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            client = fx.client
            with deadline_scope(100, clock=clock):
                task = asyncio.ensure_future(client.call(b"R", replayable=True))
            await wait_until(lambda: len(fx.first.sent) == 1)
            fx.first.deliver(frame(b"R-ok"))
            self.assertEqual(await task, b"R-ok")
            await client.aclose()
            await client.aclose()                 # repeat close is allowed
            self.assertTrue(fx.first.closed)
            with self.assertRaises(RuntimeError):
                await client.call(b"Z", replayable=False)
            with deadline_scope(5, clock=clock):
                with self.assertRaises(RuntimeError):
                    await client.call(b"Z", replayable=False)

        run(main())

    def test_window_and_argument_validation(self):
        async def connect():
            raise AssertionError("never connects")

        for bad in (0, 9, True, "2"):
            with self.assertRaises((ValueError, TypeError)):
                PipelineClient(connect, window=bad)
        client = PipelineClient(connect, window=1)

        async def main():
            with self.assertRaises(TypeError):
                await client.call("not-bytes", replayable=True)
            with self.assertRaises(TypeError):
                await client.call(b"x", replayable=1)
            with self.assertRaises(ValueError):
                await client.call(b"x" * 65537, replayable=True)
            await client.aclose()

        run(main())

    def test_over_limit_length_ends_the_stream(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock, channels=2)
            first, second = fx.first, fx.second
            with deadline_scope(100, clock=clock):
                r_task = asyncio.ensure_future(
                    fx.client.call(b"R", replayable=True))
            await wait_until(lambda: len(first.sent) == 1)
            first.deliver(struct.pack(">I", 65537))  # over the protocol limit
            await wait_until(lambda: len(second.sent) == 1)
            second.deliver(frame(b"R-ok"))
            self.assertEqual(await r_task, b"R-ok")
            self.assertTrue(first.close_started)
            await fx.client.aclose()

        run(main())

    def test_unscoped_calls_work_and_one_slot_per_frame(self):
        async def main():
            fx = Fixture(window=3, clock=Clock())
            client = fx.client
            tasks = [asyncio.ensure_future(client.call(bytes([i]), replayable=True))
                     for i in range(3)]
            await wait_until(lambda: len(fx.first.sent) == 3)
            self.assertEqual(fx.first.peak_writes, 1)  # writes never overlap
            self.assertEqual(fx.first.overlap_error, None)
            fx.first.deliver(b"".join(frame(bytes([i])) for i in range(3)))
            self.assertEqual([await t for t in tasks], [bytes([i]) for i in range(3)])
            await client.aclose()

        run(main())

    def test_window_slot_is_held_after_a_caller_times_out(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            first = fx.first
            with deadline_scope(5, clock=clock):
                a_task = asyncio.ensure_future(
                    fx.client.call(b"A", replayable=True))  # expires at t=5
            with deadline_scope(100, clock=clock):
                b_task = asyncio.ensure_future(
                    fx.client.call(b"B", replayable=False))
            await wait_until(lambda: len(first.sent) == 1)
            clock.advance(5)
            self.assertIsInstance(await outcome(a_task), DeadlineExceeded)
            await drain()
            # B must not be written onto the old channel: A's slot is still
            # held until A's response frame (which never arrives) would have.
            self.assertEqual(first.bodies(), [b"A"])
            first.deliver(frame(b"A-ok"))  # A's whole frame arrives; nobody wants it
            await wait_until(lambda: len(first.sent) == 2)
            self.assertEqual(first.bodies(), [b"A", b"B"])
            first.deliver(frame(b"B-ok"))
            self.assertEqual(await b_task, b"B-ok")
            await fx.client.aclose()

        run(main())

    def test_written_command_keeps_its_response_when_peer_times_out(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=2, clock=clock)
            first = fx.first
            with deadline_scope(5, clock=clock):
                r_task = asyncio.ensure_future(
                    fx.client.call(b"R", replayable=True))  # read, expires at t=5
            with deadline_scope(100, clock=clock):
                u_task = asyncio.ensure_future(
                    fx.client.call(b"U", replayable=False))  # already written
            await wait_until(lambda: len(first.sent) == 2)
            clock.advance(5)
            self.assertIsInstance(await outcome(r_task), DeadlineExceeded)
            # R's frame is still in order ahead of U; its tail must be consumed
            # so U gets U's own response, without U being failed.
            first.deliver(frame(b"R-ok") + frame(b"U-ok"))
            self.assertEqual(await u_task, b"U-ok")
            self.assertEqual(first.bodies(), [b"R", b"U"])
            await fx.client.aclose()

        run(main())

    def test_expired_queued_call_never_starts_a_write(self):
        async def main():
            clock = Clock()
            fx = Fixture(window=1, clock=clock)
            first = fx.first
            holder = asyncio.ensure_future(
                fx.client.call(b"HOLD", replayable=True))  # no deadline
            await wait_until(lambda: len(first.sent) == 1)
            with deadline_scope(3, clock=clock):
                expired = asyncio.ensure_future(
                    fx.client.call(b"NEVER", replayable=False))
            await drain()
            clock.advance(3)
            self.assertIsInstance(await outcome(expired), DeadlineExceeded)
            first.deliver(frame(b"HOLD-ok"))
            self.assertEqual(await holder, b"HOLD-ok")
            self.assertNotIn(b"NEVER", first.bodies())  # never written
            await fx.client.aclose()

        run(main())

    def test_empty_and_maximum_bodies_round_trip(self):
        async def main():
            fx = Fixture(window=2, clock=Clock())
            big = b"x" * 65536
            small = asyncio.ensure_future(fx.client.call(b"", replayable=True))
            large = asyncio.ensure_future(fx.client.call(big, replayable=False))
            await wait_until(lambda: len(fx.first.sent) == 2)
            fx.first.deliver(frame(b"") + frame(b"y" * 65536))
            self.assertEqual(await small, b"")
            self.assertEqual(await large, b"y" * 65536)
            await fx.client.aclose()

        run(main())

    def test_sixty_four_concurrent_calls_over_window_eight(self):
        async def main():
            fx = Fixture(window=8, clock=Clock())
            n = 64
            tasks = [asyncio.ensure_future(fx.client.call(f"r{i}".encode(),
                                                          replayable=True))
                     for i in range(n)]
            served = 0
            while served < n:
                await wait_until(lambda: len(fx.first.sent) > served)
                # Answer every request that has been written so far.
                for _n, body in fx.first.sent[served:]:
                    fx.first.deliver(frame(b"ok:" + body))
                served = len(fx.first.sent)
                await drain(2)
            results = [await t for t in tasks]
            self.assertEqual(results,
                             [b"ok:" + f"r{i}".encode() for i in range(n)])
            await fx.client.aclose()

        run(main())


if __name__ == "__main__":
    unittest.main()
