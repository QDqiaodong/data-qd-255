import asyncio
import unittest

from deadline import DeadlineExceeded, current_deadline, deadline_scope
from deadline_envelope import deadline_scope_from_envelope
from shared_reads import SharedReads


class Clock:
    """Deterministic monotonic clock with one-shot wait_until timers."""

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


class _Gate:
    def __init__(self):
        self.event = asyncio.Event()


class Origin:
    """Event-controlled origin: load snapshots first, then blocks."""

    def __init__(self, initial):
        self.values = dict(initial)
        self.gates = {}
        self.post_gates = {}
        self.reject_errors = {}
        self.active = 0
        self.peak = 0
        self.load_count = {}
        self.loads = []
        self.deadline_seen = []

    def gate(self, key):
        gate = _Gate()
        self.gates[key] = gate
        return gate

    def release(self, key):
        self.gates.pop(key).event.set()

    async def load(self, key):
        gate = self.gates.get(key)
        if gate is None:  # unguarded keys complete immediately
            gate = self.gate(key)
            gate.event.set()
        snapshot = self.values[key]  # snapshot taken before blocking
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.load_count[key] = self.load_count.get(key, 0) + 1
        self.loads.append((key, snapshot))
        self.deadline_seen.append(current_deadline())
        try:
            await gate.event.wait()
            post = self.post_gates.get(key)
            if post is not None:
                await post.wait()
            return snapshot
        finally:
            self.active -= 1

    async def store(self, key, value):
        if key in self.reject_errors:
            raise self.reject_errors[key]  # definitively not committed
        self.values[key] = value


def run(coro):
    return asyncio.run(coro)


async def wait_until(predicate, tries=100):
    """Yield control until predicate holds (tasks spawned mid-pass run later)."""
    for _ in range(tries):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition was not reached after draining")


async def drain(times=5):
    for _ in range(times):
        await asyncio.sleep(0)


async def error_of(task):
    try:
        await task
    except BaseException as exc:
        return exc
    raise AssertionError("task was expected to fail but completed")


ENVELOPE = {"version": 1, "unit": "ms", "budget_ms": 10_000}


class AcceptanceTest(unittest.TestCase):
    """End-to-end scenario driven only through public entry points."""

    def _build(self):
        clock = Clock()
        origin = Origin({
            "cfg": b"old-v1",
            "other": b"other-v",
            "extra": b"extra-v",
        })
        origin.gate("cfg")    # old configuration callback pinned at origin
        origin.gate("other")  # occupies the second load slot
        reads = SharedReads(
            origin.load, origin.store, max_loads=2,
            clock=clock, wait_until=clock.wait_until)
        return clock, origin, reads

    def _start_common(self, clock, reads):
        # Long-budget request for the hot key: starts the single cfg load.
        with deadline_scope(100, clock=clock):
            long_task = asyncio.ensure_future(reads.read("cfg"))
        # Short budget restored from an envelope (10s, transit 0): merges.
        with deadline_scope_from_envelope(ENVELOPE, transit_ms=0, clock=clock):
            short_task = asyncio.ensure_future(reads.read("cfg"))
        # Another key takes the second slot.
        with deadline_scope(100, clock=clock):
            other_task = asyncio.ensure_future(reads.read("other"))
        return long_task, short_task, other_task

    def test_publish_succeeds(self):
        result = run(self._publish_succeeds())
        self._print_observations("发布成功", result)
        self.assertEqual(result["short_error"], "DeadlineExceeded")
        self.assertEqual(result["extra_error"], "DeadlineExceeded")
        self.assertEqual(result["long_value"], b"new-v2")
        self.assertEqual(result["new_value"], b"new-v2")
        self.assertEqual(result["final_value"], b"new-v2")
        self.assertEqual(result["cfg_loads"], 1)
        self.assertNotIn("extra", result["load_count"])
        self.assertEqual(result["peak"], 2)

    async def _publish_succeeds(self):
        clock, origin, reads = self._build()
        long_task, short_task, other_task = self._start_common(clock, reads)
        await wait_until(lambda: origin.active == 2)  # both loads start and block
        self.assertEqual(origin.active, 2)
        self.assertEqual(origin.load_count["cfg"], 1)

        # Short (envelope-restored) request reaches its t=10 deadline.
        clock.advance(10)
        short_err = await error_of(short_task)
        self.assertIsInstance(short_err, DeadlineExceeded)
        self.assertFalse(long_task.done())  # long request keeps waiting
        self.assertEqual(origin.load_count["cfg"], 1)  # still one origin read

        # Both slots busy; the write uses its own channel and still completes.
        await reads.replace("cfg", b"new-v2")
        await asyncio.sleep(0)
        long_value = await long_task          # original long reader
        new_value = await reads.read("cfg")   # reader arriving after publish

        # Independent key with a short budget while every slot is occupied.
        with deadline_scope(5, clock=clock):  # t=10 -> expires t=15
            extra_task = asyncio.ensure_future(reads.read("extra"))
        await drain()
        self.assertNotIn("extra", origin.load_count)
        clock.advance(6)  # t=16: queued reader expires before a slot frees
        extra_err = await error_of(extra_task)
        self.assertIsInstance(extra_err, DeadlineExceeded)
        self.assertNotIn("extra", origin.load_count)

        # Free the other key; the stale cfg callback stays pinned at origin.
        origin.release("other")
        other_value = await other_task
        self.assertEqual(other_value, b"other-v")
        self.assertNotIn("extra", origin.load_count)  # stale queue entry dropped
        self.assertLessEqual(origin.peak, 2)

        # The old callback finally returns its late old snapshot: discarded.
        origin.release("cfg")
        await drain()
        final_value = await reads.read("cfg")

        return {
            "long_value": long_value,
            "new_value": new_value,
            "final_value": final_value,
            "short_error": type(short_err).__name__,
            "extra_error": type(extra_err).__name__,
            "cfg_loads": origin.load_count["cfg"],
            "load_count": dict(origin.load_count),
            "peak": origin.peak,
        }

    def test_publish_rejected(self):
        result = run(self._publish_rejected())
        self._print_observations("发布被拒", result)
        self.assertEqual(result["store_error"], "RuntimeError")
        self.assertEqual(result["short_error"], "DeadlineExceeded")
        self.assertEqual(result["extra_error"], "DeadlineExceeded")
        self.assertEqual(result["long_value"], b"old-v1")
        self.assertEqual(result["post_failure_value"], b"old-v1")
        self.assertEqual(result["cfg_loads"], 1)
        self.assertNotIn("extra", result["load_count"])
        self.assertEqual(result["peak"], 2)

    async def _publish_rejected(self):
        clock, origin, reads = self._build()
        reject = RuntimeError("store rejected for cfg")
        origin.reject_errors["cfg"] = reject
        long_task, short_task, other_task = self._start_common(clock, reads)
        await wait_until(lambda: origin.active == 2)

        clock.advance(10)
        short_err = await error_of(short_task)
        self.assertIsInstance(short_err, DeadlineExceeded)

        # A definite non-commit is reported unchanged and changes no state.
        try:
            await reads.replace("cfg", b"new-v2")
        except RuntimeError as exc:
            store_err = exc
        else:
            raise AssertionError("rejected replace must raise")
        self.assertIs(store_err, reject)
        self.assertFalse(long_task.done())

        # A read arriving after the failed publish merges onto load #1.
        post_task = asyncio.ensure_future(reads.read("cfg"))
        await drain()
        self.assertEqual(origin.load_count["cfg"], 1)

        with deadline_scope(5, clock=clock):
            extra_task = asyncio.ensure_future(reads.read("extra"))
        await drain()
        clock.advance(6)
        extra_err = await error_of(extra_task)
        self.assertNotIn("extra", origin.load_count)

        origin.release("other")
        await other_task
        self.assertLessEqual(origin.peak, 2)

        # Old callback returns: both still-valid readers get the old value.
        origin.release("cfg")
        long_value = await long_task
        post_failure_value = await post_task

        return {
            "store_error": type(store_err).__name__,
            "short_error": type(short_err).__name__,
            "extra_error": type(extra_err).__name__,
            "long_value": long_value,
            "post_failure_value": post_failure_value,
            "cfg_loads": origin.load_count["cfg"],
            "load_count": dict(origin.load_count),
            "peak": origin.peak,
        }

    def _print_observations(self, title, result):
        print(f"\n[{title}] 读值: 原长请求={result.get('long_value')!r} "
              f"新读者={result.get('new_value', result.get('post_failure_value'))!r} "
              f"末次={result.get('final_value', '(场景结束)')!r}；"
              f"短请求错误={result['short_error']}，extra 错误={result['extra_error']}；"
              f"cfg 回源次数={result['cfg_loads']}，各键回源={result['load_count']}，"
              f"回源并发峰值={result['peak']}")


class SharedReadsBehaviorTest(unittest.TestCase):

    def test_explicit_cancel_only_ends_that_reader(self):
        async def main():
            origin = Origin({"k": b"v1"})
            origin.gate("k")
            reads = SharedReads(origin.load, origin.store, max_loads=2)
            t1 = asyncio.ensure_future(reads.read("k"))  # no active scope
            with deadline_scope(50):
                t2 = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: origin.active == 1)
            self.assertEqual(origin.load_count["k"], 1)

            t1.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t1
            self.assertFalse(t2.done())
            self.assertEqual(origin.active, 1)  # origin callback untouched

            origin.release("k")
            self.assertEqual(await t2, b"v1")  # shared delivery still works
            self.assertEqual(origin.load_count["k"], 1)
        run(main())

    def test_load_failure_is_delivered_then_retry_succeeds(self):
        async def main():
            calls = 0

            async def flaky_load(key):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise RuntimeError("origin boom")
                return b"recovered"

            async def store(key, value):
                pass

            reads = SharedReads(flaky_load, store, max_loads=2)
            r1 = asyncio.ensure_future(reads.read("k"))
            r2 = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: r1.done() and r2.done())
            err1 = await error_of(r1)
            err2 = await error_of(r2)
            self.assertIsInstance(err1, RuntimeError)
            self.assertIs(err1, err2)  # same origin exception for both
            self.assertEqual(calls, 1)

            self.assertEqual(await reads.read("k"), b"recovered")
            self.assertEqual(calls, 2)  # fresh attempt after the failure
        run(main())

    def test_deadline_wins_at_the_same_instant_as_delivery(self):
        async def main():
            clock = Clock()
            origin = Origin({"k": b"old"})
            origin.gate("k")
            reads = SharedReads(
                origin.load, origin.store, max_loads=2,
                clock=clock, wait_until=clock.wait_until)
            with deadline_scope(10, clock=clock):  # expires exactly at t=10
                reader = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: origin.active == 1)

            clock.advance(10)  # timer becomes due; watchdog not yet resumed
            await reads.replace("k", b"new")  # delivery happens in this step
            err = await error_of(reader)
            self.assertIsInstance(err, DeadlineExceeded)  # deadline wins tie
            self.assertEqual(await reads.read("k"), b"new")  # value itself fine
        run(main())

    def test_parent_narrowing_envelope_restore_and_unscoped_load(self):
        async def main():
            clock = Clock()
            origin = Origin({"k": b"v"})
            origin.gate("k")
            reads = SharedReads(
                origin.load, origin.store, max_loads=2,
                clock=clock, wait_until=clock.wait_until)

            with deadline_scope(10, clock=clock):  # parent expires at t=10
                with deadline_scope(3, clock=clock):  # child narrows to t=3
                    child = asyncio.ensure_future(reads.read("k"))
                # Envelope restores a 2s budget inside the 10s parent -> t=2.
                with deadline_scope_from_envelope(
                        {"version": 1, "unit": "ms", "budget_ms": 2000},
                        transit_ms=0, clock=clock):
                    envelope_reader = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: origin.active == 1)
            self.assertEqual(origin.load_count["k"], 1)  # merged onto one load

            clock.advance(2)
            self.assertIsInstance(await error_of(envelope_reader),
                                  DeadlineExceeded)
            self.assertFalse(child.done())
            clock.advance(1)
            self.assertIsInstance(await error_of(child), DeadlineExceeded)

            origin.release("k")
            await drain()
            # Shared origin work never runs under a request deadline.
            self.assertEqual(origin.deadline_seen, [None])
        run(main())

    def test_expired_read_never_starts_load(self):
        async def main():
            clock = Clock()
            origin = Origin({"k": b"v", "a": b"x"})
            origin.gate("a")
            reads = SharedReads(
                origin.load, origin.store, max_loads=1,
                clock=clock, wait_until=clock.wait_until)

            with deadline_scope(0, clock=clock):
                with self.assertRaises(DeadlineExceeded):
                    await reads.read("k")
            self.assertNotIn("k", origin.load_count)

            # Occupy the only slot with another key, then queue an expiring read.
            holder = asyncio.ensure_future(reads.read("a"))
            await wait_until(lambda: origin.active == 1)
            with deadline_scope(5, clock=clock):
                queued = asyncio.ensure_future(reads.read("k"))
            await drain()
            clock.advance(6)
            self.assertIsInstance(await error_of(queued), DeadlineExceeded)
            origin.release("a")
            await holder
            self.assertNotIn("k", origin.load_count)  # stale queue never dispatched
            self.assertEqual(origin.peak, 1)
        run(main())

    def test_slot_returns_only_after_callback_finishes_cleanup(self):
        async def main():
            clock = Clock()
            origin = Origin({"k": b"v", "j": b"w"})
            origin.gate("k")
            phase2 = asyncio.Event()
            origin.post_gates["k"] = phase2
            reads = SharedReads(
                origin.load, origin.store, max_loads=1,
                clock=clock, wait_until=clock.wait_until)

            with deadline_scope(5, clock=clock):
                expiring = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: origin.active == 1)
            clock.advance(6)
            self.assertIsInstance(await error_of(expiring), DeadlineExceeded)

            survivor = asyncio.ensure_future(reads.read("k"))  # joins running load
            queued = asyncio.ensure_future(reads.read("j"))    # needs the slot
            await drain()
            self.assertEqual(origin.active, 1)
            self.assertNotIn("j", origin.load_count)

            origin.release("k")  # main gate opens, cleanup phase still pending
            await drain()
            self.assertEqual(origin.active, 1)  # slot still held during cleanup
            self.assertNotIn("j", origin.load_count)

            phase2.set()  # callback actually exits now
            self.assertEqual(await survivor, b"v")
            self.assertEqual(await queued, b"w")
            self.assertEqual(origin.peak, 1)  # never two concurrent loads
        run(main())

    def test_late_snapshot_after_publish_is_never_redelivered(self):
        async def main():
            origin = Origin({"k": b"old"})
            origin.gate("k")
            reads = SharedReads(origin.load, origin.store, max_loads=2)
            reader = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: origin.active == 1)
            await reads.replace("k", b"new")
            self.assertEqual(await reader, b"new")
            origin.release("k")  # stale old callback returns late
            await drain()
            self.assertEqual(await reads.read("k"), b"new")
            self.assertEqual(origin.load_count["k"], 1)
        run(main())

    def test_failed_publish_keeps_inflight_read_eligible(self):
        async def main():
            origin = Origin({"k": b"old"})
            origin.gate("k")
            origin.reject_errors["k"] = RuntimeError("no commit")
            reads = SharedReads(origin.load, origin.store, max_loads=2)
            reader = asyncio.ensure_future(reads.read("k"))
            await wait_until(lambda: origin.active == 1)
            with self.assertRaises(RuntimeError):
                await reads.replace("k", b"new")
            later = asyncio.ensure_future(reads.read("k"))
            await drain()
            self.assertEqual(origin.load_count["k"], 1)  # still merged
            origin.release("k")
            self.assertEqual(await reader, b"old")
            self.assertEqual(await later, b"old")
        run(main())

    def test_max_loads_validation(self):
        async def load(key):
            return b""

        async def store(key, value):
            pass

        for bad, error in ((0, ValueError), (65, ValueError),
                           (True, TypeError), ("2", TypeError)):
            with self.assertRaises(error):
                SharedReads(load, store, max_loads=bad)
        for good in (1, 64):
            SharedReads(load, store, max_loads=good)

    def test_acceptance_workload_scale_64_keys_256_reads(self):
        async def main():
            n_keys, n_reads, n_slots = 64, 256, 64
            origin = Origin({f"k{i:03d}": f"v{i}".encode() for i in range(n_keys)})
            for i in range(n_keys):
                origin.gate(f"k{i:03d}")
            reads = SharedReads(origin.load, origin.store, max_loads=n_slots)

            # 256 reads distributed over the 64 supported keys (4 readers/key).
            keys = [f"k{i % n_keys:03d}" for i in range(n_reads)]
            tasks = [asyncio.ensure_future(reads.read(key)) for key in keys]
            await wait_until(lambda: origin.active == n_keys)
            self.assertLessEqual(origin.peak, n_slots)      # hard concurrency cap
            self.assertEqual(sum(origin.load_count.values()), n_keys)  # one load/key

            # One writer per key, all publishing while loads are still blocked.
            writes = [reads.replace(f"k{i:03d}", f"new{i}".encode())
                      for i in range(n_keys)]
            await asyncio.gather(*writes)
            await asyncio.gather(*tasks)  # every waiting reader gets its new value
            for i, key in enumerate(keys):
                self.assertEqual(tasks[i].result(),
                                 f"new{int(key[1:])}".encode())

            for i in range(n_keys):  # blocked old callbacks settle afterwards
                origin.release(f"k{i:03d}")
            # Re-reading every key still returns the published value, no reload.
            follow_ups = await asyncio.gather(
                *(reads.read(f"k{i:03d}") for i in range(n_keys)))
            for i, value in enumerate(follow_ups):
                self.assertEqual(value, f"new{i}".encode())
            self.assertEqual(sum(origin.load_count.values()), n_keys)
            self.assertLessEqual(origin.peak, n_slots)
        run(main())

    def test_queued_load_is_superseded_by_publish_without_touching_origin(self):
        async def main():
            origin = Origin({"a": b"a-v", "b": b"b-old"})
            origin.gate("a")  # occupies the single slot
            reads = SharedReads(origin.load, origin.store, max_loads=1)

            holder = asyncio.ensure_future(reads.read("a"))
            await wait_until(lambda: origin.active == 1)
            queued = asyncio.ensure_future(reads.read("b"))  # waits for the slot
            await drain()
            self.assertNotIn("b", origin.load_count)

            # Publish b while its load is still queued: the queued origin read
            # must never start and the reader receives the committed value.
            await reads.replace("b", b"b-new")
            self.assertEqual(await queued, b"b-new")
            self.assertNotIn("b", origin.load_count)

            origin.release("a")
            self.assertEqual(await holder, b"a-v")
            self.assertEqual(await reads.read("b"), b"b-new")
            self.assertNotIn("b", origin.load_count)  # still no origin load for b
        run(main())

    def test_default_real_clock_deadline_and_cancel_need_no_injection(self):
        async def main():
            origin = Origin({"k": b"v"})
            origin.gate("k")
            reads = SharedReads(origin.load, origin.store, max_loads=1)

            with deadline_scope(0.05):  # real monotonic clock, real loop sleep
                with self.assertRaises(DeadlineExceeded):
                    await reads.read("k")
            self.assertEqual(origin.active, 1)  # origin work outlived the reader

            survivor = asyncio.ensure_future(reads.read("k"))
            await drain()
            survivor.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await survivor

            origin.release("k")
            await wait_until(lambda: origin.active == 0)
            self.assertEqual(await reads.read("k"), b"v")
        run(main())


if __name__ == "__main__":
    unittest.main()
