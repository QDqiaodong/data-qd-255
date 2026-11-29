"""Acceptance scenarios for managed_execution (gateway restart, revoke
races, orphaned jobs), driven through a local channel that carries the real
``Source.handle`` over the real ``PipelineClient`` framing."""
import asyncio
import json
import os
import struct
import tempfile
import unittest

from deadline import DeadlineExceeded, deadline_scope
from pipeline_client import OutcomeUnknown, PipelineClient
from managed_execution import (
    CommandConflict,
    DependencyUnavailable,
    Gateway,
    JobFailed,
    Source,
)


# --------------------------------------------------------------------------
# Deterministic clock and local upstream channel (public interfaces only)
# --------------------------------------------------------------------------


class Clock:
    """Controllable monotonic clock; time moves only when the test says so."""

    def __init__(self, now=0.0):
        self.now = now
        self._timers = []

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
        await event.wait()


class UpstreamChannel:
    """One connection towards the shared ``Source``.

    Every written frame spawns a concurrent ``source.handle`` task (so a
    job blocked in ``run`` never blocks later frames on this connection),
    while responses are appended in strict write order, as the pipeline
    contract requires. Closing or breaking the connection cancels only the
    delivery wait; handle/run tasks upstream keep going.
    """

    def __init__(self, hub):
        self.hub = hub
        self.closed = False
        self._incoming = bytearray()
        self._readable = asyncio.Event()
        self._pending = []          # response futures, in write order
        self._new_pending = asyncio.Event()
        self._delivery = asyncio.ensure_future(self._deliver_loop())

    # --- client-facing channel interface ---
    async def write(self, data):
        if self.closed:
            raise OSError("write on a closed channel")
        (length,) = struct.unpack(">I", data[:4])
        body = data[4:4 + length]
        self.hub.requests.append(json.loads(body.decode("utf-8")))
        future = asyncio.get_running_loop().create_future()
        self._pending.append(future)
        self._new_pending.set()
        asyncio.ensure_future(self._serve(body, future))

    async def read(self, limit):
        while not self._incoming:
            if self.closed:
                return b""
            self._readable.clear()
            await self._readable.wait()
        take = min(limit, len(self._incoming))
        data = bytes(self._incoming[:take])
        del self._incoming[:take]
        return data

    async def close(self):
        self._shutdown()

    # --- test side ---
    def break_stream(self):
        self._shutdown()

    def _shutdown(self):
        if self.closed:
            return
        self.closed = True
        self._readable.set()
        self._new_pending.set()
        self._delivery.cancel()

    # --- internals ---
    async def _serve(self, body, future):
        response = await self.hub.source.handle(body)
        self.hub.completed.append((json.loads(body.decode("utf-8")),
                                   json.loads(response.decode("utf-8"))))
        if not future.done():
            future.set_result(response)

    async def _deliver_loop(self):
        while True:
            while not self._pending:
                self._new_pending.clear()
                await self._new_pending.wait()
            future = self._pending[0]
            response = await future
            self._pending.pop(0)
            if self.hub.hold_responses:
                await self.hub.response_gate.wait()
            self._incoming += struct.pack(">I", len(response)) + response
            self._readable.set()


class UpstreamHub:
    """Hands out fresh channels to one long-lived ``Source``; records traffic."""

    def __init__(self, source):
        self.source = source
        self.channels = []
        self.requests = []    # decoded request dicts, arrival order
        self.completed = []   # (request, response) once handle returned
        self.hold_responses = False
        self.response_gate = asyncio.Event()
        self.fail_connects = 0

    async def connect(self):
        if self.fail_connects:
            self.fail_connects -= 1
            raise OSError("upstream connect failed")
        channel = UpstreamChannel(self)
        self.channels.append(channel)
        return channel

    def activations_of(self, command_id):
        return [r for r in self.requests
                if r.get("op") == "activate" and r.get("command_id") == command_id]

    def executions(self):
        return [r for r in self.requests if r.get("op") == "execute"]

    def completed_for(self, op, command_id):
        return [resp for req, resp in self.completed
                if req.get("op") == op and req.get("command_id") == command_id]


class World:
    """One persistent upstream plus a gateway state path in a temp dir."""

    def __init__(self, tmpdir, run=None, before_admission=None):
        self.clock = Clock()
        self.run_calls = []
        if run is None:
            async def run(key, generation, job_id, payload):
                self.run_calls.append((key, generation, job_id))
                return b"ok:" + job_id.encode("utf-8")
        self.source = Source(run, before_admission=before_admission)
        self.hub = UpstreamHub(self.source)
        self.path = os.path.join(tmpdir, "gateway-state.json")

    def new_gateway(self):
        client = PipelineClient(self.hub.connect, window=4,
                                clock=self.clock,
                                wait_until=self.clock.wait_until)
        return Gateway(self.path, client), client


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


async def apply_and_reopen(world, command_id, key):
    """Apply ``command_id`` upstream, drop the confirmation before the
    gateway receives it, stop that gateway, and reopen the same data path."""
    gw1, client1 = world.new_gateway()
    world.hub.hold_responses = True
    with deadline_scope(30, clock=world.clock):
        activation = asyncio.ensure_future(gw1.activate(command_id, key))
    # Upstream applied and confirmed; the response is still held back.
    await wait_until(lambda: world.hub.completed_for("activate", command_id))
    activation.cancel()               # the gateway process stops here
    await outcome(activation)
    await client1.aclose()
    world.hub.hold_responses = False
    world.hub.response_gate.set()
    return world.new_gateway()


# --------------------------------------------------------------------------
# Acceptance 1: restart reconciles the original generation, one activation
# --------------------------------------------------------------------------


class RestartReconcileTest(unittest.TestCase):

    def test_reopen_reconciles_with_single_activation_write(self):
        run(self._scenario())

    async def _scenario(self):
        with tempfile.TemporaryDirectory() as tmp:
            world = World(tmp)
            gateway, client = await apply_and_reopen(world, "open-A", "key-1")
            try:
                # The reopened gateway reconciles open-A to its original
                # generation; the upstream saw exactly one activation.
                with deadline_scope(30, clock=world.clock):
                    status_a, gen_a = await gateway.reconcile("open-A")
                self.assertEqual((status_a, gen_a), ("applied", 1))
                self.assertEqual(len(world.hub.activations_of("open-A")), 1)

                # A repeated call after reopen points to the same intent and
                # causes no further upstream traffic at all.
                before = len(world.hub.requests)
                with deadline_scope(30, clock=world.clock):
                    self.assertEqual(await gateway.activate("open-A", "key-1"),
                                     ("applied", gen_a))
                self.assertEqual(len(world.hub.requests), before)

                # Same id, different key: CommandConflict, zero upstream writes.
                with self.assertRaises(CommandConflict):
                    await gateway.activate("open-A", "key-2")
                self.assertEqual(len(world.hub.requests), before)

                # Concurrent same-id calls share one intent: one write.
                with deadline_scope(30, clock=world.clock):
                    results = await asyncio.gather(*[
                        gateway.activate("open-C", "key-2") for _ in range(3)])
                self.assertEqual(results, [("applied", 1)] * 3)
                self.assertEqual(len(world.hub.activations_of("open-C")), 1)

                # key-2's generation is still open: a definite not_applied.
                with deadline_scope(30, clock=world.clock):
                    self.assertEqual(await gateway.activate("open-D", "key-2"),
                                     ("not_applied", None))

                # No evidence either way: the activation never left (connect
                # failed), the query finds no record -> stays pending.
                world.hub.channels[-1].break_stream()
                await drain()
                world.hub.fail_connects = 1
                with deadline_scope(30, clock=world.clock):
                    self.assertEqual(await gateway.activate("open-E", "key-3"),
                                     ("pending", None))
                with deadline_scope(30, clock=world.clock):
                    self.assertEqual(await gateway.reconcile("open-E"),
                                     ("pending", None))
                self.assertEqual(len(world.hub.activations_of("open-E")), 0)

                # Dependency actions while pending / not_applied: zero jobs.
                executions_before = len(world.hub.executions())
                with self.assertRaises(DependencyUnavailable) as ctx:
                    await gateway.execute("open-E", "job-pending", b"x")
                self.assertEqual(ctx.exception.reason, "pending")
                with self.assertRaises(DependencyUnavailable) as ctx:
                    await gateway.execute("open-D", "job-na", b"x")
                self.assertEqual(ctx.exception.reason, "not_applied")
                self.assertEqual(len(world.hub.executions()), executions_before)

                # Unknown local command ids.
                with self.assertRaises(KeyError):
                    await gateway.reconcile("open-unknown")
                with self.assertRaises(KeyError):
                    await gateway.execute("open-unknown", "job-x", b"x")

                report = {}
                for cid in ("open-A", "open-C", "open-D", "open-E"):
                    with deadline_scope(30, clock=world.clock):
                        report[cid] = await gateway.reconcile(cid)
                print("\n[重开核对] " + "; ".join(
                    f"{cid} -> {status}/{gen if gen is not None else '-'}"
                    for cid, (status, gen) in report.items())
                    + f" | open-A 开通写入 = "
                      f"{len(world.hub.activations_of('open-A'))}"
                    + f" | 待核对/未生效作业提交 = {len(world.hub.executions())}")
                self.assertEqual(report["open-A"], ("applied", 1))
                self.assertEqual(report["open-C"], ("applied", 1))
                self.assertEqual(report["open-D"], ("not_applied", None))
                self.assertEqual(report["open-E"], ("pending", None))
            finally:
                await client.aclose()


# --------------------------------------------------------------------------
# Acceptance 2: revocation races admission; old commands stay on their
# generation; a new generation is distinguishable and usable
# --------------------------------------------------------------------------


class RevokeRaceTest(unittest.TestCase):

    def test_revoke_waits_running_rejects_queued_and_new_generation_works(self):
        run(self._scenario())

    async def _scenario(self):
        with tempfile.TemporaryDirectory() as tmp:
            reached = {"running": asyncio.Event(), "queued": asyncio.Event()}
            gates = {"running": asyncio.Event(), "queued": asyncio.Event()}
            run_calls = []

            async def run_job(key, generation, job_id, payload):
                run_calls.append((key, generation, job_id))
                if job_id == "running":
                    reached["running"].set()
                    await gates["running"].wait()
                return b"result:" + job_id.encode("utf-8")

            async def stop_point(key, generation, job_id):
                if job_id == "queued":
                    reached["queued"].set()
                    await gates["queued"].wait()

            world = World(tmp, run=run_job, before_admission=stop_point)
            gateway, client = await apply_and_reopen(world, "open-A", "key-1")
            try:
                # The reopened gateway reconciles first.
                with deadline_scope(30, clock=world.clock):
                    status_a, gen_a = await gateway.reconcile("open-A")
                self.assertEqual((status_a, gen_a), ("applied", 1))
                self.assertEqual(len(world.hub.activations_of("open-A")), 1)

                # `running` enters run() and blocks; `queued` parks at the
                # before_admission stop point without any eligibility.
                with deadline_scope(300, clock=world.clock):
                    running_task = asyncio.ensure_future(
                        gateway.execute("open-A", "running", b"run-payload"))
                await wait_until(lambda: reached["running"].is_set())
                with deadline_scope(300, clock=world.clock):
                    queued_task = asyncio.ensure_future(
                        gateway.execute("open-A", "queued", b"queued-payload"))
                await wait_until(lambda: reached["queued"].is_set())
                self.assertEqual(run_calls, [("key-1", gen_a, "running")])

                revoke_task = asyncio.ensure_future(
                    world.source.revoke("key-1", gen_a))
                await drain()
                self.assertFalse(world.source.is_open("key-1", gen_a))
                self.assertFalse(revoke_task.done())  # waits for `running`

                # Another activation while the generation waits out its
                # revocation: a definite not_applied upstream (its response
                # is queued behind the two job responses on this ordered
                # pipeline, so the gateway call resolves later).
                with deadline_scope(300, clock=world.clock):
                    openx_task = asyncio.ensure_future(
                        gateway.activate("open-X", "key-1"))
                await wait_until(
                    lambda: world.hub.completed_for("activate", "open-X"))
                self.assertEqual(
                    world.hub.completed_for("activate", "open-X")[-1]["status"],
                    "not_applied")
                self.assertFalse(openx_task.done())

                # Release `running`: revocation returns while `queued` is
                # still parked, and the admitted job keeps its own result.
                gates["running"].set()
                await wait_until(lambda: revoke_task.done())
                self.assertFalse(gates["queued"].is_set())
                self.assertEqual(await running_task, b"result:running")

                # Release the stop point: `queued` is rejected as retired
                # and never ran.
                gates["queued"].set()
                queued_err = await outcome(queued_task)
                self.assertIsInstance(queued_err, DependencyUnavailable)
                self.assertEqual(queued_err.reason, "retired")
                self.assertEqual(run_calls, [("key-1", gen_a, "running")])
                self.assertEqual(await openx_task, ("not_applied", None))

                # A new generation for the same key, distinguishable.
                with deadline_scope(30, clock=world.clock):
                    status_b, gen_b = await gateway.activate("open-B", "key-1")
                self.assertEqual(status_b, "applied")
                self.assertNotEqual(gen_b, gen_a)

                # The old command's job still targets its retired generation.
                with deadline_scope(30, clock=world.clock):
                    old_err = await outcome(gateway.execute("open-A", "late-old", b"x"))
                self.assertIsInstance(old_err, DependencyUnavailable)
                self.assertEqual(old_err.reason, "retired")
                self.assertEqual(len(run_calls), 1)

                # The new command's job runs; the callback observes gen_b.
                with deadline_scope(30, clock=world.clock):
                    result_b = await gateway.execute("open-B", "job-b", b"b-payload")
                self.assertEqual(result_b, b"result:job-b")
                self.assertEqual(run_calls[-1], ("key-1", gen_b, "job-b"))

                # open-X's historical result is stable under the new generation.
                with deadline_scope(30, clock=world.clock):
                    self.assertEqual(await gateway.reconcile("open-X"),
                                     ("not_applied", None))

                print(f"\n[撤销竞态] open-A 代={gen_a} open-B 代={gen_b}"
                      f" | queued -> {type(queued_err).__name__}"
                      f"(reason={queued_err.reason})"
                      f" | late-old -> {type(old_err).__name__}"
                      f"(reason={old_err.reason})"
                      f" | 实际作业 = {run_calls}"
                      f" | queued 作业次数 = "
                      f"{sum(1 for c in run_calls if c[2] == 'queued')}")
            finally:
                await client.aclose()


# --------------------------------------------------------------------------
# Acceptance 3: orphaned job (OutcomeUnknown) still gates revocation;
# expired deadlines never reach the channel
# --------------------------------------------------------------------------


class OrphanRevokeTest(unittest.TestCase):

    def test_revoke_outlives_orphan_and_expired_deadline_never_submits(self):
        run(self._scenario())

    async def _scenario(self):
        with tempfile.TemporaryDirectory() as tmp:
            orphan_started = asyncio.Event()
            orphan_gate = asyncio.Event()
            run_calls = []

            async def run_job(key, generation, job_id, payload):
                run_calls.append((key, generation, job_id))
                if job_id == "orphan":
                    orphan_started.set()
                    await orphan_gate.wait()
                return b"done:" + job_id.encode("utf-8")

            world = World(tmp, run=run_job)
            gateway, client = world.new_gateway()
            try:
                with deadline_scope(30, clock=world.clock):
                    status_b, gen_b = await gateway.activate("open-B", "key-1")
                self.assertEqual((status_b, gen_b), ("applied", 1))

                # `orphan` enters run() and blocks; its response channel is
                # discarded, so the gateway learns nothing (OutcomeUnknown).
                with deadline_scope(300, clock=world.clock):
                    orphan_task = asyncio.ensure_future(
                        gateway.execute("open-B", "orphan", b"data"))
                await wait_until(lambda: orphan_started.is_set())
                world.hub.channels[-1].break_stream()
                orphan_err = await outcome(orphan_task)
                self.assertIsInstance(orphan_err, OutcomeUnknown)
                self.assertEqual(orphan_err.reason, "disconnect")

                revoke_task = asyncio.ensure_future(
                    world.source.revoke("key-1", gen_b))
                await drain()
                before_exit = (revoke_task.done(),
                               world.source.is_open("key-1", gen_b))
                self.assertEqual(before_exit, (False, False))

                # After revocation started the generation admits nothing new.
                with deadline_scope(30, clock=world.clock):
                    late_err = await outcome(gateway.execute("open-B", "late", b"x"))
                self.assertIsInstance(late_err, DependencyUnavailable)
                self.assertEqual(late_err.reason, "retired")
                self.assertEqual(run_calls, [("key-1", gen_b, "orphan")])

                # Revocation returns only when the orphan's run truly exits;
                # the orphan ran exactly once.
                orphan_gate.set()
                await wait_until(lambda: revoke_task.done())
                after_exit = (revoke_task.done(),
                              world.source.is_open("key-1", gen_b))
                self.assertEqual(after_exit, (True, False))
                self.assertEqual(run_calls, [("key-1", gen_b, "orphan")])

                # An already-expired deadline never reaches the channel.
                executions_before = len(world.hub.executions())
                with deadline_scope(5, clock=world.clock):
                    world.clock.advance(10)
                    with self.assertRaises(DeadlineExceeded):
                        await gateway.execute("open-B", "expired", b"x")
                self.assertEqual(len(world.hub.executions()), executions_before)

                print(f"\n[孤儿撤销] orphan 退出前: revoke 完成={before_exit[0]}"
                      f" is_open={before_exit[1]}"
                      f" | 退出后: revoke 完成={after_exit[0]}"
                      f" is_open={after_exit[1]}"
                      f" | orphan -> {type(orphan_err).__name__}"
                      f"(reason={orphan_err.reason})"
                      f" | orphan 执行次数 = "
                      f"{sum(1 for c in run_calls if c[2] == 'orphan')}"
                      f" | late -> {type(late_err).__name__}"
                      f"(reason={late_err.reason})"
                      f" | 过期后通道作业帧增量 = "
                      f"{len(world.hub.executions()) - executions_before}")
            finally:
                await client.aclose()


# --------------------------------------------------------------------------
# Contract details: validation, job failure mapping, self-healing settle,
# and upstream unit behaviors that must not regress
# --------------------------------------------------------------------------


class ContractTest(unittest.TestCase):

    def test_validation_and_keyerror_precedence(self):
        async def main():
            with tempfile.TemporaryDirectory() as tmp:
                world = World(tmp)
                gateway, client = world.new_gateway()
                try:
                    for bad in ("", "x" * 65, "key\n1", "汉"):
                        with self.assertRaises((TypeError, ValueError)):
                            await gateway.activate("c", bad)
                    with self.assertRaises(ValueError):
                        await gateway.execute("c", "j", b"z" * 4097)
                    with self.assertRaises(KeyError):
                        await gateway.execute("c", "j", b"x")
                    with self.assertRaises(TypeError):
                        await gateway.execute("c", "j", "not-bytes")
                finally:
                    await client.aclose()

        run(main())

    def test_lost_activation_confirmation_self_heals_via_query(self):
        async def main():
            with tempfile.TemporaryDirectory() as tmp:
                world = World(tmp)
                gateway, client = world.new_gateway()
                try:
                    # Break the stream right after the activate frame is
                    # written: the submit loses its confirmation, and the
                    # follow-up query inside the same call settles it.
                    original_connect = world.hub.connect

                    async def breaking_connect():
                        channel = await original_connect()
                        original_write = channel.write

                        async def write_then_break(data):
                            await original_write(data)
                            await drain(4)
                            channel.break_stream()

                        channel.write = write_then_break
                        return channel

                    world.hub.connect = breaking_connect
                    with deadline_scope(30, clock=world.clock):
                        result = await gateway.activate("open-1", "k")
                    self.assertEqual(result, ("applied", 1))
                    self.assertEqual(len(world.hub.activations_of("open-1")), 1)
                finally:
                    await client.aclose()

        run(main())

    def test_run_failure_maps_to_job_failed_and_releases_admission(self):
        async def main():
            async def boom(key, generation, job_id, payload):
                raise RuntimeError("kaput")

            with tempfile.TemporaryDirectory() as tmp:
                world = World(tmp, run=boom)
                gateway, client = world.new_gateway()
                try:
                    with deadline_scope(30, clock=world.clock):
                        self.assertEqual(await gateway.activate("c1", "k"),
                                         ("applied", 1))
                        err = await outcome(gateway.execute("c1", "j1", b"x"))
                    self.assertIsInstance(err, JobFailed)
                    self.assertIn("kaput", str(err))
                    # The admission was released: revocation need not wait.
                    await world.source.revoke("k", 1)
                    self.assertFalse(world.source.is_open("k", 1))
                finally:
                    await client.aclose()

        run(main())

    def test_upstream_unit_behaviors(self):
        async def main():
            async def ok_run(key, generation, job_id, payload):
                return b"r"

            source = Source(ok_run)

            def frame(message):
                return json.dumps(message).encode("utf-8")

            def decode(body):
                return json.loads(body.decode("utf-8"))

            first = decode(await source.handle(frame(
                {"v": 1, "op": "activate", "command_id": "a", "key": "k"})))
            self.assertEqual(first["status"], "applied")
            gen1 = first["generation"]
            await source.revoke("k", gen1)
            second = decode(await source.handle(frame(
                {"v": 1, "op": "activate", "command_id": "b", "key": "k"})))
            self.assertEqual(second["status"], "applied")
            self.assertNotEqual(second["generation"], gen1)

            # Stale or unknown revocations never touch the live generation.
            await source.revoke("k", gen1)
            await source.revoke("k", 999)
            self.assertTrue(source.is_open("k", second["generation"]))

            # Records are stable; unknown commands query as unknown.
            again = decode(await source.handle(frame(
                {"v": 1, "op": "activate", "command_id": "a", "key": "k"})))
            self.assertEqual((again["status"], again["generation"]),
                             ("applied", gen1))
            unknown = decode(await source.handle(frame(
                {"v": 1, "op": "query", "command_id": "never-seen"})))
            self.assertEqual(unknown["status"], "unknown")

        run(main())


if __name__ == "__main__":
    unittest.main()
