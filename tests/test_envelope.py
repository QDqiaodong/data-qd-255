import json
import unittest

from deadline import DeadlineExceeded, current_deadline, deadline_scope, timeout_for_call
from deadline_envelope import (
    MAX_BUDGET_MS,
    EnvelopeExhaustedError,
    EnvelopeRangeError,
    EnvelopeSchemaError,
    EnvelopeTransitError,
    EnvelopeVersionError,
    NoActiveDeadlineError,
    deadline_scope_from_envelope,
    export_envelope,
    import_envelope,
)


class Clock:
    def __init__(self, now=0.0):
        self.now = now

    def __call__(self):
        return self.now


def envelope(budget_ms):
    return {"version": 1, "unit": "ms", "budget_ms": budget_ms}


class CrossBoundaryChainTest(unittest.TestCase):
    def test_ingress_relay_downstream_budgets(self):
        # Three "machines" with unrelated monotonic epochs; only relative
        # budgets cross the wire, never an absolute monotonic instant.
        ingress_clock = Clock(1000.0)
        relay_clock = Clock(500.0)
        downstream_clock = Clock(77.0)

        with deadline_scope(1.0, clock=ingress_clock):  # 1000ms request budget
            hop1 = export_envelope()
        self.assertEqual(set(hop1), {"version", "unit", "budget_ms"})
        self.assertEqual(hop1["unit"], "ms")
        self.assertAlmostEqual(hop1["budget_ms"], 1000.0)
        wire1 = json.loads(json.dumps(hop1))  # payload is plain JSON data

        with deadline_scope_from_envelope(wire1, transit_ms=220, clock=relay_clock) as relay_dl:
            relay_ms = relay_dl.remaining() * 1000
            self.assertAlmostEqual(relay_ms, 780.0)  # 1000 - 220
            with deadline_scope(0.9, clock=relay_clock) as child:  # 900ms child
                child_ms = child.remaining() * 1000
                self.assertEqual(child.expires_at, relay_dl.expires_at)
            self.assertAlmostEqual(child_ms, 780.0)  # narrowed, not widened
            relay_clock.now += 0.130  # 130ms of relay processing
            hop2 = export_envelope()  # must export the narrowed remainder
        self.assertAlmostEqual(hop2["budget_ms"], 650.0)  # 780 - 130
        wire2 = json.loads(json.dumps(hop2))

        with deadline_scope_from_envelope(wire2, transit_ms=170, clock=downstream_clock) as down_dl:
            down_ms = down_dl.remaining() * 1000
            self.assertLessEqual(down_ms, 480.0)
            self.assertAlmostEqual(down_ms, 480.0)  # 650 - 170
            self.assertAlmostEqual(timeout_for_call(30), 0.480)

        print(f"\n观察值: 1000ms 起始预算，经两跳后最多 {down_ms:.0f}ms；"
              f"900ms 子 scope 未扩大父预算（仍为 {child_ms:.0f}ms）")
        self.assertIsNone(current_deadline())

    def test_import_is_narrowed_by_existing_parent_scope(self):
        # Control group: a 300ms parent scope stays authoritative even when
        # the imported envelope carries a longer budget.
        clock = Clock(10.0)
        with deadline_scope(0.3, clock=clock) as parent:
            with deadline_scope_from_envelope(envelope(5000), transit_ms=0, clock=clock) as imported:
                self.assertEqual(imported.expires_at, parent.expires_at)
                self.assertAlmostEqual(imported.remaining(), 0.3)
                self.assertAlmostEqual(timeout_for_call(60), 0.3)
            self.assertAlmostEqual(timeout_for_call(60), 0.3)
        self.assertIsNone(current_deadline())

    def test_transit_exceeding_budget_is_rejected_before_downstream_work(self):
        downstream_actions = []
        caught = None
        try:
            with deadline_scope_from_envelope(envelope(1000), transit_ms=1200, clock=Clock()):
                downstream_actions.append("downstream call started")
        except EnvelopeExhaustedError as exc:
            caught = exc
        self.assertIsInstance(caught, EnvelopeExhaustedError)
        self.assertIsInstance(caught, DeadlineExceeded)
        self.assertEqual(downstream_actions, [])  # rejected before any downstream action
        self.assertIsNone(current_deadline())
        print(f"\n拒绝场景: transit 1200ms > budget 1000ms -> {type(caught).__name__}；"
              f"下游动作次数={len(downstream_actions)}")

    def test_transit_equal_to_budget_is_exhausted(self):
        with self.assertRaises(EnvelopeExhaustedError):
            with deadline_scope_from_envelope(envelope(500), transit_ms=500, clock=Clock()):
                pass
        self.assertIsNone(current_deadline())


class PayloadValidationTest(unittest.TestCase):
    def check_rejected(self, payload, error, transit_ms=0):
        with self.assertRaises(error):
            import_envelope(payload, transit_ms=transit_ms, clock=Clock())
        self.assertIsNone(current_deadline())  # rejection must not pollute context

    def test_payload_must_be_a_json_object(self):
        for bad in (None, True, [1, 2], "x", 3.5):
            self.check_rejected(bad, EnvelopeSchemaError)

    def test_version_validation(self):
        self.check_rejected({"unit": "ms", "budget_ms": 5}, EnvelopeVersionError)
        for bad in (0, 2, "1", 1.0, True, None):
            self.check_rejected({"version": bad, "unit": "ms", "budget_ms": 5},
                                EnvelopeVersionError)

    def test_unit_validation(self):
        self.check_rejected({"version": 1, "budget_ms": 5}, EnvelopeSchemaError)
        self.check_rejected({"version": 1, "unit": "s", "budget_ms": 5}, EnvelopeSchemaError)

    def test_budget_type_validation(self):
        for bad in (True, False, "1000", None, [1],
                    float("nan"), float("inf"), -float("inf")):
            self.check_rejected(envelope(bad), EnvelopeSchemaError)

    def test_budget_range_validation(self):
        self.check_rejected(envelope(0), EnvelopeRangeError)
        self.check_rejected(envelope(-1), EnvelopeRangeError)
        self.check_rejected(envelope(MAX_BUDGET_MS + 1), EnvelopeRangeError)
        deadline = import_envelope(envelope(MAX_BUDGET_MS), transit_ms=0, clock=Clock())
        self.assertAlmostEqual(deadline.remaining(), MAX_BUDGET_MS / 1000)

    def test_transit_validation(self):
        for bad in (True, "220", None, -1, float("nan"), float("inf")):
            with self.assertRaises(EnvelopeTransitError):
                import_envelope(envelope(1000), transit_ms=bad, clock=Clock())
            self.assertIsNone(current_deadline())


class ScopeHygieneTest(unittest.TestCase):
    def test_rejection_does_not_pollute_context_inside_parent(self):
        clock = Clock(0.0)
        with deadline_scope(0.3, clock=clock):
            with self.assertRaises(EnvelopeVersionError):
                with deadline_scope_from_envelope({"version": 9}, transit_ms=0, clock=clock):
                    pass
            self.assertAlmostEqual(timeout_for_call(60), 0.3)  # parent untouched
        self.assertIsNone(current_deadline())

    def test_parent_scope_restored_on_normal_and_exceptional_exit(self):
        clock = Clock(0.0)
        with deadline_scope(5.0, clock=clock) as parent:
            with deadline_scope_from_envelope(envelope(2000), transit_ms=100, clock=clock):
                self.assertAlmostEqual(current_deadline().remaining(), 1.9)
            self.assertIs(current_deadline(), parent)  # normal exit restores
            with self.assertRaises(RuntimeError):
                with deadline_scope_from_envelope(envelope(2000), transit_ms=100, clock=clock):
                    with deadline_scope(0.5, clock=clock):
                        raise RuntimeError("boom")
            self.assertIs(current_deadline(), parent)  # exceptional exit restores
        self.assertIsNone(current_deadline())


class ExportTest(unittest.TestCase):
    def test_export_requires_active_scope(self):
        with self.assertRaises(NoActiveDeadlineError):
            export_envelope()

    def test_export_rejects_expired_scope(self):
        clock = Clock(0.0)
        with deadline_scope(1.0, clock=clock):
            clock.now += 1.0
            with self.assertRaises(DeadlineExceeded):
                export_envelope()

    def test_export_rejects_budget_above_protocol_max(self):
        clock = Clock(0.0)
        with deadline_scope(MAX_BUDGET_MS / 1000 + 1, clock=clock):
            with self.assertRaises(EnvelopeRangeError):
                export_envelope()

    def test_export_uses_current_narrowed_budget(self):
        clock = Clock(0.0)
        with deadline_scope(1.0, clock=clock):
            with deadline_scope(0.4, clock=clock):
                self.assertAlmostEqual(export_envelope()["budget_ms"], 400.0)
                clock.now += 0.15
                self.assertAlmostEqual(export_envelope()["budget_ms"], 250.0)
            self.assertAlmostEqual(export_envelope()["budget_ms"], 850.0)

    def test_payload_is_json_round_trippable_and_carries_no_absolute_time(self):
        clock = Clock(12345.678)
        with deadline_scope(0.75, clock=clock):
            env = export_envelope()
        self.assertEqual(json.loads(json.dumps(env)), env)
        self.assertEqual(set(env), {"version", "unit", "budget_ms"})

    def test_import_anchors_on_receiver_monotonic_clock(self):
        clock = Clock(41.0)
        deadline = import_envelope(envelope(1000), transit_ms=250, clock=clock)
        self.assertIs(deadline.clock, clock)
        self.assertAlmostEqual(deadline.expires_at, 41.75)
        clock.now += 0.75
        with self.assertRaises(DeadlineExceeded):
            deadline.check()


if __name__ == "__main__":
    unittest.main()
