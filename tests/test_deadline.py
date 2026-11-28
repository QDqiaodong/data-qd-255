import unittest
from deadline import Deadline, DeadlineExceeded, current_deadline, deadline_scope, timeout_for_call


class Clock:
    now=50.0
    def __call__(self): return self.now


class DeadlineTest(unittest.TestCase):
    def test_child_budget_never_widens_parent_and_clamps_call_timeout(self):
        clock=Clock()
        with deadline_scope(10,clock=clock) as parent:
            self.assertEqual(timeout_for_call(30),10)
            clock.now += 2
            with deadline_scope(20,clock=clock) as child:
                self.assertEqual(child.expires_at,parent.expires_at)
                self.assertEqual(timeout_for_call(30),8)
            with deadline_scope(3,clock=clock) as shorter:
                self.assertEqual(timeout_for_call(30),3)
                clock.now += 3
                with self.assertRaises(DeadlineExceeded): current_deadline()
            self.assertEqual(timeout_for_call(30),5)

    def test_zero_expired_and_unscoped_behavior(self):
        self.assertIsNone(current_deadline()); self.assertIsNone(timeout_for_call())
        clock=Clock(); deadline=Deadline.after(0,clock=clock)
        with self.assertRaises(DeadlineExceeded): deadline.check()
        with self.assertRaises(DeadlineExceeded): deadline.timeout(2)

    def test_child_limit_and_configured_timeout_validation(self):
        clock=Clock(); parent=Deadline.after(8,clock=clock)
        self.assertEqual(parent.child(2).expires_at,52)
        with self.assertRaises(ValueError): parent.child(-1)
        with self.assertRaises(ValueError): parent.timeout(0)

    def test_context_restores_after_exception(self):
        clock=Clock()
        with self.assertRaises(RuntimeError):
            with deadline_scope(5,clock=clock):
                self.assertIsNotNone(current_deadline()); raise RuntimeError()
        self.assertIsNone(current_deadline())
