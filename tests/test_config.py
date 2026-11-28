"""Tests for the pinned request plan and the mutable roster."""

import unittest

from pointwise import InvalidConfigError, ProcessorRoster


class RosterValidationTests(unittest.TestCase):
    def test_threshold_must_not_exceed_roster(self):
        with self.assertRaises(InvalidConfigError):
            ProcessorRoster(3, {"a": "x", "b": "y"})

    def test_threshold_must_be_positive(self):
        with self.assertRaises(InvalidConfigError):
            ProcessorRoster(0, {"a": "x"})

    def test_roster_must_not_be_empty(self):
        with self.assertRaises(InvalidConfigError):
            ProcessorRoster(1, {})

    def test_add_validates_atomically(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y"})
        before = roster.snapshot()
        with self.assertRaises(InvalidConfigError):
            roster.add("c", "")
        self.assertEqual(roster.snapshot(), before)
        self.assertEqual(roster.version, 1)

    def test_remove_cannot_break_new_request_threshold(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y"})
        with self.assertRaises(InvalidConfigError):
            roster.remove("a")
        # The failed removal must be atomic; b is still there.
        self.assertEqual(roster.processor_names(), frozenset({"a", "b"}))

    def test_configure_is_atomic(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y"})
        with self.assertRaises(InvalidConfigError):
            roster.configure(processors={"a": "x"}, ack_target=2)
        self.assertEqual(roster.processor_names(), frozenset({"a", "b"}))
        self.assertEqual(roster.version, 1)


class PlanPinningTests(unittest.TestCase):
    def test_plan_captures_roster_and_threshold(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y", "c": "z"})
        plan = roster.start_request("biz-1")
        self.assertEqual(plan.threshold, 2)
        self.assertEqual(plan.processor_names, frozenset({"a", "b", "c"}))
        self.assertEqual(plan.roster_version, 1)
        self.assertTrue(plan.request_id.startswith("biz-1-"))

    def test_adding_a_processor_does_not_change_existing_plan(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y"})
        plan = roster.start_request("biz-1")

        roster.add("c", "z")
        roster.add("d", "w")

        self.assertEqual(plan.threshold, 2)
        self.assertEqual(plan.processor_names, frozenset({"a", "b"}))
        self.assertEqual(plan.roster_version, 1)

    def test_raising_ack_target_does_not_change_existing_plan(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y", "c": "z"})
        plan = roster.start_request("biz-1")
        roster.set_ack_target(3)
        self.assertEqual(plan.threshold, 2)
        self.assertEqual(plan.threshold, 2)  # unchanged by the live config

    def test_new_requests_see_new_roster(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y"})
        old_plan = roster.start_request("biz-1")
        roster.add("c", "z")
        new_plan = roster.start_request("biz-2")
        self.assertEqual(new_plan.processor_names, frozenset({"a", "b", "c"}))
        self.assertEqual(old_plan.processor_names, frozenset({"a", "b"}))

    def test_removing_a_processor_does_not_change_existing_plan(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y", "c": "z"})
        plan = roster.start_request("biz-1")
        roster.remove("c")
        self.assertEqual(plan.processor_names, frozenset({"a", "b", "c"}))
        self.assertFalse(roster.processor_names() & {"c"})
        self.assertEqual(roster.version, 2)

    def test_plan_round_trips_through_dict(self):
        from pointwise import RequestPlan

        roster = ProcessorRoster(2, {"a": "x", "b": "y", "c": "z"})
        plan = roster.start_request("biz-1")
        restored = RequestPlan.from_dict(plan.to_dict())
        self.assertEqual(restored, plan)

    def test_request_ids_are_unique_even_for_same_business_id(self):
        roster = ProcessorRoster(2, {"a": "x", "b": "y"})
        first = roster.start_request("biz-same")
        second = roster.start_request("biz-same")
        self.assertNotEqual(first.request_id, second.request_id)


if __name__ == "__main__":
    unittest.main()
