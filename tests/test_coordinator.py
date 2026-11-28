"""Tests for the coordinator: fan-out, pinned waiting, restart, redelivery."""

import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from pointwise import Coordinator, Ledger
from tests.helpers import FakeBroker, make_coordinator, make_roster


class CoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = Path(self.tmp) / "ledger.sqlite3"

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _fresh(self, target=2):
        broker = FakeBroker()
        coord, ledger = make_coordinator(self.db, make_roster(target), broker)
        return coord, ledger, broker

    def test_broadcast_reaches_every_planned_processor(self):
        coord, ledger, broker = self._fresh(target=2)
        plan = coord.start_request("biz-1")
        self.assertEqual(
            sorted(broker.delivered),
            sorted([(plan.request_id, "alpha"),
                    (plan.request_id, "beta"),
                    (plan.request_id, "gamma")]),
        )
        self.assertEqual(coord.status(plan.request_id).deliveries,
                         {"alpha": "delivered",
                          "beta": "delivered",
                          "gamma": "delivered"})
        ledger.close()

    def test_wait_returns_when_pinned_threshold_met(self):
        coord, ledger, broker = self._fresh(target=2)
        plan = coord.start_request("biz-1")
        result_holder = {}

        def waiter():
            result_holder["r"] = coord.wait(plan.request_id, timeout=2.0)

        thread = threading.Thread(target=waiter)
        thread.start()
        time.sleep(0.2)
        broker.ack(coord, plan.request_id, "alpha")
        broker.ack(coord, plan.request_id, "beta")
        thread.join(timeout=3)
        result = result_holder["r"]
        self.assertTrue(result.completed)
        self.assertEqual(result.success_count, 2)
        self.assertEqual(result.threshold, 2)
        ledger.close()

    def test_adding_processor_mid_flight_does_not_change_wait_threshold(self):
        coord, ledger, broker = self._fresh(target=2)
        plan = coord.start_request("biz-1")
        self.assertEqual(plan.threshold, 2)

        # Roster edits mid-flight: two more processors appear and the
        # configured target is pushed to 4.
        coord.roster.add("delta", "addr-delta")
        coord.roster.add("epsilon", "addr-epsilon")
        coord.roster.set_ack_target(4)
        self.assertEqual(coord.roster.ack_target, 4)

        # Only the pinned two acknowledgements are required.
        broker.ack(coord, plan.request_id, "alpha")
        result = coord.wait(plan.request_id, timeout=0.5)
        self.assertFalse(result.completed)
        self.assertEqual(result.threshold, 2)
        broker.ack(coord, plan.request_id, "beta")
        result = coord.wait(plan.request_id, timeout=0.5)
        self.assertTrue(result.completed)
        self.assertEqual(coord.status(plan.request_id).plan.threshold, 2)
        ledger.close()

    def test_ack_after_completion_from_extra_processor_cannot_extend_request(self):
        coord, ledger, broker = self._fresh(target=2)
        plan = coord.start_request("biz-1")
        broker.ack(coord, plan.request_id, "alpha")
        broker.ack(coord, plan.request_id, "beta")
        state = coord.status(plan.request_id)
        self.assertTrue(state.satisfied)
        self.assertEqual(state.plan.threshold, 2)

        # gamma acknowledges late; the request stays completed at 2/2.
        outcome = broker.ack(coord, plan.request_id, "gamma")
        self.assertTrue(outcome.late)
        self.assertFalse(outcome.counted)
        state = coord.status(plan.request_id)
        self.assertEqual(state.success_count, 2)
        self.assertTrue(state.satisfied)
        ledger.close()

    def test_failed_delivery_is_recorded_but_does_not_lower_threshold(self):
        coord, ledger, broker = self._fresh(target=2)
        broker.fail_for["gamma"] = "unreachable"
        plan = coord.start_request("biz-1")
        state = coord.status(plan.request_id)
        self.assertEqual(state.deliveries["gamma"], "failed")
        self.assertEqual(state.delivery_attempts["gamma"], 1)
        self.assertIn((plan.request_id, "alpha"), broker.delivered)
        broker.ack(coord, plan.request_id, "alpha")
        broker.ack(coord, plan.request_id, "beta")
        self.assertTrue(coord.status(plan.request_id).satisfied)
        ledger.close()

    def test_restart_finishes_an_inflight_request(self):
        roster = make_roster(2)
        broker = FakeBroker()
        coord, ledger = make_coordinator(self.db, roster, broker)
        plan = coord.start_request("biz-1")
        broker.ack(coord, plan.request_id, "alpha")
        self.assertEqual(coord.status(plan.request_id).success_count, 1)

        # Simulate a crash: acks that arrived while we were down are in the
        # durable queue, and the in-memory coordinator is gone.
        ledger.accept_ack(plan.request_id, "beta")
        ledger.close()

        new_roster = make_roster(2)
        new_roster.add("delta", "addr-delta")  # config changed while down
        new_broker = FakeBroker()
        new_coord, new_ledger = make_coordinator(self.db, new_roster, new_broker)
        still_open = new_coord.recover()
        self.assertEqual(still_open, [])

        state = new_coord.status(plan.request_id)
        self.assertTrue(state.satisfied)
        self.assertEqual(state.success_count, 2)
        # The stored plan is unchanged even though the live roster isn't.
        self.assertEqual(state.plan.threshold, 2)
        self.assertEqual(
            state.plan.processor_names, frozenset({"alpha", "beta", "gamma"})
        )
        new_ledger.close()

    def test_restart_redelivers_only_to_the_pinned_plan(self):
        roster = make_roster(2)
        broker = FakeBroker()
        coord, ledger = make_coordinator(self.db, roster, broker)
        plan = coord.start_request("biz-1")
        # Pretend delivery to gamma failed before the crash.
        coord.ledger.mark_delivery(plan.request_id, "gamma", "failed", "boom")
        ledger.close()

        new_roster = make_roster(2)
        new_roster.add("delta", "addr-delta")
        new_broker = FakeBroker()
        new_coord, new_ledger = make_coordinator(self.db, new_roster, new_broker)
        new_coord.recover()
        open_requests = new_coord.ledger.list_open_requests()
        self.assertEqual(len(open_requests), 1)
        self.assertEqual(open_requests[0].plan.request_id, plan.request_id)

        results = new_coord.redeliver(plan.request_id)
        redelivered = {r.processor for r in results}
        # Only pinned-plan processors are redelivered; alpha and beta already
        # got the request, so gamma is the only outstanding one.
        self.assertEqual(redelivered, {"gamma"})
        self.assertEqual(
            {name for _, name in new_broker.delivered}, {"gamma"}
        )
        self.assertNotIn("delta", {name for _, name in new_broker.delivered})
        new_ledger.close()

    def test_business_id_reuse_after_completion_is_a_distinct_request(self):
        coord, ledger, broker = self._fresh(target=2)
        first = coord.start_request("biz-retry")
        broker.ack(coord, first.request_id, "alpha")
        broker.ack(coord, first.request_id, "beta")
        self.assertTrue(coord.status(first.request_id).satisfied)

        second = coord.start_request("biz-retry")
        self.assertNotEqual(first.request_id, second.request_id)
        self.assertEqual(coord.status(second.request_id).success_count, 0)

        # A late ack still carrying the first request's correlation must not
        # count for the second, even though the business id matches.
        late = broker.ack(coord, first.request_id, "gamma",
                          claimed_business_id="biz-retry")
        self.assertTrue(late.late)
        self.assertEqual(coord.status(second.request_id).success_count, 0)
        self.assertFalse(coord.status(second.request_id).satisfied)

        broker.ack(coord, second.request_id, "alpha")
        broker.ack(coord, second.request_id, "beta")
        self.assertTrue(coord.status(second.request_id).satisfied)
        ledger.close()


if __name__ == "__main__":
    unittest.main()
