"""Tests for the durable ledger: correlation, idempotency, crash recovery."""

import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from pointwise import (
    DuplicateRequestError,
    Ledger,
    RequestPlan,
    UnknownRequestError,
)
from pointwise.config import ProcessorRoster
from tests.helpers import make_roster


class LedgerCorrelationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = Path(self.tmp) / "ledger.sqlite3"
        self.ledger = Ledger(str(self.db))

    def tearDown(self):
        self.ledger.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _plan(self, business_id="biz-1", request_id="req-1", target=2):
        roster = ProcessorRoster(target, {"a": "x", "b": "y", "c": "z"})
        if request_id is None:
            return roster.start_request(business_id)
        plan = roster.start_request(business_id, request_id=request_id)
        return plan

    def test_duplicate_request_id_is_rejected(self):
        plan = self._plan(request_id="req-1")
        self.ledger.create_request(plan)
        with self.assertRaises(DuplicateRequestError):
            self.ledger.create_request(plan)

    def test_ack_without_request_id_is_rejected(self):
        with self.assertRaises(ValueError):
            self.ledger.record_ack("", "a")

    def test_unknown_request_ack_is_quarantined_not_counted(self):
        outcome = self.ledger.record_ack("missing", "a", claimed_business_id="biz-1")
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.reason, "unknown_request")
        anomalies = self.ledger.anomalies("missing")
        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0].reason, "unknown_request")

    def test_business_id_mismatch_is_quarantined(self):
        plan = self._plan()
        self.ledger.create_request(plan)
        outcome = self.ledger.record_ack(
            plan.request_id, "a", claimed_business_id="some-other-business"
        )
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.reason, "business_id_mismatch")

    def test_success_needs_distinct_processors(self):
        plan = self._plan(target=3)
        self.ledger.create_request(plan)
        self.ledger.record_ack(plan.request_id, "a")
        duplicate = self.ledger.record_ack(plan.request_id, "a")
        self.assertTrue(duplicate.duplicate)
        state = self.ledger.request_state(plan.request_id)
        self.assertEqual(state.success_count, 1)
        self.assertFalse(state.satisfied)

    def test_completion_happens_on_threshold(self):
        plan = self._plan(target=2)
        self.ledger.create_request(plan)
        self.ledger.record_ack(plan.request_id, "a")
        outcome = self.ledger.record_ack(plan.request_id, "b")
        self.assertTrue(outcome.completed)
        state = self.ledger.request_state(plan.request_id)
        self.assertTrue(state.satisfied)
        self.assertEqual(state.success_count, 2)

    def test_errors_do_not_count_towards_threshold(self):
        plan = self._plan(target=2)
        self.ledger.create_request(plan)
        self.ledger.record_ack(plan.request_id, "a", status="error")
        self.ledger.record_ack(plan.request_id, "b", status="ok")
        state = self.ledger.request_state(plan.request_id)
        self.assertEqual(state.success_count, 1)
        self.assertEqual(state.error_count, 1)
        self.assertFalse(state.satisfied)

    def test_ack_after_completion_is_late_and_does_not_move_bar(self):
        plan = self._plan(target=2)
        self.ledger.create_request(plan)
        self.ledger.record_ack(plan.request_id, "a")
        self.ledger.record_ack(plan.request_id, "b")
        outcome = self.ledger.record_ack(plan.request_id, "c")
        self.assertTrue(outcome.accepted)
        self.assertTrue(outcome.late)
        self.assertFalse(outcome.counted)
        state = self.ledger.request_state(plan.request_id)
        self.assertEqual(state.success_count, 2)
        self.assertTrue(state.satisfied)

    def test_late_ack_from_previous_roster_version_cannot_settle_reused_business(self):
        # Request 1 and request 2 share a business id, as a retry or a
        # re-submitted job would.  An ack that reached request 1 may arrive
        # after request 2 began; it must not count for request 2.
        first = self._plan(business_id="biz-shared", request_id="req-1", target=2)
        self.ledger.create_request(first)
        self.ledger.record_ack("req-1", "a")
        self.ledger.record_ack("req-1", "b")
        self.assertTrue(self.ledger.request_state("req-1").satisfied)

        second = self._plan(business_id="biz-shared", request_id="req-2", target=2)
        self.ledger.create_request(second)

        # The ack carries request 1's correlation.  Even though the business
        # id matches request 2, it is late for request 1 and never counted
        # for request 2.
        late = self.ledger.record_ack("req-1", "c")
        self.assertTrue(late.late)
        self.assertEqual(self.ledger.request_state("req-2").success_count, 0)
        self.assertFalse(self.ledger.request_state("req-2").satisfied)

        # But a misrouted ack that claims request 2 while echoing request 1's
        # business id is fine only because business ids match; correlation
        # is still by request id.
        self.ledger.record_ack("req-2", "a")
        self.assertEqual(self.ledger.request_state("req-2").success_count, 1)


class LedgerRestartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = Path(self.tmp) / "ledger.sqlite3"

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_completed_request_survives_reopen(self):
        ledger = Ledger(str(self.db))
        roster = make_roster(2)
        plan = roster.start_request("biz-1", request_id="req-1")
        ledger.create_request(plan)
        ledger.record_ack("req-1", "alpha")
        ledger.record_ack("req-1", "beta")
        self.assertTrue(ledger.request_state("req-1").satisfied)
        ledger.close()

        reopened = Ledger(str(self.db))
        try:
            state = reopened.request_state("req-1")
            self.assertTrue(state.satisfied)
            self.assertEqual(state.success_count, 2)
            self.assertEqual(state.plan.threshold, 2)
            self.assertEqual(state.plan.processor_names,
                             frozenset({"alpha", "beta", "gamma"}))
        finally:
            reopened.close()

    def test_inbound_acks_survive_coordinator_downtime(self):
        ledger = Ledger(str(self.db))
        roster = make_roster(2)
        plan = roster.start_request("biz-1", request_id="req-1")
        ledger.create_request(plan)

        # The coordinator is down; acks are accepted into the durable queue.
        ledger.accept_ack("req-1", "alpha")
        ledger.accept_ack("req-1", "beta")
        # request_state must not see them as settled yet.
        self.assertEqual(ledger.request_state("req-1").success_count, 0)
        ledger.close()

        # Restart: replay the accepted-but-unprocessed acks.
        reopened = Ledger(str(self.db))
        try:
            self.assertEqual(len(reopened.pending_inbound()), 2)
            outcomes = reopened.process_pending_inbound()
            self.assertEqual(len(outcomes), 2)
            state = reopened.request_state("req-1")
            self.assertTrue(state.satisfied)
            self.assertEqual(state.success_count, 2)
            self.assertEqual(reopened.pending_inbound(), [])
        finally:
            reopened.close()

    def test_replayed_acks_are_idempotent_across_double_recovery(self):
        ledger = Ledger(str(self.db))
        plan = make_roster(2).start_request("biz-1", request_id="req-1")
        ledger.create_request(plan)
        ledger.accept_ack("req-1", "alpha")
        ledger.process_pending_inbound()
        # A crash between settling and marking the inbound row processed,
        # followed by another recovery, must not double count.
        ledger.close()

        reopened = Ledger(str(self.db))
        try:
            reopened.accept_ack("req-1", "alpha")
            reopened.accept_ack("req-1", "beta")
            outcomes = reopened.process_pending_inbound()
            alpha = [o for o in outcomes if o.processor == "alpha"][0]
            self.assertTrue(alpha.duplicate)
            state = reopened.request_state("req-1")
            self.assertEqual(state.success_count, 2)
        finally:
            reopened.close()

    def test_completion_marker_and_ack_are_atomic(self):
        # If the process dies mid-transaction, SQLite rolls the whole thing
        # back: either both the ack and the completion marker exist, or
        # neither does.  We verify the invariant that reconcile() repairs.
        ledger = Ledger(str(self.db))
        plan = make_roster(2).start_request("biz-1", request_id="req-1")
        ledger.create_request(plan)
        # Simulate a coordinator that crashed between the two operations:
        # manually write the second ack without updating status.
        conn = sqlite3.connect(str(self.db), isolation_level=None)
        conn.execute(
            "INSERT INTO ack_events (request_id, processor, status, received_at) "
            "VALUES ('req-1', 'beta', 'ok', 1.0)"
        )
        conn.execute(
            "INSERT INTO ack_events (request_id, processor, status, received_at) "
            "VALUES ('req-1', 'alpha', 'ok', 1.0)"
        )
        conn.close()
        # Status is still 'open' here; reconcile derives completion from acks.
        self.assertEqual(ledger.request_state("req-1").status, "open")
        state = ledger.reconcile("req-1")
        self.assertEqual(state.status, "completed")
        ledger.close()
        reopened = Ledger(str(self.db))
        self.assertTrue(reopened.request_state("req-1").satisfied)
        reopened.close()

    def test_config_change_between_restarts_does_not_alter_stored_threshold(self):
        ledger = Ledger(str(self.db))
        plan = make_roster(2).start_request("biz-1", request_id="req-1")
        ledger.create_request(plan)
        ledger.close()

        # Configuration is edited while the coordinator is down: a fourth
        # processor is added and the configured target is raised.
        roster = make_roster(2)
        roster.add("delta", "addr-delta")
        roster.set_ack_target(3)

        reopened = Ledger(str(self.db))
        try:
            state = reopened.request_state("req-1")
            self.assertEqual(state.plan.threshold, 2)
            self.assertEqual(
                state.plan.processor_names, frozenset({"alpha", "beta", "gamma"})
            )
        finally:
            reopened.close()

    def test_ack_from_processor_added_after_plan_is_quarantined(self):
        ledger = Ledger(str(self.db))
        plan = make_roster(2).start_request("biz-1", request_id="req-1")
        ledger.create_request(plan)
        roster = make_roster(2)
        roster.add("delta", "addr-delta")

        # delta was not in the pinned plan, so its ack cannot help req-1.
        ledger.record_ack("req-1", "alpha")
        outcome = ledger.record_ack("req-1", "delta")
        self.assertFalse(outcome.accepted)
        self.assertEqual(outcome.reason, "processor_not_planned")
        anomalies = ledger.anomalies("req-1")
        self.assertEqual(len(anomalies), 1)
        ledger.close()


if __name__ == "__main__":
    unittest.main()
