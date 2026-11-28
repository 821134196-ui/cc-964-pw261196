#!/usr/bin/env python3
"""End-to-end demo of pointwise delivery.

Run from the repository root::

    python demo.py

It walks through the four situations the design is built for:

1. a request is broadcast to the roster that existed when it was created;
2. the roster is edited mid-flight and the in-flight request's bar does not move;
3. a processor added after the fact cannot push the request over the line;
4. the coordinator crashes, restarts, and finishes the same request from the
   durable ledger -- including acknowledgements that arrived while it was down.
"""

from __future__ import annotations

import os
import tempfile

from pointwise import Ledger, ProcessorRoster
from pointwise.coordinator import Coordinator


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def main(db_path: str) -> None:
    roster = ProcessorRoster(2, {"alpha": "addr-alpha", "beta": "addr-beta", "gamma": "addr-gamma"})
    ledger = Ledger(db_path)

    sent = []

    def transport(processor, plan, correlation):
        sent.append(processor.name)
        print("  -> delivered to %-8s  correlation=%s" % (processor.name, correlation))

    coord = Coordinator(roster, ledger, transport)

    banner("1. start a request against the current roster")
    plan = coord.start_request("order-481")
    print("  pinned plan: request=%s threshold=%d processors=%s (roster v%d)"
          % (plan.request_id, plan.threshold, sorted(plan.processor_names), plan.roster_version))

    banner("2. edit the roster while the request is in flight")
    roster.add("delta", "addr-delta")
    roster.add("epsilon", "addr-epsilon")
    roster.set_ack_target(4)
    print("  live roster is now %s, ack_target=%d (roster v%d)"
          % (sorted(roster.processor_names()), roster.ack_target, roster.version))
    print("  in-flight request still needs: %d acknowledgement(s)"
          % coord.status(plan.request_id).remaining)
    print("  why: the threshold was committed when start_request() persisted the")
    print("       plan. The initiator is already waiting on that number, so raising")
    print("       it now would strand a request that may have already returned.")

    banner("3. only the pinned threshold settles the request")
    coord.ack(plan.request_id, "alpha")
    print("  after alpha: %d/%d" % (coord.status(plan.request_id).success_count,
                                    coord.status(plan.request_id).plan.threshold))
    coord.ack(plan.request_id, "beta")
    state = coord.status(plan.request_id)
    print("  after beta : %d/%d -> completed=%s"
          % (state.success_count, state.plan.threshold, state.satisfied))

    print("  a late ack from a processor that did not exist when the request began:")
    outcome = coord.ack(plan.request_id, "delta")
    print("    %s" % outcome)
    print("    -> quarantined: %s" % [a.reason for a in ledger.anomalies(plan.request_id)])

    banner("4. crash and restart mid-request")
    crash_roster = ProcessorRoster(
        2, {"alpha": "addr-alpha", "beta": "addr-beta", "gamma": "addr-gamma"}
    )
    crash_coord = Coordinator(crash_roster, ledger, transport)
    crash_plan = crash_coord.start_request("order-482")
    crash_coord.ack(crash_plan.request_id, "alpha")
    # An ack arrives while the coordinator is down and lands in the durable queue.
    ledger.accept_ack(crash_plan.request_id, "beta")
    print("  accepted alpha before crash; beta arrived while down (queued)")
    ledger.close()

    # Fresh process: new Ledger, new Coordinator, same on-disk database.
    reopened = Ledger(db_path)
    reopened_roster = ProcessorRoster(2, {"alpha": "addr-alpha", "beta": "addr-beta",
                                          "gamma": "addr-gamma"})
    reopened_roster.add("delta", "addr-delta")  # config drifted while down
    recovered = Coordinator(reopened_roster, reopened, transport)
    still_open = recovered.recover()
    print("  recovery left %d open request(s)" % len(still_open))
    state = recovered.status(crash_plan.request_id)
    print("  request %s -> %d/%d completed=%s; stored plan unchanged: processors=%s"
          % (crash_plan.request_id, state.success_count, state.plan.threshold,
             state.satisfied, sorted(state.plan.processor_names)))
    reopened.close()

    banner("5. a late ack cannot settle a reused business id")
    ledger2 = Ledger(db_path)
    coord2 = Coordinator(reopened_roster, ledger2, transport)
    old = coord2.start_request("order-483")
    coord2.ack(old.request_id, "alpha")
    coord2.ack(old.request_id, "beta")
    print("  first request for order-483 completed: %s" % coord2.status(old.request_id).satisfied)
    new = coord2.start_request("order-483")
    print("  business id reused; new correlation id is different: %s"
          % (new.request_id != old.request_id))
    late = coord2.ack(old.request_id, "gamma", claimed_business_id="order-483")
    print("  late ack carrying the old request id: %s" % late)
    print("  new request count is still %d/%d"
          % (coord2.status(new.request_id).success_count,
             coord2.status(new.request_id).plan.threshold))
    ledger2.close()


if __name__ == "__main__":
    fd, path = tempfile.mkstemp(suffix=".sqlite3")
    os.close(fd)
    try:
        main(path)
    finally:
        os.unlink(path)
        for suffix in ("-wal", "-shm"):
            try:
                os.unlink(path + suffix)
            except FileNotFoundError:
                pass
