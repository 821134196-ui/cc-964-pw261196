"""Coordinator: start requests, fan out, gather acknowledgements, recover.

The coordinator never stores request state in memory across a restart.  Every
decision is derived from the durable ledger:

* when a request starts, its plan is written before anything is broadcast;
* when an ack arrives, it is written before it is counted;
* when the coordinator comes back up, it replays inbound acks and re-checks
  open requests against the ledger.

Because the plan (roster snapshot + threshold) is in the ledger rather than
read from the live configuration, a roster edit made while a request is in
flight cannot move that request's bar.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, List, Optional, Sequence

from .config import Processor, ProcessorRoster, RequestPlan
from .ledger import AckOutcome, Ledger, RequestState

# A transport delivers a request to one processor.  It is given the pinned
# plan and the request id (the correlation key the processor must echo back on
# its acknowledgement); it never gets just the business id.
Transport = Callable[[Processor, RequestPlan, str], Any]


@dataclass(frozen=True)
class DeliveryResult:
    processor: str
    ok: bool
    error: Optional[str] = None


@dataclass(frozen=True)
class WaitResult:
    request_id: str
    completed: bool
    success_count: int
    threshold: int
    timed_out: bool
    state: RequestState

    @property
    def satisfied(self) -> bool:
        return self.completed


class Coordinator:
    """Owns the boundary between a mutable roster and durable requests."""

    def __init__(
        self,
        roster: ProcessorRoster,
        ledger: Ledger,
        transport: Optional[Transport] = None,
    ) -> None:
        self._roster = roster
        self._ledger = ledger
        self._transport = transport
        self._lock = threading.RLock()

    # -- accessors -------------------------------------------------------

    @property
    def roster(self) -> ProcessorRoster:
        return self._roster

    @property
    def ledger(self) -> Ledger:
        return self._ledger

    def set_transport(self, transport: Transport) -> None:
        self._transport = transport

    # -- starting a request ---------------------------------------------

    def start_request(
        self,
        business_id: str,
        request_id: Optional[str] = None,
    ) -> RequestPlan:
        """Plan, persist, then broadcast a request.

        Returns the pinned :class:`RequestPlan`; the caller waits on
        ``plan.request_id``.  The plan is written before the first delivery, so
        even a roster edit racing the fan-out cannot alter this request's
        threshold.
        """
        with self._lock:
            plan = self._roster.start_request(business_id, request_id=request_id)
            self._ledger.create_request(plan)
            deliveries = self._deliver(plan)
        return plan

    def _deliver(
        self,
        plan: RequestPlan,
        processors: Optional[Sequence[Processor]] = None,
    ) -> List[DeliveryResult]:
        targets = tuple(plan.processors if processors is None else processors)
        results: List[DeliveryResult] = []
        if self._transport is None:
            for processor in targets:
                self._ledger.mark_delivery(
                    plan.request_id,
                    processor.name,
                    "failed",
                    "no transport configured",
                )
                results.append(
                    DeliveryResult(
                        processor=processor.name,
                        ok=False,
                        error="no transport configured",
                    )
                )
            return results
        for processor in targets:
            try:
                self._transport(processor, plan, plan.request_id)
            except Exception as exc:  # noqa: BLE001 - a bad transport is data
                self._ledger.mark_delivery(
                    plan.request_id, processor.name, "failed", str(exc)
                )
                results.append(
                    DeliveryResult(processor=processor.name, ok=False, error=str(exc))
                )
            else:
                self._ledger.mark_delivery(plan.request_id, processor.name, "delivered")
                results.append(DeliveryResult(processor=processor.name, ok=True))
        return results

    # -- acknowledgements ---------------------------------------------

    def ack(
        self,
        request_id: str,
        processor: str,
        status: str = "ok",
        claimed_business_id: Optional[str] = None,
    ) -> AckOutcome:
        """Accept an acknowledgement from any source (live or after restart)."""
        return self._ledger.accept_and_process_ack(
            request_id=request_id,
            processor=processor,
            status=status,
            claimed_business_id=claimed_business_id,
        )

    # -- waiting -----------------------------------------------------

    def status(self, request_id: str) -> RequestState:
        return self._ledger.request_state(request_id)

    def wait(
        self,
        request_id: str,
        timeout: Optional[float] = None,
        poll_interval: float = 0.05,
    ) -> WaitResult:
        """Wait until the request's *pinned* threshold is met.

        The threshold comes from the ledgered plan, not from
        ``self._roster.ack_target``, so processors added or removed while we
        wait cannot change the number of acknowledgements we need.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            state = self._ledger.request_state(request_id)
            if state.satisfied:
                return WaitResult(
                    request_id=request_id,
                    completed=True,
                    success_count=state.success_count,
                    threshold=state.plan.threshold,
                    timed_out=False,
                    state=state,
                )
            if deadline is not None and time.monotonic() >= deadline:
                return WaitResult(
                    request_id=request_id,
                    completed=state.satisfied,
                    success_count=state.success_count,
                    threshold=state.plan.threshold,
                    timed_out=True,
                    state=state,
                )
            time.sleep(poll_interval)

    # -- recovery -------------------------------------------------------

    def recover(self) -> List[RequestState]:
        """Reconcile the ledger after a restart.

        Replays every acknowledgement accepted before the crash, re-derives
        completion for open requests, and returns the requests that are still
        open so the caller can re-drive them.
        """
        with self._lock:
            self._ledger.process_pending_inbound()
            for state in self._ledger.list_open_requests():
                self._ledger.reconcile(state.plan.request_id)
            return self._ledger.list_open_requests()

    def redeliver(self, request_id: str) -> List[DeliveryResult]:
        """Re-broadcast an open request to the processors in its *pinned* plan.

        Used after recovery.  The plan comes from the ledger, so processors
        added to the live roster since the request began are not included.
        """
        with self._lock:
            state = self._ledger.request_state(request_id)
            if state.satisfied:
                return []
            plan = state.plan
            pending = [
                plan.processor(name)
                for name in state.pending_delivery_processors
                if plan.processor(name) is not None
            ]
            return self._deliver(plan, pending)
