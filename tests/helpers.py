"""Consumer-side helpers for the tests: a fake broker and a fake processor.

These stand in for real local processors.  Nothing here is part of the
library; the tests use it to reproduce delivery failures, acknowledgements that
arrive while the coordinator is down, and reused business ids.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from pointwise import Coordinator, Ledger, ProcessorRoster, RequestPlan


@dataclass
class FakeBroker:
    """Records broadcasts and produces acknowledgements on demand."""

    delivered: List[Tuple[str, str]] = field(default_factory=list)
    fail_for: Dict[str, str] = field(default_factory=dict)
    # Acks that arrive while the coordinator cannot process them are parked
    # here, mirroring what a real inbound queue would hold.
    parked: List[Tuple[str, str, str, Optional[str]]] = field(default_factory=list)

    def transport(self, processor, plan: RequestPlan, correlation: str):
        if processor.name in self.fail_for:
            raise RuntimeError(self.fail_for[processor.name])
        self.delivered.append((plan.request_id, processor.name))

    def ack(self, coordinator: Coordinator, request_id: str, processor: str,
            status: str = "ok", claimed_business_id: Optional[str] = None):
        return coordinator.ack(
            request_id, processor, status=status,
            claimed_business_id=claimed_business_id,
        )

    def park(self, request_id: str, processor: str, status: str = "ok",
             claimed_business_id: Optional[str] = None) -> None:
        self.parked.append((request_id, processor, status, claimed_business_id))


def make_roster(ack_target: int = 2) -> ProcessorRoster:
    return ProcessorRoster(
        ack_target,
        {"alpha": "addr-alpha", "beta": "addr-beta", "gamma": "addr-gamma"},
    )


def make_coordinator(path, roster: Optional[ProcessorRoster] = None,
                     broker: Optional[FakeBroker] = None):
    roster = roster or make_roster()
    ledger = Ledger(str(path))
    coord = Coordinator(roster, ledger, broker.transport if broker else None)
    return coord, ledger
