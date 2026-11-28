"""Pointwise delivery: broadcast requests with pinned success thresholds.

A request is broadcast to the processors that were configured at the moment it
was created.  The caller waits for the success-acknowledgement count that was
also fixed at creation time, even if the processor roster is edited while the
request is in flight.  Acknowledgements are persisted before they count, so a
coordinator that restarts can pick up exactly where it stopped.

See ``README.md`` for the design rationale and the runnable demo.
"""

from .config import (
    InvalidConfigError,
    Processor,
    ProcessorRoster,
    RequestPlan,
)
from .coordinator import Coordinator, DeliveryResult, WaitResult
from .ledger import (
    AckOutcome,
    DuplicateRequestError,
    Ledger,
    LedgerError,
    RequestState,
    UnknownRequestError,
)

__all__ = [
    "AckOutcome",
    "Coordinator",
    "DeliveryResult",
    "DuplicateRequestError",
    "InvalidConfigError",
    "Ledger",
    "LedgerError",
    "Processor",
    "ProcessorRoster",
    "RequestPlan",
    "RequestState",
    "UnknownRequestError",
    "WaitResult",
]
