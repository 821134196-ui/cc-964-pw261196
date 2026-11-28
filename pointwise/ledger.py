"""Durable, crash-safe request/acknowledgement ledger backed by SQLite.

Correlation rules enforced here:

* ``request_id`` is the correlation key.  A ``business_id`` identifies the
  business operation and may legitimately be reused by a later request, so it
  can never be used to attribute an acknowledgement.
* An acknowledgement is persisted first, in the same transaction that
  re-counts successful acknowledgements and, if the pinned threshold is met,
  marks the request complete.  A coordinator that dies at any point therefore
  either sees the acknowledgement or does not, never a half-applied state.
* Acknowledgements are unique per ``(request_id, processor, status)``, so
  redelivery or a duplicate ack cannot inflate the success count.
* Only ``status='ok'`` acknowledgements from processors in the request's
  *pinned* plan count.  The live roster is never consulted while counting.
* Ack attempts that cannot be attributed (unknown request, processor not in
  the plan, mismatched business id) are quarantined in ``ack_anomalies``
  instead of being silently dropped.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

from .config import Processor, RequestPlan


class LedgerError(Exception):
    """Base class for ledger errors."""


class UnknownRequestError(LedgerError, KeyError):
    """The request id is not present in the ledger."""


class DuplicateRequestError(LedgerError):
    """A request with that id already exists; request ids are never reused."""


class UnknownDeliveryError(LedgerError):
    """No delivery row exists for the requested processor."""


@dataclass(frozen=True)
class RequestState:
    """A consistent view of one persisted request."""

    plan: RequestPlan
    status: str  # "open" | "completed"
    created_at: float
    completed_at: Optional[float]
    success_count: int
    error_count: int
    acked_processors: Tuple[str, ...]
    deliveries: Mapping[str, str]  # processor -> pending|delivered|failed
    delivery_attempts: Mapping[str, int]

    @property
    def satisfied(self) -> bool:
        return self.status == "completed"

    @property
    def remaining(self) -> int:
        return max(0, self.plan.threshold - self.success_count)

    @property
    def pending_delivery_processors(self) -> Tuple[str, ...]:
        return tuple(
            name
            for name in sorted(self.deliveries)
            if self.deliveries[name] != "delivered"
        )


@dataclass(frozen=True)
class AckOutcome:
    """Result of submitting one acknowledgement."""

    request_id: str
    processor: str
    accepted: bool
    counted: bool
    duplicate: bool
    late: bool
    reason: str
    success_count: int
    threshold: Optional[int]
    status: Optional[str]
    completed: bool

    def __str__(self) -> str:
        suffix = ""
        if self.threshold is not None:
            suffix = " (%d/%d)" % (self.success_count, self.threshold)
        return "ack %s/%s: %s%s" % (
            self.request_id,
            self.processor,
            self.reason,
            suffix,
        )


@dataclass(frozen=True)
class AckRecord:
    processor: str
    status: str
    claimed_business_id: Optional[str]
    received_at: float


@dataclass(frozen=True)
class InboundAck:
    """An acknowledgement accepted but not necessarily settled yet."""

    id: int
    request_id: str
    processor: str
    status: str
    claimed_business_id: Optional[str]
    received_at: float


@dataclass(frozen=True)
class AnomalyRecord:
    request_id: str
    processor: Optional[str]
    claimed_business_id: Optional[str]
    reason: str
    detail: Optional[str]
    received_at: float


_SCHEMA = """
CREATE TABLE IF NOT EXISTS requests (
    request_id      TEXT PRIMARY KEY,
    business_id     TEXT NOT NULL,
    roster_version  INTEGER NOT NULL,
    threshold       INTEGER NOT NULL,
    processors_json TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('open', 'completed')),
    created_at      REAL NOT NULL,
    completed_at    REAL
);
CREATE INDEX IF NOT EXISTS idx_requests_business
    ON requests(business_id, created_at);
CREATE INDEX IF NOT EXISTS idx_requests_status
    ON requests(status, created_at);

CREATE TABLE IF NOT EXISTS deliveries (
    request_id  TEXT NOT NULL REFERENCES requests(request_id),
    processor   TEXT NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('pending', 'delivered', 'failed')),
    attempts    INTEGER NOT NULL DEFAULT 0,
    last_error  TEXT,
    updated_at  REAL NOT NULL,
    PRIMARY KEY (request_id, processor)
);

CREATE TABLE IF NOT EXISTS ack_events (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id          TEXT NOT NULL REFERENCES requests(request_id),
    processor           TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('ok', 'error')),
    claimed_business_id TEXT,
    received_at         REAL NOT NULL,
    counted             INTEGER NOT NULL DEFAULT 0,
    UNIQUE (request_id, processor, status)
);
CREATE INDEX IF NOT EXISTS idx_ack_events_request
    ON ack_events(request_id, status);

CREATE TABLE IF NOT EXISTS inbound_acks (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id          TEXT NOT NULL,
    processor           TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('ok', 'error')),
    claimed_business_id TEXT,
    received_at         REAL NOT NULL,
    processed_at        REAL
);
CREATE INDEX IF NOT EXISTS idx_inbound_unprocessed
    ON inbound_acks(processed_at, id);

CREATE TABLE IF NOT EXISTS ack_anomalies (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id          TEXT NOT NULL,
    processor           TEXT,
    claimed_business_id TEXT,
    reason              TEXT NOT NULL,
    detail              TEXT,
    received_at         REAL NOT NULL
);
"""


class Ledger:
    """SQLite-backed request and acknowledgement ledger.

    The connection uses WAL journalling plus ``synchronous=FULL``, and every
    mutation runs in a ``BEGIN IMMEDIATE`` transaction.  Either the ledger is
    left untouched by a crash, or the acknowledgement and the completion marker
    are both durable.
    """

    def __init__(self, path: str, busy_timeout_ms: int = 5000) -> None:
        self._path = str(path)
        self._lock = threading.RLock()
        self._closed = False
        self._conn = sqlite3.connect(
            self._path,
            isolation_level=None,
            check_same_thread=False,
            timeout=busy_timeout_ms / 1000.0,
        )
        self._conn.row_factory = sqlite3.Row
        cur = self._conn.cursor()
        # WAL for crash recovery and readers not blocking the writer; FULL so
        # ack commits survive machine/process failure, not only app failure.
        cur.execute("PRAGMA journal_mode=WAL")
        cur.execute("PRAGMA synchronous=FULL")
        cur.execute("PRAGMA foreign_keys=ON")
        cur.execute("PRAGMA busy_timeout=%d" % busy_timeout_ms)
        cur.executescript(_SCHEMA)
        cur.execute("PRAGMA user_version=1")

    # -- lifecycle -------------------------------------------------------

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._conn.close()
            self._closed = True

    def __enter__(self) -> "Ledger":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _ensure_open(self) -> None:
        if self._closed:
            raise LedgerError("ledger is closed")

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """Serialise a write transaction across threads and processes."""
        with self._lock:
            self._ensure_open()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    # -- request creation ------------------------------------------------

    def create_request(self, plan: RequestPlan, now: Optional[float] = None) -> RequestPlan:
        """Persist a plan and its pending delivery rows atomically.

        A duplicate ``request_id`` is an error: reusing an id would let an old,
        late acknowledgement be mistaken for the new request's evidence.
        """
        created_at = time.time() if now is None else now
        processors_json = json.dumps(
            [p.to_dict() for p in plan.processors], separators=(",", ":"), sort_keys=True
        )
        with self._tx() as conn:
            existing = conn.execute(
                "SELECT 1 FROM requests WHERE request_id = ?", (plan.request_id,)
            ).fetchone()
            if existing is not None:
                raise DuplicateRequestError(
                    "request id %r already exists in the ledger" % plan.request_id
                )
            conn.execute(
                "INSERT INTO requests "
                "(request_id, business_id, roster_version, threshold, "
                " processors_json, status, created_at, completed_at) "
                "VALUES (?, ?, ?, ?, ?, 'open', ?, NULL)",
                (
                    plan.request_id,
                    plan.business_id,
                    plan.roster_version,
                    plan.threshold,
                    processors_json,
                    created_at,
                ),
            )
            for processor in plan.processors:
                conn.execute(
                    "INSERT INTO deliveries "
                    "(request_id, processor, state, attempts, last_error, updated_at) "
                    "VALUES (?, ?, 'pending', 0, NULL, ?)",
                    (plan.request_id, processor.name, created_at),
                )
        return plan

    # -- delivery bookkeeping --------------------------------------------

    def mark_delivery(
        self,
        request_id: str,
        processor: str,
        state: str,
        error: Optional[str] = None,
        now: Optional[float] = None,
    ) -> int:
        """Record the outcome of one delivery attempt; return the attempt count.

        Delivery state is an audit trail only.  It never contributes to the
        success count: a failed delivery does not lower the pinned threshold.
        """
        if state not in ("delivered", "failed", "pending"):
            raise ValueError("invalid delivery state %r" % (state,))
        at = time.time() if now is None else now
        with self._tx() as conn:
            row = conn.execute(
                "SELECT processors_json FROM requests WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            if row is None:
                raise UnknownRequestError(request_id)
            if processor not in _planned_names(row):
                raise UnknownDeliveryError(
                    "processor %r is not planned for request %r"
                    % (processor, request_id)
                )
            result = conn.execute(
                "UPDATE deliveries SET state = ?, attempts = attempts + 1, "
                "last_error = ?, updated_at = ? "
                "WHERE request_id = ? AND processor = ?",
                (state, error, at, request_id, processor),
            )
            if result.rowcount == 0:
                raise UnknownDeliveryError(
                    "no delivery row for %r/%r" % (request_id, processor)
                )
            attempts = conn.execute(
                "SELECT attempts FROM deliveries WHERE request_id = ? AND processor = ?",
                (request_id, processor),
            ).fetchone()[0]
        return int(attempts)

    # -- acknowledgements ------------------------------------------------

    def record_ack(
        self,
        request_id: str,
        processor: str,
        status: str = "ok",
        claimed_business_id: Optional[str] = None,
        now: Optional[float] = None,
    ) -> AckOutcome:
        """Persist one acknowledgement and settle the request if warranted.

        ``request_id`` is mandatory.  There is intentionally no code path that
        attributes an ack using only the business id.
        """
        if not isinstance(request_id, str) or not request_id:
            raise ValueError(
                "acknowledgement must carry a non-empty request_id; "
                "a business_id alone is not a correlation key"
            )
        if not isinstance(processor, str) or not processor:
            raise ValueError("acknowledgement must carry a non-empty processor")
        if status not in ("ok", "error"):
            raise ValueError("acknowledgement status must be 'ok' or 'error'")
        if claimed_business_id is not None and not isinstance(claimed_business_id, str):
            raise ValueError("claimed business id must be a string")
        at = time.time() if now is None else now

        with self._tx() as conn:
            row = conn.execute(
                "SELECT business_id, roster_version, threshold, processors_json, status "
                "FROM requests WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            if row is None:
                self._write_anomaly(
                    conn,
                    request_id=request_id,
                    processor=processor,
                    claimed_business_id=claimed_business_id,
                    reason="unknown_request",
                    detail="no request with this id exists in the ledger",
                    at=at,
                )
                return AckOutcome(
                    request_id=request_id,
                    processor=processor,
                    accepted=False,
                    counted=False,
                    duplicate=False,
                    late=False,
                    reason="unknown_request",
                    success_count=0,
                    threshold=None,
                    status=None,
                    completed=False,
                )

            threshold = int(row["threshold"])
            roster_version = int(row["roster_version"])
            planned = _planned_names(row)
            was_open = row["status"] == "open"
            success_before = _count_ok(conn, request_id)

            if (
                claimed_business_id is not None
                and claimed_business_id != row["business_id"]
            ):
                self._write_anomaly(
                    conn,
                    request_id=request_id,
                    processor=processor,
                    claimed_business_id=claimed_business_id,
                    reason="business_id_mismatch",
                    detail="request %r belongs to business %r, ack claimed %r"
                    % (request_id, row["business_id"], claimed_business_id),
                    at=at,
                )
                return AckOutcome(
                    request_id=request_id,
                    processor=processor,
                    accepted=False,
                    counted=False,
                    duplicate=False,
                    late=not was_open,
                    reason="business_id_mismatch",
                    success_count=success_before,
                    threshold=threshold,
                    status=row["status"],
                    completed=not was_open,
                )

            if processor not in planned:
                # The live roster may have gained this processor, but the
                # request's pinned plan is what decides who can settle it.
                self._write_anomaly(
                    conn,
                    request_id=request_id,
                    processor=processor,
                    claimed_business_id=claimed_business_id,
                    reason="processor_not_planned",
                    detail="processor %r was not in the pinned plan (roster v%d)"
                    % (processor, roster_version),
                    at=at,
                )
                return AckOutcome(
                    request_id=request_id,
                    processor=processor,
                    accepted=False,
                    counted=False,
                    duplicate=False,
                    late=not was_open,
                    reason="processor_not_planned",
                    success_count=success_before,
                    threshold=threshold,
                    status=row["status"],
                    completed=not was_open,
                )

            already = conn.execute(
                "SELECT 1 FROM ack_events "
                "WHERE request_id = ? AND processor = ? AND status = ?",
                (request_id, processor, status),
            ).fetchone()
            if already is not None:
                # Idempotent: the exact same ack has been durable since the
                # first time it arrived, so it cannot count twice.
                return AckOutcome(
                    request_id=request_id,
                    processor=processor,
                    accepted=False,
                    counted=False,
                    duplicate=True,
                    late=not was_open,
                    reason="duplicate_ack",
                    success_count=success_before,
                    threshold=threshold,
                    status=row["status"],
                    completed=not was_open,
                )

            # An ack only counts if the request was still open when it was
            # accepted.  Acks that arrive after completion are kept for audit
            # but flagged counted=0, so they can never inflate the count or
            # retroactively raise the bar.
            counts = status == "ok" and was_open
            conn.execute(
                "INSERT INTO ack_events "
                "(request_id, processor, status, claimed_business_id, received_at, counted) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (request_id, processor, status, claimed_business_id, at, 1 if counts else 0),
            )
            success_count = _count_ok(conn, request_id)

            completed = not was_open
            if was_open:
                if status == "ok" and success_count >= threshold:
                    # Same transaction as the INSERT above: a crash can either
                    # leave both the ack and the completion marker, or neither.
                    conn.execute(
                        "UPDATE requests SET status = 'completed', completed_at = ? "
                        "WHERE request_id = ? AND status = 'open'",
                        (at, request_id),
                    )
                    completed = True
                reason = "ok" if status == "ok" else "error"
                late = False
            else:
                # A late, genuine ack for an already satisfied request. It is
                # kept for audit but cannot move the request or lower its bar.
                reason = "after_completion" if status == "ok" else "error_after_completion"
                late = True

        return AckOutcome(
            request_id=request_id,
            processor=processor,
            accepted=True,
            counted=status == "ok" and not late,
            duplicate=False,
            late=late,
            reason=reason,
            success_count=success_count,
            threshold=threshold,
            status="completed" if completed else "open",
            completed=completed,
        )

    # -- durable inbound acknowledgement queue ---------------------------

    def accept_ack(
        self,
        request_id: str,
        processor: str,
        status: str = "ok",
        claimed_business_id: Optional[str] = None,
        now: Optional[float] = None,
    ) -> int:
        """Durably enqueue an inbound ack before any in-memory processing.

        Acknowledgements can arrive while the coordinator is down.  Writing
        them to the inbound queue first means a restart replays them instead of
        losing them.  Enqueuing does not settle anything; settling only happens
        in :meth:`record_ack`, which can run many times safely.
        """
        if not isinstance(request_id, str) or not request_id:
            raise ValueError("acknowledgement must carry a non-empty request_id")
        if not isinstance(processor, str) or not processor:
            raise ValueError("acknowledgement must carry a non-empty processor")
        if status not in ("ok", "error"):
            raise ValueError("acknowledgement status must be 'ok' or 'error'")
        at = time.time() if now is None else now
        with self._tx() as conn:
            result = conn.execute(
                "INSERT INTO inbound_acks "
                "(request_id, processor, status, claimed_business_id, received_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (request_id, processor, status, claimed_business_id, at),
            )
        return int(result.lastrowid)

    def accept_and_process_ack(
        self,
        request_id: str,
        processor: str,
        status: str = "ok",
        claimed_business_id: Optional[str] = None,
        now: Optional[float] = None,
    ) -> AckOutcome:
        """Enqueue, then settle immediately.  Safe to call repeatedly."""
        inbound_id = self.accept_ack(
            request_id=request_id,
            processor=processor,
            status=status,
            claimed_business_id=claimed_business_id,
            now=now,
        )
        outcome = self.record_ack(
            request_id=request_id,
            processor=processor,
            status=status,
            claimed_business_id=claimed_business_id,
            now=now,
        )
        self._mark_inbound_processed(inbound_id)
        return outcome

    def pending_inbound(self, limit: Optional[int] = None) -> List["InboundAck"]:
        with self._lock:
            self._ensure_open()
            sql = (
                "SELECT id, request_id, processor, status, claimed_business_id, "
                "received_at FROM inbound_acks WHERE processed_at IS NULL ORDER BY id"
            )
            params: Tuple[Any, ...] = ()
            if limit is not None:
                sql += " LIMIT ?"
                params = (limit,)
            rows = self._conn.execute(sql, params).fetchall()
        return [
            InboundAck(
                id=row["id"],
                request_id=row["request_id"],
                processor=row["processor"],
                status=row["status"],
                claimed_business_id=row["claimed_business_id"],
                received_at=float(row["received_at"]),
            )
            for row in rows
        ]

    def process_pending_inbound(self) -> List[AckOutcome]:
        """Replay every acknowledgement accepted but not yet settled.

        This is what a restart runs: acknowledgements that arrived while the
        coordinator was down are applied against the same durable plan, in the
        order they were accepted.
        """
        outcomes: List[AckOutcome] = []
        for item in self.pending_inbound():
            outcome = self.record_ack(
                request_id=item.request_id,
                processor=item.processor,
                status=item.status,
                claimed_business_id=item.claimed_business_id,
                now=item.received_at,
            )
            self._mark_inbound_processed(item.id)
            outcomes.append(outcome)
        return outcomes

    def _mark_inbound_processed(self, inbound_id: int, now: Optional[float] = None) -> None:
        at = time.time() if now is None else now
        with self._tx() as conn:
            conn.execute(
                "UPDATE inbound_acks SET processed_at = ? WHERE id = ?",
                (at, inbound_id),
            )

    def _write_anomaly(
        self,
        conn: sqlite3.Connection,
        *,
        request_id: str,
        processor: Optional[str],
        claimed_business_id: Optional[str],
        reason: str,
        detail: Optional[str],
        at: float,
    ) -> None:
        conn.execute(
            "INSERT INTO ack_anomalies "
            "(request_id, processor, claimed_business_id, reason, detail, received_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (request_id, processor, claimed_business_id, reason, detail, at),
        )

    # -- recovery / completion reconciliation ---------------------------

    def reconcile(self, request_id: str, now: Optional[float] = None) -> RequestState:
        """Re-derive completion from the durable ledger.

        Called on recovery.  Because the completion flag is normally written in
        the same transaction as the ack that crossed the threshold, this is a
        safety net rather than the primary mechanism.  It also proves that a
        restarted coordinator does not need any in-memory ack state.
        """
        at = time.time() if now is None else now
        with self._tx() as conn:
            row = conn.execute(
                "SELECT threshold, status FROM requests WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            if row is None:
                raise UnknownRequestError(request_id)
            if row["status"] == "open":
                # Repair any ack that reached the ledger but was not flagged
                # counted (for example a crash between the ack insert and the
                # completion update).  Open requests have no late acks, so
                # every durable ok ack counts.
                conn.execute(
                    "UPDATE ack_events SET counted = 1 "
                    "WHERE request_id = ? AND status = 'ok'",
                    (request_id,),
                )
                count = _count_ok(conn, request_id)
                if count >= int(row["threshold"]):
                    conn.execute(
                        "UPDATE requests SET status = 'completed', completed_at = ? "
                        "WHERE request_id = ? AND status = 'open'",
                        (at, request_id),
                    )
            state = _build_state(conn, request_id)
        return state

    # -- reads -----------------------------------------------------------

    def request_state(self, request_id: str) -> RequestState:
        with self._lock:
            self._ensure_open()
            return _build_state(self._conn, request_id)

    def list_requests(
        self,
        *,
        status: Optional[str] = None,
        business_id: Optional[str] = None,
    ) -> List[RequestState]:
        if status is not None and status not in ("open", "completed"):
            raise ValueError("invalid request status %r" % (status,))
        clauses = []
        params: List[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if business_id is not None:
            clauses.append("business_id = ?")
            params.append(business_id)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._lock:
            self._ensure_open()
            rows = self._conn.execute(
                "SELECT request_id FROM requests" + where + " ORDER BY created_at, request_id",
                tuple(params),
            ).fetchall()
            return [_build_state(self._conn, row["request_id"]) for row in rows]

    def list_open_requests(self) -> List[RequestState]:
        return self.list_requests(status="open")

    def ack_events(self, request_id: str) -> List[AckRecord]:
        with self._lock:
            self._ensure_open()
            rows = self._conn.execute(
                "SELECT processor, status, claimed_business_id, received_at "
                "FROM ack_events WHERE request_id = ? ORDER BY id",
                (request_id,),
            ).fetchall()
        return [
            AckRecord(
                processor=row["processor"],
                status=row["status"],
                claimed_business_id=row["claimed_business_id"],
                received_at=row["received_at"],
            )
            for row in rows
        ]

    def anomalies(self, request_id: Optional[str] = None) -> List[AnomalyRecord]:
        with self._lock:
            self._ensure_open()
            if request_id is None:
                rows = self._conn.execute(
                    "SELECT request_id, processor, claimed_business_id, reason, detail, "
                    "received_at FROM ack_anomalies ORDER BY id"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT request_id, processor, claimed_business_id, reason, detail, "
                    "received_at FROM ack_anomalies WHERE request_id = ? ORDER BY id",
                    (request_id,),
                ).fetchall()
        return [
            AnomalyRecord(
                request_id=row["request_id"],
                processor=row["processor"],
                claimed_business_id=row["claimed_business_id"],
                reason=row["reason"],
                detail=row["detail"],
                received_at=row["received_at"],
            )
            for row in rows
        ]


# -- internal helpers ----------------------------------------------------


def _planned_names(row: Mapping[str, Any]) -> Tuple[str, ...]:
    raw = row["processors_json"]
    data = json.loads(raw)
    return tuple(item["name"] for item in data)


def _count_ok(conn: sqlite3.Connection, request_id: str) -> int:
    row = conn.execute(
        "SELECT COUNT(DISTINCT processor) FROM ack_events "
        "WHERE request_id = ? AND status = 'ok' AND counted = 1",
        (request_id,),
    ).fetchone()
    return int(row[0])


def _build_state(conn: sqlite3.Connection, request_id: str) -> RequestState:
    row = conn.execute(
        "SELECT request_id, business_id, roster_version, threshold, processors_json, "
        "status, created_at, completed_at FROM requests WHERE request_id = ?",
        (request_id,),
    ).fetchone()
    if row is None:
        raise UnknownRequestError(request_id)
    processors = tuple(
        Processor.from_dict(item) for item in json.loads(row["processors_json"])
    )
    plan = RequestPlan(
        request_id=row["request_id"],
        business_id=row["business_id"],
        roster_version=int(row["roster_version"]),
        threshold=int(row["threshold"]),
        processors=processors,
    )

    success = _count_ok(conn, request_id)
    error_row = conn.execute(
        "SELECT COUNT(DISTINCT processor) FROM ack_events "
        "WHERE request_id = ? AND status = 'error'",
        (request_id,),
    ).fetchone()
    error_count = int(error_row[0])
    acked_rows = conn.execute(
        "SELECT DISTINCT processor FROM ack_events "
        "WHERE request_id = ? AND status = 'ok' AND counted = 1 ORDER BY processor",
        (request_id,),
    ).fetchall()
    acked = tuple(r[0] for r in acked_rows)
    delivery_rows = conn.execute(
        "SELECT processor, state, attempts FROM deliveries WHERE request_id = ? "
        "ORDER BY processor",
        (request_id,),
    ).fetchall()
    deliveries = {r["processor"]: r["state"] for r in delivery_rows}
    attempts = {r["processor"]: int(r["attempts"]) for r in delivery_rows}

    return RequestState(
        plan=plan,
        status=row["status"],
        created_at=float(row["created_at"]),
        completed_at=None if row["completed_at"] is None else float(row["completed_at"]),
        success_count=success,
        error_count=error_count,
        acked_processors=acked,
        deliveries=deliveries,
        delivery_attempts=attempts,
    )
