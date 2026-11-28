# Pointwise delivery

A request is broadcast to the local processors that exist when it is created.
The initiator waits for the number of successful acknowledgements fixed by
configuration **at that moment**. The processor roster may be edited while the
request is in flight, and acknowledgements may arrive after a request has
already been satisfied — possibly against a *different* request that reuses the
same business number. This package implements request correlation and a durable
acknowledgement ledger so that a coordinator which restarts can finish the same
request rather than lose it, and so that the success bar of an in-flight
request is never rewritten underneath the initiator.

## Layout

| File | Responsibility |
| --- | --- |
| `pointwise/config.py` | Mutable `ProcessorRoster`; immutable, pinnable `RequestPlan`. |
| `pointwise/ledger.py` | SQLite request/ack ledger, correlation, idempotency, recovery. |
| `pointwise/coordinator.py` | Start / broadcast / wait / recover / redeliver. |
| `demo.py` | Runnable walkthrough of the four scenarios. |
| `tests/` | `unittest` suite (36 tests), no third-party dependencies. |

Run the demo and the tests:

```sh
PYTHONPATH=. python3 demo.py
PYTHONPATH=. python3 -m unittest discover -s tests -v
```

## The two identities

A **business id** names the business operation. It is routinely reused — a
retry, a re-submitted job, or simply the next order with the same number.

A **request id** is the correlation key. It is generated per broadcast
(`<business_id>-<uuid>`) and is what every acknowledgement must carry. Business
ids therefore locate history (`list_requests(business_id=...)`) but never
attribute an acknowledgement.

This separation is what makes the late-ack / reused-business-number race safe:

* ack for request A carries request A's id, so it can never be counted for a
  later request B even when both say `business_id = order-483`;
* acks that cannot be attributed (unknown request id, business-id mismatch,
  processor outside the pinned plan) are written to `ack_anomalies` rather than
  silently dropped, so a misroute is auditable instead of invisible.

## Why a mid-flight processor must not move the bar

When a request starts, the coordinator writes a **pinned plan** to the ledger:
the exact processor set and the exact threshold. That object is never re-read
from the live configuration afterwards.

If adding a processor mid-flight raised the threshold, an initiator that was
already waiting on 2 acks would suddenly need 3 — after possibly having
received its answer. Two failure modes follow:

1. **Stranding a caller.** The caller may already have returned a success
   result to *its* caller. Re-raising the bar makes that result retroactively
   wrong, or hangs a wait that had a legitimate finite target.
2. **Moving the goalposts to match the sender set.** The threshold is a
   promise to the initiator about *this* request. New processors were not part
   of that promise. Letting the roster edit the promise makes the contract
   depend on wall-clock timing rather than on what the caller agreed to.

The mirror-image rule holds for acknowledgements: a processor that did not
exist when the request was planned cannot contribute to it, and an ack that
arrives after completion is recorded for audit but flagged `counted = 0`. It
cannot inflate the count and cannot make a completed request "more complete".

So the invariant is: **the processor set and the success threshold are both
facts about the request, fixed at creation; the live roster only decides which
processors *future* requests go to.**

## Durability and restart

The ledger is SQLite in WAL mode with `synchronous=FULL`; all mutations use
`BEGIN IMMEDIATE`. The relevant guarantees:

* **Plan before send.** `create_request` persists the plan and a pending
  delivery row per processor before the first broadcast. A crash mid-broadcast
  leaves a fully specified request behind.
* **Accept before count.** `accept_ack` writes the incoming ack to
  `inbound_acks` durably before any settling. Acks that arrive while the
  coordinator is down are replayed on `recover()` / `process_pending_inbound()`.
* **Ack and completion commit together.** `record_ack` inserts the ack event
  and, in the same transaction, updates the request to `completed` once the
  pinned threshold is met. A crash leaves both or neither.
* **Idempotent.** `ack_events` is unique per `(request_id, processor, status)`,
  so redelivery, duplicate acks and double recovery cannot inflate the count.
  `reconcile()` is a safety net that re-derives completion from the durable
  acks if a crash ever landed between the two writes.
* **Redelivery uses the stored plan.** After recovery, `redeliver()` re-sends
  only to processors in the *pinned* plan, never to processors added while the
  coordinator was down.

Recovery is stateless with respect to the coordinator: an instance created long
after a crash reads the same database and continues the same request, because
nothing it needs lives only in memory.

## API sketch

```python
from pointwise import Coordinator, Ledger, ProcessorRoster

roster = ProcessorRoster(ack_target=2,
                         processors={"alpha": "a", "beta": "b", "gamma": "c"})
ledger = Ledger("delivery.sqlite3")
coord = Coordinator(roster, ledger, transport=deliver_one)

plan = coord.start_request("order-481")      # pinned; persisted; broadcast
coord.ack(plan.request_id, "alpha")
coord.ack(plan.request_id, "beta")
coord.wait(plan.request_id)                  # settles at the pinned 2, not the live 2/3/4

# later, in a new process:
coord2 = Coordinator(ProcessorRoster.from_file("roster.json"),
                     Ledger("delivery.sqlite3"), transport=deliver_one)
coord2.recover()                             # replays queued acks, re-derives state
```

`transport` is a callable `(processor, plan, correlation_id) -> anything`; it
must echo `correlation_id` back on the processor's acknowledgement. Raising
from it records a failed delivery attempt and does not change the threshold.

## Configuration

```json
{"version": 1,
 "ack_target": 2,
 "processors": {"alpha": "addr-alpha", "beta": "addr-beta", "gamma": "addr-gamma"}}
```

`ack_target` must be between 1 and the number of configured processors.
Roster edits are validated atomically: a rejected `add`/`remove`/`configure`
leaves the previous configuration intact. Mutations bump `version` so each
request's plan can be attributed to the generation it was created in.
