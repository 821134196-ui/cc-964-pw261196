"""Processor roster, per-request plans and success-threshold configuration.

The configuration is deliberately *mutable*: processors can be added or
removed between two requests.  What must not change is the success threshold of
a request that has already been created, so :meth:`ProcessorRoster.start_request`
captures a frozen :class:`RequestPlan` at creation time rather than leaving
callers to look the threshold up again later.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any, Dict, FrozenSet, Mapping, Optional, Tuple


class InvalidConfigError(ValueError):
    """Configuration is unusable; no request should be created or changed."""


@dataclass(frozen=True)
class Processor:
    """A local processor that can receive a broadcast request."""

    name: str
    address: str

    def to_dict(self) -> Dict[str, str]:
        return {"name": self.name, "address": self.address}

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "Processor":
        if not isinstance(raw, Mapping):
            raise InvalidConfigError("processor entry must be an object")
        name = raw.get("name")
        address = raw.get("address")
        if not isinstance(name, str) or not isinstance(address, str):
            raise InvalidConfigError("processor name and address must be strings")
        if not name:
            raise InvalidConfigError("processor name must not be empty")
        return cls(name=name, address=address)


@dataclass(frozen=True)
class RequestPlan:
    """Everything about a request that is fixed the moment it is created.

    The plan is the contract between the caller and the coordinator:

    * ``processors`` is the exact broadcast set captured at creation;
    * ``threshold`` is the exact number of successful acknowledgements the
      caller promised to wait for.

    Both are pinned.  Editing the live :class:`ProcessorRoster` afterwards does
    not rewrite this object, and the ledger persists it alongside the request.
    """

    request_id: str
    business_id: str
    roster_version: int
    threshold: int
    processors: Tuple[Processor, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.request_id, str) or not self.request_id:
            raise InvalidConfigError("request_id must be a non-empty string")
        if not isinstance(self.business_id, str) or not self.business_id:
            raise InvalidConfigError("business_id must be a non-empty string")
        if not isinstance(self.roster_version, int) or self.roster_version < 1:
            raise InvalidConfigError("roster_version must be a positive integer")
        if not isinstance(self.threshold, int) or self.threshold < 1:
            raise InvalidConfigError("threshold must be a positive integer")
        if not self.processors:
            raise InvalidConfigError("a request needs at least one processor")
        names = [p.name for p in self.processors]
        if len(set(names)) != len(names):
            raise InvalidConfigError("request plan contains duplicate processors")
        if self.threshold > len(self.processors):
            raise InvalidConfigError(
                "threshold %d exceeds the %d planned processors"
                % (self.threshold, len(self.processors))
            )

    @property
    def processor_names(self) -> FrozenSet[str]:
        return frozenset(p.name for p in self.processors)

    def processor(self, name: str) -> Optional[Processor]:
        for p in self.processors:
            if p.name == name:
                return p
        return None

    def is_planned(self, name: str) -> bool:
        return name in self.processor_names

    def to_dict(self) -> Dict[str, Any]:
        return {
            "request_id": self.request_id,
            "business_id": self.business_id,
            "roster_version": self.roster_version,
            "threshold": self.threshold,
            "processors": [p.to_dict() for p in self.processors],
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "RequestPlan":
        if not isinstance(raw, Mapping):
            raise InvalidConfigError("request plan must be an object")
        processors_raw = raw.get("processors")
        if not isinstance(processors_raw, list):
            raise InvalidConfigError("request plan processors must be a list")
        processors = tuple(Processor.from_dict(item) for item in processors_raw)
        try:
            return cls(
                request_id=raw["request_id"],
                business_id=raw["business_id"],
                roster_version=raw["roster_version"],
                threshold=raw["threshold"],
                processors=processors,
            )
        except KeyError as exc:
            raise InvalidConfigError("missing request plan key: %s" % exc) from None


class ProcessorRoster:
    """Live roster plus the configured acknowledgement target.

    ``ack_target`` is the number of successful acknowledgements a newly created
    request must collect.  It is copied into every :class:`RequestPlan`; it is
    never re-evaluated against a later version of this object.

    Mutating the roster bumps ``version`` so requests and acknowledgements can
    be attributed to a specific configuration generation.  Requests that are
    already in flight keep their original plan and version.
    """

    def __init__(
        self,
        ack_target: int,
        processors: Mapping[str, str],
        version: int = 1,
    ) -> None:
        self._ack_target = ack_target
        self._processors = dict(processors)
        self._version = version
        self._validate_state(self._ack_target, self._processors, self._version)

    # -- validation ------------------------------------------------------

    @staticmethod
    def _validate_state(
        ack_target: int, processors: Mapping[str, str], version: int
    ) -> None:
        if isinstance(ack_target, bool) or not isinstance(ack_target, int):
            raise InvalidConfigError("ack_target must be an integer")
        if not isinstance(version, int) or version < 1:
            raise InvalidConfigError("version must be a positive integer")
        if not processors:
            raise InvalidConfigError("at least one processor must be configured")
        names = []
        for name, address in processors.items():
            if not isinstance(name, str) or not name:
                raise InvalidConfigError("processor names must be non-empty strings")
            if not isinstance(address, str) or not address:
                raise InvalidConfigError(
                    "processor address for %r must be a non-empty string" % (name,)
                )
            names.append(name)
        if len(set(names)) != len(names):
            raise InvalidConfigError("processor names must be unique")
        if ack_target < 1:
            raise InvalidConfigError("ack_target must be at least 1")
        if ack_target > len(names):
            raise InvalidConfigError(
                "ack_target %d exceeds %d configured processors"
                % (ack_target, len(names))
            )

    def _apply(self) -> None:
        self._validate_state(self._ack_target, self._processors, self._version)

    # -- reads -----------------------------------------------------------

    @property
    def ack_target(self) -> int:
        return self._ack_target

    @property
    def version(self) -> int:
        return self._version

    def processor_names(self) -> FrozenSet[str]:
        return frozenset(self._processors)

    def processors(self) -> Tuple[Processor, ...]:
        return tuple(
            Processor(name=name, address=self._processors[name])
            for name in sorted(self._processors)
        )

    def snapshot(self) -> Tuple[Processor, ...]:
        """The current roster, frozen, for use in a new request plan."""
        return self.processors()

    def start_request(
        self, business_id: str, request_id: Optional[str] = None
    ) -> RequestPlan:
        """Capture the roster, version and threshold *now*.

        This is the only place a request's threshold is decided.  Requests that
        are already in flight keep the plan they got here.
        """
        if not isinstance(business_id, str) or not business_id:
            raise InvalidConfigError("business_id must be a non-empty string")
        if request_id is None:
            # A business id can be reused by a later request, so it is not a
            # correlation key.  The generated request id is.
            request_id = "%s-%s" % (business_id, uuid.uuid4().hex)
        return RequestPlan(
            request_id=request_id,
            business_id=business_id,
            roster_version=self._version,
            threshold=self._ack_target,
            processors=self.snapshot(),
        )

    # -- mutations -------------------------------------------------------

    def add(self, name: str, address: str) -> None:
        """Add a processor and bump the roster version.

        This does not touch the acknowledgement target of any request that has
        already been planned; a processor added now will only appear in the
        snapshots of future requests.
        """
        if name in self._processors:
            raise InvalidConfigError("processor %r already configured" % (name,))
        if not isinstance(name, str) or not name:
            raise InvalidConfigError("processor name must be a non-empty string")
        if not isinstance(address, str) or not address:
            raise InvalidConfigError("processor address must be a non-empty string")
        new_processors = dict(self._processors)
        new_processors[name] = address
        self._validate_state(self._ack_target, new_processors, self._version + 1)
        self._processors = new_processors
        self._version += 1

    def remove(self, name: str) -> None:
        """Remove a processor and bump the roster version.

        Removal that would leave fewer processors than the configured
        ``ack_target`` is rejected atomically: the configuration must always be
        able to satisfy its own threshold for *new* requests.  Existing
        requests are unaffected either way, because their plan is pinned.
        """
        if name not in self._processors:
            raise KeyError(name)
        new_processors = dict(self._processors)
        del new_processors[name]
        self._validate_state(self._ack_target, new_processors, self._version + 1)
        self._processors = new_processors
        self._version += 1

    def set_ack_target(self, ack_target: int) -> None:
        """Change the target used by *future* requests only."""
        new_version = self._version + 1
        self._validate_state(ack_target, self._processors, new_version)
        self._ack_target = ack_target
        self._version = new_version

    def configure(
        self,
        processors: Optional[Mapping[str, str]] = None,
        ack_target: Optional[int] = None,
    ) -> None:
        """Atomically apply a new configuration generation.

        All validation happens before anything is mutated, so a rejected
        reconfiguration leaves the roster exactly as it was.
        """
        new_processors = (
            dict(self._processors) if processors is None else dict(processors)
        )
        new_target = self._ack_target if ack_target is None else ack_target
        new_version = self._version + 1
        self._validate_state(new_target, new_processors, new_version)
        self._processors = new_processors
        self._ack_target = new_target
        self._version = new_version

    # -- loading ---------------------------------------------------------

    @classmethod
    def from_file(cls, path: str) -> "ProcessorRoster":
        """Load a roster from a JSON file.

        Format::

            {"version": 1,
             "ack_target": 2,
             "processors": {"a": "addr-a", "b": "addr-b", "c": "addr-c"}}
        """
        with open(path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        return cls.from_mapping(raw)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "ProcessorRoster":
        if not isinstance(raw, Mapping):
            raise InvalidConfigError("configuration must be a JSON object")
        try:
            target = raw["ack_target"]
            processors = raw["processors"]
        except KeyError as exc:
            raise InvalidConfigError("missing configuration key: %s" % exc) from None
        if not isinstance(processors, Mapping):
            raise InvalidConfigError("processors must be a JSON object")
        version = raw.get("version", 1)
        return cls(ack_target=target, processors=processors, version=version)
