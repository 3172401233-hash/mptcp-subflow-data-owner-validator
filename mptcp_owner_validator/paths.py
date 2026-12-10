"""Address and subflow registries with generation-fenced updates."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .bounded import BoundedTable
from .models import (
    AddressRecord,
    AddressState,
    Endpoint,
    MemoryLimits,
    SubflowRecord,
    SubflowState,
)


@dataclass
class AddressEvent:
    kind: str
    address_id: str
    endpoint: Endpoint
    at_ms: float
    generation: int = 1
    sequence: int = 0
    nat_mapping_id: str | None = None
    subflow_id: str | None = None


class AddressRegistry:
    def __init__(self, limits: MemoryLimits | None = None) -> None:
        self.limits = limits or MemoryLimits()
        self.addresses = BoundedTable[str, AddressRecord](
            max_items=self.limits.max_addresses,
            max_bytes=self.limits.max_address_bytes,
            name="address-registry",
        )
        self.applied_adds = 0
        self.applied_removes = 0
        self.applied_rebinds = 0
        self.stale_events = 0
        self.replayed_events = 0
        self.tombstones: dict[str, int] = {}

    def get(self, address_id: str) -> AddressRecord | None:
        return self.addresses.get(address_id)

    def apply_add(self, event: AddressEvent) -> tuple[bool, str]:
        existing = self.addresses.get(event.address_id)
        if existing is not None and event.generation < existing.generation:
            self.stale_events += 1
            return False, "stale-generation"
        if existing is not None and event.generation == existing.generation:
            self.replayed_events += 1
            return False, "duplicate-generation"
        if (
            existing is not None
            and existing.state in {AddressState.REMOVED, AddressState.REVOKED}
            and event.generation <= self.tombstones.get(event.address_id, 0)
        ):
            self.stale_events += 1
            return False, "revoked-address-tombstone"

        record = existing or AddressRecord(
            address_id=event.address_id,
            endpoint=event.endpoint,
        )
        record.endpoint = event.endpoint
        record.generation = event.generation
        record.sequence = event.sequence
        record.nat_mapping_id = event.nat_mapping_id
        record.subflow_id = event.subflow_id or record.subflow_id
        record.observed_at_ms = event.at_ms
        record.state = AddressState.ADVERTISED
        if existing is None:
            self.addresses.put(event.address_id, record)
        else:
            self.addresses.put(event.address_id, record)
        self.applied_adds += 1
        return True, "added" if existing is None else "updated"

    def apply_remove(self, event: AddressEvent) -> tuple[bool, str]:
        existing = self.addresses.get(event.address_id)
        if existing is not None and event.generation < existing.generation:
            self.stale_events += 1
            return False, "stale-generation"
        if existing is None:
            record = AddressRecord(
                address_id=event.address_id,
                endpoint=event.endpoint,
                state=AddressState.REMOVED,
                generation=event.generation,
                sequence=event.sequence,
                subflow_id=event.subflow_id,
                observed_at_ms=event.at_ms,
                removed_at_ms=event.at_ms,
                note="remove-before-add-tombstone",
            )
            self.addresses.put(event.address_id, record)
        else:
            if event.generation == existing.generation and existing.state in {
                AddressState.REMOVED,
                AddressState.REVOKED,
            }:
                self.replayed_events += 1
                return False, "duplicate-remove"
            existing.generation = max(existing.generation, event.generation)
            existing.sequence = event.sequence
            existing.state = AddressState.REMOVED
            existing.removed_at_ms = event.at_ms
            existing.observed_at_ms = event.at_ms
            self.addresses.put(event.address_id, existing)
        self.tombstones[event.address_id] = max(
            self.tombstones.get(event.address_id, 0), event.generation
        )
        self.applied_removes += 1
        return True, "removed"

    def apply_nat_rebind(self, event: AddressEvent) -> tuple[bool, str]:
        record = self.addresses.get(event.address_id)
        if record is None:
            self.stale_events += 1
            return False, "unknown-address"
        if event.generation < record.generation:
            self.stale_events += 1
            return False, "stale-generation"
        record.endpoint = event.endpoint
        record.nat_mapping_id = event.nat_mapping_id or record.nat_mapping_id
        record.generation = max(record.generation, event.generation)
        record.sequence = event.sequence
        record.state = AddressState.REBINDING
        record.observed_at_ms = event.at_ms
        self.addresses.put(event.address_id, record)
        self.applied_rebinds += 1
        return True, "rebinding"

    def confirm(self, address_id: str, now_ms: float) -> AddressRecord | None:
        record = self.addresses.get(address_id)
        if record is None:
            return None
        if record.state == AddressState.REBINDING:
            record.state = AddressState.ACTIVE
            record.observed_at_ms = now_ms
            self.addresses.put(address_id, record)
        elif record.state == AddressState.ADVERTISED:
            record.state = AddressState.ACTIVE
            self.addresses.put(address_id, record)
        return record

    def is_usable(self, address_id: str) -> bool:
        record = self.addresses.get(address_id)
        return record is not None and record.state in {
            AddressState.ADVERTISED,
            AddressState.ACTIVE,
            AddressState.REBINDING,
        }

    def snapshot(self) -> dict[str, Any]:
        return {
            "appliedAdds": self.applied_adds,
            "appliedRemoves": self.applied_removes,
            "appliedRebinds": self.applied_rebinds,
            "staleEvents": self.stale_events,
            "replayedEvents": self.replayed_events,
            "registry": self.addresses.snapshot(),
            "addresses": [item.to_dict() for item in self.addresses.values()],
        }


class SubflowRegistry:
    def __init__(self, limits: MemoryLimits | None = None) -> None:
        self.limits = limits or MemoryLimits()
        self.subflows = BoundedTable[str, SubflowRecord](
            max_items=self.limits.max_subflows,
            max_bytes=self.limits.max_subflow_bytes,
            name="subflow-registry",
        )

    def add(self, record: SubflowRecord) -> SubflowRecord:
        return self.subflows.put(record.subflow_id, record)

    def get(self, subflow_id: str) -> SubflowRecord | None:
        return self.subflows.get(subflow_id)

    def require(self, subflow_id: str) -> SubflowRecord:
        return self.subflows.require(subflow_id)

    def set_state(
        self,
        subflow_id: str,
        state: SubflowState,
        now_ms: float,
    ) -> SubflowRecord:
        record = self.require(subflow_id)
        record.state = state
        record.last_activity_ms = now_ms
        if state == SubflowState.ACTIVE and record.activated_at_ms is None:
            record.activated_at_ms = now_ms
        if state == SubflowState.FAILED and record.failed_at_ms is None:
            record.failed_at_ms = now_ms
        if state == SubflowState.ACTIVE and record.failed_at_ms is not None:
            record.recovered_at_ms = now_ms
        self.subflows.put(subflow_id, record)
        return record

    def candidates(self, addresses: AddressRegistry) -> list[SubflowRecord]:
        usable_states = {
            SubflowState.STANDBY,
            SubflowState.ACTIVE,
            SubflowState.PROBING,
        }
        result = [
            record
            for record in self.subflows.values()
            if record.state in usable_states and addresses.is_usable(record.address_id)
        ]
        return sorted(result, key=lambda item: (item.srtt_ms, item.subflow_id))

    def choose_backup(self, addresses: AddressRegistry) -> SubflowRecord | None:
        candidates = self.candidates(addresses)
        backups = [item for item in candidates if item.role in {"backup", "new"}]
        return (backups or candidates)[0] if (backups or candidates) else None

    def snapshot(self) -> dict[str, Any]:
        return {
            "registry": self.subflows.snapshot(),
            "subflows": [item.to_dict() for item in self.subflows.values()],
        }
