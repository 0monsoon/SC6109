from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Dict, Mapping, Protocol, Tuple

from .state import Key, StateSnapshot, VersionedValue

ReadFn = Callable[[Key], int]


class TxLogic(Protocol):
    """Deterministic tx logic: given read(key)->int returns write-set Key->new_value."""

    def __call__(self, read: ReadFn) -> Mapping[Key, int]: ...


@dataclass(frozen=True)
class ReadRecord:
    value: int
    version: int


class ReadSet:
    def __init__(self) -> None:
        self._reads: Dict[Key, ReadRecord] = {}

    def record(self, key: Key, vv: VersionedValue) -> int:
        if key not in self._reads:
            self._reads[key] = ReadRecord(value=vv.value, version=vv.version)
        return vv.value

    @property
    def items(self) -> Mapping[Key, ReadRecord]:
        return self._reads


@dataclass(frozen=True)
class Tx:
    tx_id: int
    logic: TxLogic
    declared_reads: Tuple[Key, ...] = ()
    declared_writes: Tuple[Key, ...] = ()


@dataclass
class TxResult:
    tx_id: int
    read_set: ReadSet
    writes: Dict[Key, int]


def execute_on_snapshot(tx: Tx, snap: StateSnapshot, cpu_cost: int = 0) -> TxResult:
    """Execute tx on a snapshot, recording read versions (for optimistic validation)."""

    rs = ReadSet()

    def read(key: Key) -> int:
        return rs.record(key, snap.read(key))

    # Deterministic busy-loop to emulate EVM compute cost.
    acc = 0
    for i in range(cpu_cost):
        acc = (acc * 1664525 + 1013904223 + i) & 0xFFFFFFFF
    _ = acc

    writes = dict(tx.logic(read))
    return TxResult(tx_id=tx.tx_id, read_set=rs, writes=writes)

