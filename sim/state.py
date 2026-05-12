from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, Iterator, Mapping, Tuple

Key = Tuple[str, str]  # (address, slot); slot="balance" by convention


@dataclass(frozen=True)
class VersionedValue:
    value: int
    version: int


class VersionedState:
    """
    Minimal EVM-like state (account + storage) with per-key versioning.
    Versions support optimistic validation while keeping deterministic commits.
    """

    def __init__(self, initial: Mapping[Key, int] | None = None) -> None:
        self._values: Dict[Key, int] = dict(initial or {})
        self._versions: Dict[Key, int] = {k: 0 for k in self._values}
        self._global_version: int = 0

    def snapshot(self) -> "StateSnapshot":
        return StateSnapshot(self._values, self._versions)

    def get(self, key: Key) -> VersionedValue:
        return VersionedValue(self._values.get(key, 0), self._versions.get(key, 0))

    def apply_writes(self, writes: Mapping[Key, int]) -> None:
        # Deterministic write application order.
        for key in sorted(writes.keys()):
            self._values[key] = int(writes[key])
            self._global_version += 1
            self._versions[key] = self._global_version

    def keys(self) -> Iterator[Key]:
        return iter(self._values.keys())


class StateSnapshot:
    def __init__(self, values: Mapping[Key, int], versions: Mapping[Key, int]) -> None:
        self._values = values
        self._versions = versions

    def read(self, key: Key) -> VersionedValue:
        return VersionedValue(self._values.get(key, 0), self._versions.get(key, 0))

    def bulk_read(self, keys: Iterable[Key]) -> Dict[Key, VersionedValue]:
        return {k: self.read(k) for k in keys}

