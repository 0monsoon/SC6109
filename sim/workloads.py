from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Dict, List

from .state import Key, VersionedState
from .tx import Tx


def k_balance(addr: str) -> Key:
    return (addr, "balance")


def k_storage(addr: str, slot: str) -> Key:
    return (addr, slot)


@dataclass(frozen=True)
class Workload:
    name: str
    state: VersionedState
    txs: List[Tx]
    cpu_cost: int


def workload_transfers(
    *,
    n: int,
    accounts: int,
    seed: int = 1,
    cpu_cost: int = 200,
    initial_balance: int = 1_000_000,
) -> Workload:
    rng = random.Random(seed)
    addrs = [f"A{i}" for i in range(accounts)]
    init: Dict[Key, int] = {k_balance(a): initial_balance for a in addrs}
    state = VersionedState(init)

    txs: List[Tx] = []
    for tx_id in range(n):
        src, dst = rng.sample(addrs, 2)
        amount = rng.randint(1, 100)

        reads = (k_balance(src), k_balance(dst))
        writes = (k_balance(src), k_balance(dst))

        def logic(read, s=src, d=dst, amt=amount):
            sb = read(k_balance(s))
            db = read(k_balance(d))
            if sb < amt:
                return {}
            return {k_balance(s): sb - amt, k_balance(d): db + amt}

        txs.append(Tx(tx_id=tx_id, logic=logic, declared_reads=reads, declared_writes=writes))

    return Workload(name="transfers", state=state, txs=txs, cpu_cost=cpu_cost)


def workload_independent_calls(
    *,
    n: int,
    contracts: int,
    seed: int = 1,
    cpu_cost: int = 400,
) -> Workload:
    random.Random(seed)  # keep deterministic interface even if unused later
    addrs = [f"C{i}" for i in range(contracts)]
    init: Dict[Key, int] = {k_storage(a, "counter"): 0 for a in addrs}
    state = VersionedState(init)

    txs: List[Tx] = []
    for tx_id in range(n):
        c = addrs[tx_id % contracts]  # round-robin controls contention
        reads = (k_storage(c, "counter"),)
        writes = (k_storage(c, "counter"),)

        def logic(read, addr=c):
            x = read(k_storage(addr, "counter"))
            return {k_storage(addr, "counter"): x + 1}

        txs.append(Tx(tx_id=tx_id, logic=logic, declared_reads=reads, declared_writes=writes))

    return Workload(name="independent_calls", state=state, txs=txs, cpu_cost=cpu_cost)


def workload_hotspot(
    *,
    n: int,
    hot_keys: int = 1,
    seed: int = 1,
    cpu_cost: int = 400,
) -> Workload:
    rng = random.Random(seed)
    addr = "HUB"
    keys = [k_storage(addr, f"slot{i}") for i in range(hot_keys)]
    init: Dict[Key, int] = {k: 0 for k in keys}
    state = VersionedState(init)

    txs: List[Tx] = []
    for tx_id in range(n):
        key = rng.choice(keys)
        reads = (key,)
        writes = (key,)

        def logic(read, k=key):
            x = read(k)
            return {k: x + 1}

        txs.append(Tx(tx_id=tx_id, logic=logic, declared_reads=reads, declared_writes=writes))

    return Workload(name="hotspot", state=state, txs=txs, cpu_cost=cpu_cost)


def make_workload(name: str, **kwargs) -> Workload:
    if name == "transfers":
        return workload_transfers(**kwargs)
    if name == "independent_calls":
        return workload_independent_calls(**kwargs)
    if name == "hotspot":
        return workload_hotspot(**kwargs)
    raise ValueError(f"unknown workload: {name}")

