from __future__ import annotations

import math
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Dict, List, Mapping, Sequence

from .state import VersionedState
from .tx import Tx, TxResult, execute_on_snapshot


def conflict(tx_a: Tx, tx_b: Tx) -> bool:
    """
    Declared conflict rule (static):
    - write/write conflict on same key
    - write/read conflict on same key
    Reads of same key are allowed in parallel.
    """
    wa = set(tx_a.declared_writes)
    wb = set(tx_b.declared_writes)
    if wa & wb:
        return True
    ra = set(tx_a.declared_reads)
    rb = set(tx_b.declared_reads)
    if wa & rb:
        return True
    if wb & ra:
        return True
    return False


def greedy_nonconflicting_batches(txs: Sequence[Tx]) -> List[List[Tx]]:
    """Greedy batcher: each batch has pairwise non-conflicting txs."""
    batches: List[List[Tx]] = []
    for tx in txs:
        placed = False
        for b in batches:
            if all(not conflict(tx, other) for other in b):
                b.append(tx)
                placed = True
                break
        if not placed:
            batches.append([tx])
    return batches


@dataclass
class ExecStats:
    mode: str
    n_txs: int
    threads: int
    wall_time_s: float
    throughput_tps: float
    batches: int | None = None
    rounds: int | None = None
    reexec_txs: int | None = None


def run_sequential(state: VersionedState, txs: Sequence[Tx], cpu_cost: int = 0) -> ExecStats:
    t0 = time.perf_counter()
    for tx in txs:
        res = execute_on_snapshot(tx, state.snapshot(), cpu_cost=cpu_cost)
        state.apply_writes(res.writes)
    dt = time.perf_counter() - t0
    return ExecStats(
        mode="sequential",
        n_txs=len(txs),
        threads=1,
        wall_time_s=dt,
        throughput_tps=(len(txs) / dt) if dt > 0 else math.inf,
    )


def run_static_parallel(
    state: VersionedState,
    txs: Sequence[Tx],
    threads: int,
    cpu_cost: int = 0,
) -> ExecStats:
    """
    Static parallelism: batch by declared non-conflicts; execute each batch in parallel;
    commit deterministically (tx_id order).
    """
    batches = greedy_nonconflicting_batches(txs)
    t0 = time.perf_counter()
    for batch in batches:
        snap = state.snapshot()
        with ThreadPoolExecutor(max_workers=threads) as ex:
            futures = [ex.submit(execute_on_snapshot, tx, snap, cpu_cost) for tx in batch]
            results = [f.result() for f in futures]
        for res in sorted(results, key=lambda r: r.tx_id):
            state.apply_writes(res.writes)
    dt = time.perf_counter() - t0
    return ExecStats(
        mode="static_parallel",
        n_txs=len(txs),
        threads=threads,
        wall_time_s=dt,
        throughput_tps=(len(txs) / dt) if dt > 0 else math.inf,
        batches=len(batches),
    )


def _validate_reads(state: VersionedState, res: TxResult) -> bool:
    for key, rr in res.read_set.items.items():
        if state.get(key).version != rr.version:
            return False
    return True


def run_optimistic_parallel(
    state: VersionedState,
    txs: Sequence[Tx],
    threads: int,
    cpu_cost: int = 0,
    max_rounds: int | None = None,
) -> ExecStats:
    """
    Optimistic parallelism (Block-STM-like prototype):
    - execute all pending txs on the same snapshot in parallel
    - commit in deterministic order; failed validation txs are retried (rollback)
    """
    pending: List[Tx] = list(txs)
    rounds = 0
    reexec = 0
    if max_rounds is None:
        # In worst-case contention, the algorithm may commit ~1 tx per round.
        # Make the default safe for such cases while still bounding runaway behavior.
        max_rounds = len(txs) + 10

    t0 = time.perf_counter()
    while pending:
        rounds += 1
        if rounds > max_rounds:
            raise RuntimeError(f"optimistic execution exceeded max_rounds={max_rounds}")

        snap = state.snapshot()
        with ThreadPoolExecutor(max_workers=threads) as ex:
            futures = [ex.submit(execute_on_snapshot, tx, snap, cpu_cost) for tx in pending]
            results = [f.result() for f in futures]
        res_by_id: Dict[int, TxResult] = {r.tx_id: r for r in results}

        next_pending: List[Tx] = []
        for tx in sorted(pending, key=lambda t: t.tx_id):
            res = res_by_id[tx.tx_id]
            if _validate_reads(state, res):
                state.apply_writes(res.writes)
            else:
                next_pending.append(tx)
        reexec += len(next_pending)
        pending = next_pending

    dt = time.perf_counter() - t0
    return ExecStats(
        mode="optimistic_parallel",
        n_txs=len(txs),
        threads=threads,
        wall_time_s=dt,
        throughput_tps=(len(txs) / dt) if dt > 0 else math.inf,
        rounds=rounds,
        reexec_txs=reexec,
    )

