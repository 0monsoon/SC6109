from __future__ import annotations

import argparse
import csv
import os
from dataclasses import asdict
from typing import Iterable, List, Sequence

from .scheduler import run_optimistic_parallel, run_sequential, run_static_parallel
from .workloads import make_workload


def _parse_threads(s: str) -> List[int]:
    parts = [p.strip() for p in s.split(",") if p.strip()]
    return [int(p) for p in parts]


def _ensure_out_dir(path: str | None) -> None:
    if not path:
        return
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)


def _print_stats(stats) -> None:
    extra = []
    if stats.batches is not None:
        extra.append(f"batches={stats.batches}")
    if stats.rounds is not None:
        extra.append(f"rounds={stats.rounds}")
    if stats.reexec_txs is not None:
        extra.append(f"reexec={stats.reexec_txs}")
    extra_s = (" " + " ".join(extra)) if extra else ""
    print(
        f"{stats.mode:18s} threads={stats.threads:<3d} "
        f"time={stats.wall_time_s:.4f}s tps={stats.throughput_tps:,.0f}{extra_s}"
    )


def run_one(workload: str, wargs: dict, threads_list: Sequence[int], csv_path: str | None) -> None:
    w = make_workload(workload, **wargs)
    print(f"workload={w.name} n={len(w.txs)} cpu_cost={w.cpu_cost}")

    rows = []

    st0 = run_sequential(w.state, w.txs, cpu_cost=w.cpu_cost)
    _print_stats(st0)
    rows.append(asdict(st0))

    for th in threads_list:
        w_static = make_workload(workload, **wargs)
        st1 = run_static_parallel(
            w_static.state, w_static.txs, threads=th, cpu_cost=w_static.cpu_cost
        )
        _print_stats(st1)
        rows.append(asdict(st1))

        w_opt = make_workload(workload, **wargs)
        st2 = run_optimistic_parallel(
            w_opt.state, w_opt.txs, threads=th, cpu_cost=w_opt.cpu_cost, max_rounds=len(w_opt.txs) + 10
        )
        _print_stats(st2)
        rows.append(asdict(st2))

    if csv_path:
        _ensure_out_dir(csv_path)
        with open(csv_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=sorted(rows[0].keys()))
            writer.writeheader()
            for r in rows:
                writer.writerow(r)
        print(f"wrote csv: {csv_path}")


def main(argv: Iterable[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--workload", choices=["transfers", "independent_calls", "hotspot"], required=True)
    p.add_argument("--n", type=int, default=2000)
    p.add_argument("--threads", type=str, default="8", help="comma-separated, e.g. 2,4,8,16")
    p.add_argument("--csv", type=str, default=None)

    p.add_argument("--accounts", type=int, default=500)
    p.add_argument("--contracts", type=int, default=800)
    p.add_argument("--hot-keys", type=int, default=5)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--cpu-cost", type=int, default=None, help="override cpu cost (busy loop factor)")

    args = p.parse_args(list(argv) if argv is not None else None)
    threads_list = _parse_threads(args.threads)

    if args.workload == "transfers":
        wargs = dict(n=args.n, accounts=args.accounts, seed=args.seed)
    elif args.workload == "independent_calls":
        wargs = dict(n=args.n, contracts=args.contracts, seed=args.seed)
    else:
        wargs = dict(n=args.n, hot_keys=args.hot_keys, seed=args.seed)

    if args.cpu_cost is not None:
        wargs["cpu_cost"] = args.cpu_cost

    run_one(args.workload, wargs, threads_list, args.csv)


if __name__ == "__main__":
    main()

