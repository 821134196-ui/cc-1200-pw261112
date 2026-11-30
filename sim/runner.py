"""回放引擎：同一 trace 驱动两种失效策略，收集对比指标。

事件循环：
- write / repartition：即时应用到 Catalog（推进版本）。
- query（开始）：绑定当前快照 → 规划 → 查缓存。
  hit：计入节省的扫描行数；miss：计入重算行数，并调度 finish 事件。
- finish（tick + duration）：长查询完成，结果按开始时的快照入缓存。
  期间的写入不影响该条目的版本记录 —— 它属于开始时的快照。
"""
from __future__ import annotations

import heapq
from dataclasses import dataclass, field

from .cache import ResultCache
from .planner import Planner
from .workload import QueryEvt, Repartition, Write


@dataclass
class Metrics:
    hits: int = 0
    misses: int = 0
    recomputed_rows: int = 0  # miss 时的扫描行数总和（重算数据量）
    saved_rows: int = 0  # hit 省下的扫描行数
    invalidations: int = 0  # 验证失败被驱逐的条目数
    stores: int = 0
    peak_entries: int = 0
    peak_index_bytes: int = 0
    index_bytes_samples: list = field(default_factory=list)

    @property
    def queries(self) -> int:
        return self.hits + self.misses

    @property
    def hit_rate(self) -> float:
        return self.hits / self.queries if self.queries else 0.0

    @property
    def avg_index_bytes(self) -> float:
        return (
            sum(self.index_bytes_samples) / len(self.index_bytes_samples)
            if self.index_bytes_samples
            else 0.0
        )

    def sample(self, cache: ResultCache) -> None:
        n = cache.index_bytes()
        self.peak_entries = max(self.peak_entries, len(cache.entries))
        self.peak_index_bytes = max(self.peak_index_bytes, n)
        self.index_bytes_samples.append(n)


def run(trace, catalog, strategy: str) -> Metrics:
    cache = ResultCache(strategy)
    planner = Planner(catalog)
    m = Metrics()

    pq = []  # (tick, seq, kind, payload)
    seq = 0

    def push(tick, kind, payload):
        nonlocal seq
        heapq.heappush(pq, (tick, seq, kind, payload))
        seq += 1

    for tick, ev in trace:
        if isinstance(ev, QueryEvt):
            push(tick, "query", ev)
        elif isinstance(ev, Write):
            push(tick, "write", ev)
        elif isinstance(ev, Repartition):
            push(tick, "repartition", ev)
        else:
            raise TypeError(ev)

    while pq:
        tick, _, kind, ev = heapq.heappop(pq)
        catalog.tick = tick
        if kind == "write":
            catalog.tables[ev.table].write(ev.start, ev.end, ev.rows)
        elif kind == "repartition":
            catalog.tables[ev.table].repartition(ev.bounds, ev.rewrite_ranges)
        elif kind == "query":
            snap = catalog.snapshot()  # 绑定开始时刻的快照
            plan = planner.plan(ev.query)
            if cache.lookup(ev.query, snap) is not None:
                m.hits += 1
                m.saved_rows += plan.scan_rows
            else:
                m.misses += 1
                m.recomputed_rows += plan.scan_rows
                # 长查询：结果在 tick + duration 才产出，快照仍是开始时的
                push(tick + ev.duration, "finish", (ev.query, plan, snap))
        else:  # finish
            query, plan, snap = ev
            cache.store(query, plan, snap, tick)
        m.sample(cache)

    m.invalidations = cache.invalidations
    m.stores = cache.stores
    return m
