#!/usr/bin/env python3
"""入口：构建 Catalog，对三个场景分别用两种失效策略回放同一 trace 并对比。"""
from sim.model import Catalog, Table
from sim.report import compare
from sim.runner import run
from sim.workload import (
    long_queries_trace,
    repartition_trace,
    skewed_writes_trace,
)


def fresh_catalog() -> Catalog:
    return Catalog(
        [
            Table.uniform("orders", n_parts=40, total_rows=1_000_000),
            Table.uniform("items", n_parts=32, total_rows=600_000),
        ]
    )


SCENARIOS = [
    ("场景 A：偏斜写入（80% 写入落在 20% 键空间）", skewed_writes_trace(seed=7)),
    ("场景 B：长查询（5~20 tick）与持续写入并发", long_queries_trace(seed=11)),
    ("场景 C：周期性重划（每 150 tick，10% 数据重写）", repartition_trace(seed=13)),
]


def main() -> None:
    sections = []
    for title, trace in SCENARIOS:
        table_m = run(trace, fresh_catalog(), "table")
        range_m = run(trace, fresh_catalog(), "range")
        sections.append(compare(title, table_m, range_m))
    print("\n\n".join(sections))


if __name__ == "__main__":
    main()
