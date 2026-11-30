"""简化查询规划器：分区裁剪 + 代价估算。

查询算子：
- Filter(table, start, end)：按键范围过滤，只依赖相交分区。
- Join(left, right)：两个 Filter 的等值连接，依赖两侧各自裁剪后的分区。

规划输出 Plan：依赖范围集（缓存验证用）+ 扫描行数（重算代价）+ 结果行数。
"""
from __future__ import annotations

from dataclasses import dataclass

SELECTIVITY = 0.1  # 过滤选择性（估算用）


@dataclass(frozen=True)
class Filter:
    table: str
    start: int
    end: int


@dataclass(frozen=True)
class Join:
    left: Filter
    right: Filter


@dataclass(frozen=True)
class Plan:
    query: object
    deps: tuple  # ((table, start, end), ...) 裁剪后的依赖范围
    scan_rows: int  # 需扫描行数 = miss 时的重算代价
    result_rows: int  # 结果大小估计


class Planner:
    def __init__(self, catalog):
        self.catalog = catalog

    def _scan(self, f: Filter) -> int:
        return self.catalog.tables[f.table].rows_in_range(f.start, f.end)

    def plan(self, q) -> Plan:
        if isinstance(q, Filter):
            deps = ((q.table, q.start, q.end),)
            scan = self._scan(q)
            result = max(1, int(scan * SELECTIVITY))
        elif isinstance(q, Join):
            deps = (
                (q.left.table, q.left.start, q.left.end),
                (q.right.table, q.right.start, q.right.end),
            )
            left_rows = self._scan(q.left)
            right_rows = self._scan(q.right)
            scan = left_rows + right_rows
            result = max(1, min(left_rows, right_rows) // 10)
        else:
            raise TypeError(f"unknown query: {q!r}")
        return Plan(q, deps, scan, result)
