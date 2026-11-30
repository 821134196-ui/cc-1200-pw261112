"""结果缓存：按表失效 vs 按范围失效，惰性验证。

两种策略共享同一骨架，差别只在验证粒度：
- table：条目记录涉及的每张表的 table_version；表有任何写入/重划即失效。
- range：条目记录每个依赖范围的版本指纹 ((start,end,version),...)；
  只有依赖范围内数据变化才失效。重划不改数据 → 指纹不变 → 条目存活。

快照一致性：条目在单一快照下整体计算、整体记录、整体验证。
命中条件 = 当前快照下所有依赖的版本与条目记录一致，因此命中结果
等价于在当前快照下重算，绝不会把不同版本的依赖拼进同一份结果。
验证失败即驱逐（惰性失效），索引空间只统计存活条目。
"""
from __future__ import annotations

from dataclasses import dataclass

# 索引空间成本模型（字节）
TABLE_DEP_BYTES = 16  # (表引用, 版本号)
RANGE_DEP_BASE_BYTES = 24  # (表引用, start, end)
RANGE_SEG_BYTES = 16  # 指纹每段 (end, version)


@dataclass
class Entry:
    validation: tuple  # table: ((table, version),...) / range: ((table, s, e, fp),...)
    result_rows: int
    scan_rows: int  # 若 miss 需要付出的重算代价（用于统计节省量）
    snapshot_tick: int  # 计算该结果时绑定的快照
    born_tick: int

    def descriptor_bytes(self, strategy: str) -> int:
        if strategy == "table":
            return len(self.validation) * TABLE_DEP_BYTES
        return sum(
            RANGE_DEP_BASE_BYTES + RANGE_SEG_BYTES * len(fp)
            for (_, _, _, fp) in self.validation
        )


class ResultCache:
    def __init__(self, strategy: str):
        assert strategy in ("table", "range")
        self.strategy = strategy
        self.entries = {}  # query -> Entry（每查询键保留最新一条）
        self.invalidations = 0
        self.stores = 0

    def _make_validation(self, plan, snapshot) -> tuple:
        if self.strategy == "table":
            tables = sorted({d[0] for d in plan.deps})
            return tuple((t, snapshot.table_version(t)) for t in tables)
        return tuple(
            (t, s, e, snapshot.fingerprint(t, s, e)) for (t, s, e) in plan.deps
        )

    def _valid(self, entry: Entry, snapshot) -> bool:
        if self.strategy == "table":
            return all(
                snapshot.table_version(t) == v for (t, v) in entry.validation
            )
        return all(
            snapshot.fingerprint(t, s, e) == fp
            for (t, s, e, fp) in entry.validation
        )

    def lookup(self, query, snapshot):
        """命中返回 Entry；未命中/失效返回 None（失效条目顺带驱逐）。"""
        e = self.entries.get(query)
        if e is None:
            return None
        if self._valid(e, snapshot):
            return e
        del self.entries[query]
        self.invalidations += 1
        return None

    def store(self, query, plan, snapshot, tick: int) -> None:
        self.entries[query] = Entry(
            validation=self._make_validation(plan, snapshot),
            result_rows=plan.result_rows,
            scan_rows=plan.scan_rows,
            snapshot_tick=snapshot.tick,
            born_tick=tick,
        )
        self.stores += 1

    def index_bytes(self) -> int:
        return sum(e.descriptor_bytes(self.strategy) for e in self.entries.values())
