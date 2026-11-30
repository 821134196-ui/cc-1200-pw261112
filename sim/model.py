"""核心数据模型：键空间、区间版本映射、表、快照。

一致性约定：
- 每次写入/重划推进表的 table_version，并把写入范围的区间版本 +1。
- 快照是某一 tick 全部表版本状态的不可变视图；查询绑定一个快照，
  其所有依赖都按该快照验证，结果等价于在该快照下一次性重算。
- 区间版本映射只随"数据变化"推进；重划（仅改分区边界）不动它，
  这是"按范围失效"在重划场景下能存活的关键。
"""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass

KEYSPACE = 10_000  # 所有表共享的键空间 [0, KEYSPACE)


def ranges_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    return a_start < b_end and b_start < a_end


def _fingerprint(starts, ends, versions, start: int, end: int):
    """覆盖 [start, end) 的 (start, end, version) 段元组，裁剪到范围边界。"""
    segs = []
    i = bisect_right(starts, start) - 1
    while i < len(starts) and starts[i] < end:
        s = max(starts[i], start)
        e = min(ends[i], end)
        if s < e:
            segs.append((s, e, versions[i]))
        i += 1
    return tuple(segs)


class IntervalVersions:
    """[0, KEYSPACE) 上的分段版本映射：写入按范围 bump 版本。"""

    __slots__ = ("starts", "ends", "versions")

    def __init__(self, starts=None, ends=None, versions=None):
        self.starts = list(starts) if starts is not None else [0]
        self.ends = list(ends) if ends is not None else [KEYSPACE]
        self.versions = list(versions) if versions is not None else [0]

    def fingerprint(self, start: int, end: int):
        return _fingerprint(self.starts, self.ends, self.versions, start, end)

    def _split(self, pos: int) -> None:
        """在 pos 处切分段（pos 已在边界或越界则不动）。"""
        if pos <= 0 or pos >= KEYSPACE:
            return
        i = bisect_right(self.starts, pos) - 1
        if self.starts[i] == pos:
            return
        self.starts.insert(i + 1, pos)
        self.ends.insert(i + 1, self.ends[i])
        self.ends[i] = pos
        self.versions.insert(i + 1, self.versions[i])

    def bump(self, start: int, end: int) -> None:
        self._split(start)
        self._split(end)
        i = bisect_right(self.starts, start) - 1
        while i < len(self.starts) and self.starts[i] < end:
            self.versions[i] += 1
            i += 1
        self._merge()

    def _merge(self) -> None:
        """合并相邻同版本段，控制段数膨胀。"""
        s, e, v = [self.starts[0]], [self.ends[0]], [self.versions[0]]
        for i in range(1, len(self.starts)):
            if self.versions[i] == v[-1] and self.starts[i] == e[-1]:
                e[-1] = self.ends[i]
            else:
                s.append(self.starts[i])
                e.append(self.ends[i])
                v.append(self.versions[i])
        self.starts, self.ends, self.versions = s, e, v

    def as_tuple(self):
        return (tuple(self.starts), tuple(self.ends), tuple(self.versions))


class Table:
    """一张表：分区边界 + 每分区行数 + 数据版本映射。"""

    def __init__(self, name: str, bounds, part_rows):
        assert len(bounds) >= 2 and bounds[0] == 0 and bounds[-1] == KEYSPACE
        assert len(part_rows) == len(bounds) - 1
        self.name = name
        self.bounds = list(bounds)
        self.part_rows = list(part_rows)
        self.version_map = IntervalVersions()
        self.table_version = 0  # 任何写入/重划都推进，供"按表失效"使用

    @classmethod
    def uniform(cls, name: str, n_parts: int, total_rows: int) -> "Table":
        step = KEYSPACE // n_parts
        bounds = [i * step for i in range(n_parts)] + [KEYSPACE]
        base = total_rows // n_parts
        return cls(name, bounds, [base] * n_parts)

    def partitions_overlapping(self, start: int, end: int):
        return [
            i
            for i in range(len(self.part_rows))
            if ranges_overlap(self.bounds[i], self.bounds[i + 1], start, end)
        ]

    def rows_in_range(self, start: int, end: int) -> int:
        """分区裁剪后的扫描行数：与范围相交的分区整分区计入。"""
        return sum(self.part_rows[i] for i in self.partitions_overlapping(start, end))

    def write(self, start: int, end: int, rows: int) -> None:
        parts = self.partitions_overlapping(start, end)
        if not parts:
            return
        share = rows // len(parts)
        for i in parts:
            self.part_rows[i] += share
        self.version_map.bump(start, end)
        self.table_version += 1

    def repartition(self, new_bounds, rewrite_ranges=()) -> None:
        """重划：替换分区边界，行数按重叠比例迁移。

        数据本身未变 → version_map 不动；仅 rewrite_ranges 中被重写的
        范围 bump 版本（模拟重划伴随的数据搬迁/重写）。
        """
        new_rows = []
        for i in range(len(new_bounds) - 1):
            s, e = new_bounds[i], new_bounds[i + 1]
            total = 0
            for j in range(len(self.part_rows)):
                os_, oe = self.bounds[j], self.bounds[j + 1]
                ov = min(e, oe) - max(s, os_)
                if ov > 0:
                    total += self.part_rows[j] * ov // (oe - os_)
            new_rows.append(total)
        self.bounds = list(new_bounds)
        self.part_rows = new_rows
        for s, e in rewrite_ranges:
            self.version_map.bump(s, e)
        self.table_version += 1

    def snapshot_map(self):
        return self.version_map.as_tuple()


@dataclass(frozen=True)
class Snapshot:
    """某一 tick 的不可变全局视图。查询必须绑定唯一快照。"""

    tick: int
    table_versions: tuple  # ((name, version), ...) 按名字排序
    maps: tuple  # ((name, (starts, ends, versions)), ...) 按名字排序

    def table_version(self, name: str) -> int:
        for n, v in self.table_versions:
            if n == name:
                return v
        raise KeyError(name)

    def fingerprint(self, name: str, start: int, end: int):
        for n, m in self.maps:
            if n == name:
                return _fingerprint(m[0], m[1], m[2], start, end)
        raise KeyError(name)


class Catalog:
    """数据库：若干表 + 当前 tick。"""

    def __init__(self, tables):
        self.tables = {t.name: t for t in tables}
        self.tick = 0

    def snapshot(self) -> Snapshot:
        names = sorted(self.tables)
        return Snapshot(
            tick=self.tick,
            table_versions=tuple((n, self.tables[n].table_version) for n in names),
            maps=tuple((n, self.tables[n].snapshot_map()) for n in names),
        )
