"""确定性 trace 生成：偏斜写入 / 长查询 / 周期重划。

查询从有限模板池抽取（真实负载中查询是参数化模板反复执行，
缓存才有意义）；写入 80% 落在热点范围 [0, HOT_END)。
"""
from __future__ import annotations

import random
from dataclasses import dataclass

from .model import KEYSPACE
from .planner import Filter, Join

HOT_END = 2_000  # 热点范围 [0, 2000)：20% 键空间承受 80% 写入


@dataclass(frozen=True)
class Write:
    table: str
    start: int
    end: int
    rows: int


@dataclass(frozen=True)
class QueryEvt:
    query: object
    duration: int  # 执行占用 tick 数（长查询 > 1）


@dataclass(frozen=True)
class Repartition:
    table: str
    bounds: tuple
    rewrite_ranges: tuple  # 重划时被重写的范围 ((s, e), ...)


def _query_pool(rng: random.Random, n_filters: int, n_joins: int):
    """固定的查询模板池：范围覆盖整个键空间（含热点内外）。"""
    pool = []
    for _ in range(n_filters):
        s = rng.randint(0, KEYSPACE - 500)
        pool.append(Filter("orders", s, s + 500))
    for _ in range(n_joins):
        s1 = rng.randint(0, KEYSPACE - 800)
        s2 = rng.randint(0, KEYSPACE - 800)
        pool.append(Join(Filter("orders", s1, s1 + 800), Filter("items", s2, s2 + 800)))
    return pool


def _skewed_write(rng: random.Random) -> Write:
    if rng.random() < 0.8:
        s = rng.randint(0, HOT_END - 100)  # 热点内
    else:
        s = rng.randint(0, KEYSPACE - 100)  # 均匀
    return Write("orders", s, s + 100, rng.randint(10, 50))


def skewed_writes_trace(seed: int, ticks: int = 600):
    """场景 A：偏斜写入 + 均匀查询。热点外的缓存条目是否存活是分界线。"""
    rng = random.Random(seed)
    pool = _query_pool(rng, n_filters=30, n_joins=10)
    events = []
    for t in range(ticks):
        for _ in range(rng.randint(0, 2)):
            events.append((t, _skewed_write(rng)))
        if t % 2 == 0:
            events.append((t, QueryEvt(rng.choice(pool), duration=1)))
    return events


def long_queries_trace(seed: int, ticks: int = 400):
    """场景 B：长查询（5~20 tick）与持续写入并发。

    查询绑定开始时刻的快照，完成时结果才入缓存；期间的写入
    不影响该条目的版本记录（它属于开始时的快照）。
    """
    rng = random.Random(seed)
    pool = _query_pool(rng, n_filters=20, n_joins=8)
    events = []
    for t in range(ticks):
        if rng.random() < 0.7:
            events.append((t, _skewed_write(rng)))
        if t % 4 == 0:
            events.append((t, QueryEvt(rng.choice(pool), duration=rng.randint(5, 20))))
    return events


def repartition_trace(seed: int, ticks: int = 600, every: int = 150, rewrite_frac: float = 0.1):
    """场景 C：周期性重划 orders 表，伴随少量数据重写。

    重划只改分区边界（元数据），rewrite_frac 比例的键空间被重写（数据变更）。
    """
    rng = random.Random(seed)
    pool = _query_pool(rng, n_filters=30, n_joins=10)
    events = []
    for t in range(ticks):
        if rng.random() < 0.3:
            events.append((t, _skewed_write(rng)))
        if t % 2 == 0:
            events.append((t, QueryEvt(rng.choice(pool), duration=1)))
        if t > 0 and t % every == 0:
            n_parts = rng.choice([16, 24, 48])
            cuts = sorted(rng.sample(range(100, KEYSPACE, 100), n_parts - 1))
            bounds = tuple([0] + cuts + [KEYSPACE])
            rewrites = []
            for _ in range(max(1, int(rewrite_frac * 10))):
                s = rng.randint(0, KEYSPACE - 1000)
                rewrites.append((s, s + 1000))
            events.append((t, Repartition("orders", bounds, tuple(rewrites))))
    return events
