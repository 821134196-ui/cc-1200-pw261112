"""正确性测试：失效精确性、快照一致性（不拼接）、重划语义、回放确定性。"""
import unittest

from sim.cache import ResultCache
from sim.model import Catalog, Table
from sim.planner import Filter, Join, Planner
from sim.runner import run
from sim.workload import skewed_writes_trace


def make_catalog():
    return Catalog(
        [
            Table.uniform("orders", n_parts=10, total_rows=100_000),
            Table.uniform("items", n_parts=10, total_rows=50_000),
        ]
    )


class TestInvalidationGranularity(unittest.TestCase):
    def setUp(self):
        self.catalog = make_catalog()
        self.planner = Planner(self.catalog)
        self.query = Filter("orders", 5000, 6000)  # 远离写入范围

    def _store(self, cache):
        snap = self.catalog.snapshot()
        plan = self.planner.plan(self.query)
        cache.store(self.query, plan, snap, tick=0)
        return plan

    def test_range_survives_disjoint_write(self):
        cache = ResultCache("range")
        self._store(cache)
        self.catalog.tables["orders"].write(0, 1000, 10)  # 不重叠
        snap = self.catalog.snapshot()
        self.assertIsNotNone(cache.lookup(self.query, snap))
        self.assertEqual(cache.invalidations, 0)

    def test_range_invalidated_by_overlapping_write(self):
        cache = ResultCache("range")
        self._store(cache)
        self.catalog.tables["orders"].write(5500, 5600, 10)  # 部分重叠即失效
        snap = self.catalog.snapshot()
        self.assertIsNone(cache.lookup(self.query, snap))
        self.assertEqual(cache.invalidations, 1)

    def test_table_invalidated_by_any_write(self):
        cache = ResultCache("table")
        self._store(cache)
        self.catalog.tables["orders"].write(0, 100, 10)  # 不重叠也失效
        snap = self.catalog.snapshot()
        self.assertIsNone(cache.lookup(self.query, snap))

    def test_table_survives_write_to_other_table(self):
        # 只依赖 orders 的查询不被 items 的写入影响（两种策略都应如此）
        for strategy in ("table", "range"):
            cache = ResultCache(strategy)
            self._store(cache)
            self.catalog.tables["items"].write(0, 100, 10)
            snap = self.catalog.snapshot()
            self.assertIsNotNone(cache.lookup(self.query, snap), strategy)


class TestSnapshotConsistency(unittest.TestCase):
    """读取绑定同一快照：长查询执行期间写入，结果属于开始时的快照，
    之后在新快照下验证必须失败 —— 缓存绝不会交出跨版本拼接的结果。"""

    def test_long_query_result_bound_to_start_snapshot(self):
        catalog = make_catalog()
        planner = Planner(catalog)
        cache = ResultCache("range")
        query = Filter("orders", 2000, 3000)

        # t=0：查询开始，绑定快照 S0
        snap0 = catalog.snapshot()
        plan = planner.plan(query)
        self.assertIsNone(cache.lookup(query, snap0))

        # t=3：执行期间写入命中依赖范围，快照推进到 S3
        catalog.tick = 3
        catalog.tables["orders"].write(2500, 2600, 10)

        # t=10：查询完成，结果按 S0 入缓存
        cache.store(query, plan, snap0, tick=10)
        entry = cache.entries[query]
        self.assertEqual(entry.snapshot_tick, 0)

        # t=11：同一查询绑定新快照 S11，验证必须失败（条目属于 S0）
        catalog.tick = 11
        snap11 = catalog.snapshot()
        self.assertIsNone(cache.lookup(query, snap11))
        self.assertEqual(cache.invalidations, 1)

    def test_no_stitching_across_versions(self):
        # 条目依赖范围 [2000,3000)：S0 存入后，[2500,2600) 被写入。
        # 新快照下范围其余部分版本未变，但整体验证必须失败 ——
        # 不允许"未变部分用旧结果、变化部分用新数据"拼出结果。
        catalog = make_catalog()
        planner = Planner(catalog)
        cache = ResultCache("range")
        query = Filter("orders", 2000, 3000)

        snap0 = catalog.snapshot()
        cache.store(query, planner.plan(query), snap0, tick=0)
        catalog.tables["orders"].write(2500, 2600, 10)

        self.assertIsNone(cache.lookup(query, catalog.snapshot()))

    def test_hit_requires_all_deps_consistent_in_one_snapshot(self):
        # join 的一侧被写 → 整体失效，即使另一侧未变
        catalog = make_catalog()
        planner = Planner(catalog)
        cache = ResultCache("range")
        query = Join(Filter("orders", 1000, 2000), Filter("items", 3000, 4000))

        snap0 = catalog.snapshot()
        cache.store(query, planner.plan(query), snap0, tick=0)
        catalog.tables["items"].write(3500, 3600, 10)
        self.assertIsNone(cache.lookup(query, catalog.snapshot()))

    def test_hit_when_deps_unchanged_despite_newer_snapshot(self):
        # 快照更新了（别处有写入），但本查询依赖未变 → 命中合法：
        # 结果等价于在新快照下重算，不违反一致性。
        catalog = make_catalog()
        planner = Planner(catalog)
        cache = ResultCache("range")
        query = Filter("orders", 5000, 6000)

        snap0 = catalog.snapshot()
        cache.store(query, planner.plan(query), snap0, tick=0)
        catalog.tick = 5
        catalog.tables["orders"].write(0, 500, 10)  # 不重叠
        self.assertIsNotNone(cache.lookup(query, catalog.snapshot()))


class TestRepartition(unittest.TestCase):
    def test_pure_repartition_keeps_range_entries(self):
        catalog = make_catalog()
        planner = Planner(catalog)
        query = Filter("orders", 1000, 9000)  # 跨多个分区
        cache = ResultCache("range")
        cache.store(query, planner.plan(query), catalog.snapshot(), tick=0)

        # 纯重划：边界全变，数据不动
        orders = catalog.tables["orders"]
        orders.repartition([0, 1234, 5678, 8901, 10000])
        self.assertIsNotNone(cache.lookup(query, catalog.snapshot()))

    def test_pure_repartition_kills_table_entries(self):
        catalog = make_catalog()
        planner = Planner(catalog)
        query = Filter("orders", 1000, 2000)
        cache = ResultCache("table")
        cache.store(query, planner.plan(query), catalog.snapshot(), tick=0)

        catalog.tables["orders"].repartition([0, 3333, 6666, 10000])
        self.assertIsNone(cache.lookup(query, catalog.snapshot()))

    def test_repartition_with_rewrite_invalidates_only_rewritten(self):
        catalog = make_catalog()
        planner = Planner(catalog)
        cache = ResultCache("range")
        q_hit = Filter("orders", 1000, 2000)  # 不在重写范围内
        q_miss = Filter("orders", 4000, 5000)  # 被重写覆盖
        snap0 = catalog.snapshot()
        cache.store(q_hit, planner.plan(q_hit), snap0, tick=0)
        cache.store(q_miss, planner.plan(q_miss), snap0, tick=0)

        catalog.tables["orders"].repartition(
            [0, 2500, 5000, 7500, 10000], rewrite_ranges=[(4000, 4500)]
        )
        snap1 = catalog.snapshot()
        self.assertIsNotNone(cache.lookup(q_hit, snap1))
        self.assertIsNone(cache.lookup(q_miss, snap1))


class TestFingerprint(unittest.TestCase):
    def test_fingerprint_tracks_partial_overlap(self):
        t = Table.uniform("orders", n_parts=10, total_rows=1000)
        fp0 = t.version_map.fingerprint(0, 10000)
        t.write(500, 600, 1)  # 小范围写入
        fp1 = t.version_map.fingerprint(0, 10000)
        self.assertNotEqual(fp0, fp1)
        # 未触及的范围指纹不变
        self.assertEqual(
            t.version_map.fingerprint(6000, 7000),
            __import__("sim.model", fromlist=["IntervalVersions"])
            .IntervalVersions()
            .fingerprint(6000, 7000),
        )

    def test_fingerprint_stable_across_repartition(self):
        t = Table.uniform("orders", n_parts=10, total_rows=1000)
        t.write(100, 200, 1)
        fp = t.version_map.fingerprint(0, 10000)
        t.repartition([0, 1, 5000, 9999, 10000])  # 边界剧变
        self.assertEqual(fp, t.version_map.fingerprint(0, 10000))


class TestReplayDeterminism(unittest.TestCase):
    def test_same_trace_same_metrics(self):
        from sim.model import Catalog, Table

        def fresh():
            return Catalog(
                [Table.uniform("orders", 40, 1_000_000), Table.uniform("items", 32, 600_000)]
            )

        trace = skewed_writes_trace(seed=7)
        for strategy in ("table", "range"):
            m1 = run(trace, fresh(), strategy)
            m2 = run(trace, fresh(), strategy)
            self.assertEqual((m1.hits, m1.misses, m1.recomputed_rows),
                             (m2.hits, m2.misses, m2.recomputed_rows))

    def test_range_never_worse_than_table_on_skewed_writes(self):
        from sim.model import Catalog, Table

        def fresh():
            return Catalog(
                [Table.uniform("orders", 40, 1_000_000), Table.uniform("items", 32, 600_000)]
            )

        trace = skewed_writes_trace(seed=7)
        mt = run(trace, fresh(), "table")
        mr = run(trace, fresh(), "range")
        self.assertGreaterEqual(mr.hits, mt.hits)
        self.assertLessEqual(mr.recomputed_rows, mt.recomputed_rows)


if __name__ == "__main__":
    unittest.main()
