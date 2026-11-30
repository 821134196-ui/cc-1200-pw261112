"""对比报告：两种失效策略并排输出。"""

from .runner import Metrics

_COLUMNS = [
    ("命中率", lambda m: f"{m.hit_rate:6.1%}"),
    ("命中/总数", lambda m: f"{m.hits}/{m.queries}"),
    ("重算行数", lambda m: f"{m.recomputed_rows:,}"),
    ("节省扫描行数", lambda m: f"{m.saved_rows:,}"),
    ("失效条目", lambda m: f"{m.invalidations}"),
    ("峰值条目", lambda m: f"{m.peak_entries}"),
    ("峰值索引B", lambda m: f"{m.peak_index_bytes:,}"),
    ("平均索引B", lambda m: f"{m.avg_index_bytes:,.0f}"),
]


def compare(title: str, table_m: Metrics, range_m: Metrics) -> str:
    lines = [f"### {title}", ""]
    header = "| 指标 | 按表失效 | 按范围失效 |"
    lines.append(header)
    lines.append("|" + "---|" * 3)
    for name, fmt in _COLUMNS:
        lines.append(f"| {name} | {fmt(table_m)} | {fmt(range_m)} |")
    # 重算量对比结论
    if table_m.recomputed_rows:
        ratio = range_m.recomputed_rows / table_m.recomputed_rows
        lines.append("")
        lines.append(
            f"按范围失效的重算量是按表失效的 **{ratio:.1%}**"
            f"（少重算 {table_m.recomputed_rows - range_m.recomputed_rows:,} 行）"
        )
    return "\n".join(lines)
