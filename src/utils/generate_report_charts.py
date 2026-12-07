# -*- coding: utf-8 -*-
"""
Script Sinh Bộ Biểu đồ Chuẩn Báo cáo & Slide (300 DPI PNG)
-----------------------------------------------------------
Đọc trực tiếp các tệp số liệu thực nghiệm đã kiểm chứng (P0, P1, Streaming, Scalability)
và xuất 7 biểu đồ học thuật sắc nét tại thư mục `docs/charts/`.
Không chỉnh sửa bất kỳ code hay dữ liệu cũ nào.

Cách chạy:
  python src/utils/generate_report_charts.py
"""

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
OUT_DIR = PROJECT_ROOT / "docs" / "charts"

# Bảng màu học thuật dễ đọc (chuẩn bài báo / slide bảo vệ)
NAVY = "#1F3A5F"
TEAL = "#2A9D8F"
CORAL = "#E76F51"
AMBER = "#E9A03B"
SLATE = "#64748B"
PURPLE = "#6D597A"

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.9,
        "grid.color": "#E2E8F0",
        "grid.linestyle": "--",
        "grid.linewidth": 0.7,
        "figure.facecolor": "white",
        "axes.facecolor": "#FAFCFF",
    }
)


def load_json(path: Path) -> dict | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def save_fig(fig, filename: str) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = OUT_DIR / filename
    fig.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"[✓] Đã xuất biểu đồ: {out_path.relative_to(PROJECT_ROOT)}")


def chart_01_fair_benchmark_25m() -> None:
    d = load_json(DATA_DIR / "benchmark_fair_results.json")
    if not d:
        return

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), gridspec_kw={"width_ratios": [1, 1.55]})
    fig.suptitle(
        "Thực nghiệm Công bằng CSV vs Parquet Snappy trên 25.000.095 dòng (MovieLens 25M)",
        fontsize=13.5,
        fontweight="bold",
        color=NAVY,
        y=1.02,
    )

    # Panel A: Storage Footprint
    st = d["storage"]
    labels_s = ["CSV gốc\n(Row-oriented)", "Parquet Snappy\n(Columnar + Partition)"]
    vals_s = [st["csv_size_mb"], st["parquet_data_size_mb"]]
    bars = ax1.bar(labels_s, vals_s, color=[CORAL, TEAL], width=0.52, edgecolor="white", linewidth=1.2)
    ax1.set_title("Dung lượng Lưu trữ (MB)")
    ax1.set_ylabel("Dung lượng (MB)")
    ax1.set_ylim(0, max(vals_s) * 1.22)
    ax1.grid(axis="y")
    ax1.set_axisbelow(True)
    for bar, val in zip(bars, vals_s):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 14, f"{val:.2f} MB", ha="center", fontweight="bold", color=NAVY)
    ax1.annotate(
        f"Tiết kiệm {st['saved_percentage']:.2f}%\n(Nén {st['compression_ratio']:.2f}x)",
        xy=(1, st["parquet_data_size_mb"]),
        xytext=(0.55, st["csv_size_mb"] * 0.72),
        arrowprops={"arrowstyle": "->", "color": TEAL, "lw": 1.6},
        fontsize=10,
        fontweight="bold",
        color=TEAL,
        bbox={"boxstyle": "round,pad=0.35", "fc": "#ECFDF5", "ec": TEAL, "lw": 1},
    )

    # Panel B: Query Latency (Median 3 runs)
    queries = [
        ("Q1: Full Scan\n& Count", d["query_count"]),
        ("Q2: GroupBy\n(Column Pruning)", d["query_aggregation"]),
        ("Q3: Filter >= 4.5\n(Pushdown)", d["query_predicate_pushdown"]),
        ("Q4: Year == 2018\n(Partition Pruning)", d["query_partition_pruning"]),
    ]
    x = np.arange(len(queries))
    w = 0.36
    csv_t = [q[1]["csv_median_sec"] for q in queries]
    pq_t = [q[1]["parquet_median_sec"] for q in queries]
    speedups = [q[1]["speedup_median"] for q in queries]

    b1 = ax2.bar(x - w / 2, csv_t, w, label="CSV (Median 3 lần)", color=CORAL)
    b2 = ax2.bar(x + w / 2, pq_t, w, label="Parquet Snappy (Median 3 lần)", color=TEAL)
    ax2.set_title("Thời gian Truy vấn (giây — thấp hơn tốt hơn)")
    ax2.set_ylabel("Thời gian thực thi (giây)")
    ax2.set_xticks(x)
    ax2.set_xticklabels([q[0] for q in queries])
    ax2.set_ylim(0, max(csv_t) * 1.25)
    ax2.grid(axis="y")
    ax2.set_axisbelow(True)
    ax2.legend(frameon=True, facecolor="white")

    for i, (r1, r2, sp) in enumerate(zip(b1, b2, speedups)):
        ax2.text(r1.get_x() + r1.get_width() / 2, r1.get_height() + 0.18, f"{r1.get_height():.2f}s", ha="center", fontsize=8.5, color="#9A3412")
        ax2.text(r2.get_x() + r2.get_width() / 2, r2.get_height() + 0.18, f"{r2.get_height():.2f}s", ha="center", fontsize=8.5, fontweight="bold", color="#0F766E")
        ax2.text(
            i,
            max(r1.get_height(), r2.get_height()) + 0.95,
            f"Nhanh {sp:.2f}x",
            ha="center",
            fontsize=9,
            fontweight="bold",
            color=NAVY,
            bbox={"boxstyle": "round,pad=0.22", "fc": "#EFF6FF", "ec": "#93C5FD", "lw": 0.8},
        )

    fig.tight_layout()
    save_fig(fig, "01_storage_and_query_benchmark_25m.png")


def chart_02_partition_tuning() -> None:
    d = load_json(DATA_DIR / "p1_partition_benchmark.json")
    if not d:
        return

    rows = d["partition_benchmark"]["results"]
    parts = [r["partitions"] for r in rows]
    q_sec = [r["query_groupby_median_sec"] for r in rows]
    t_sec = [r["als_train_sec"] for r in rows]
    rmses = [r["test_rmse"] for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 4.8))
    fig.suptitle(
        "Thực nghiệm Cấu hình Phân vùng Apache Spark (4, 8, 16, 24 Partitions — 911.285 dòng Silver)",
        fontsize=13,
        fontweight="bold",
        color=NAVY,
        y=1.02,
    )

    # Panel A: ALS Training Time
    colors = [TEAL if p == 4 else (CORAL if p == 24 else NAVY) for p in parts]
    b1 = ax1.bar([str(p) for p in parts], t_sec, color=colors, width=0.52)
    ax1.set_title("Thời gian Huấn luyện Spark ALS (maxIter=10)")
    ax1.set_xlabel("Số phân vùng (partitions / blocks)")
    ax1.set_ylabel("Thời gian huấn luyện (giây)")
    ax1.set_ylim(0, max(t_sec) * 1.2)
    ax1.grid(axis="y")
    ax1.set_axisbelow(True)
    for bar, val, rmse in zip(b1, t_sec, rmses):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val + 1.8,
            f"{val:.2f}s\n(RMSE {rmse:.4f})",
            ha="center",
            fontsize=8.5,
            fontweight="bold",
            color=NAVY,
        )

    # Panel B: SQL GroupBy Query Time
    b2 = ax2.bar([str(p) for p in parts], q_sec, color=[TEAL if p == 4 else SLATE for p in parts], width=0.52)
    ax2.set_title("Thời gian Truy vấn Spark SQL GroupBy (Median 3 lần)")
    ax2.set_xlabel("Số phân vùng (shuffle partitions)")
    ax2.set_ylabel("Thời gian thực thi (giây)")
    ax2.set_ylim(0, max(q_sec) * 1.25)
    ax2.grid(axis="y")
    ax2.set_axisbelow(True)
    for bar, val in zip(b2, q_sec):
        ax2.text(bar.get_x() + bar.get_width() / 2, val + 0.05, f"{val:.3f}s", ha="center", fontweight="bold", color=NAVY)

    fig.tight_layout()
    save_fig(fig, "02_partition_tuning_4_8_16_24.png")


def chart_03_gold_audit() -> None:
    d = load_json(DATA_DIR / "p1_partition_benchmark.json")
    if not d or not d.get("gold_optimization", {}).get("old_gold_audit"):
        return

    old_g = d["gold_optimization"]["old_gold_audit"]
    new_g = d["gold_optimization"]["new_gold_p1"]

    fig, ax = plt.subplots(figsize=(8.2, 4.6))
    labels = ["Tầng Gold cũ\n(recommendForAllUsers thuần)", "Tầng Gold P1 tối ưu\n(left_anti + broadcast + cache)"]
    unseen_pct = [100.0 - old_g["already_seen_rate_pct"], 100.0 - new_g["already_seen_rate_pct"]]
    seen_pct = [old_g["already_seen_rate_pct"], new_g["already_seen_rate_pct"]]

    ax.bar(labels, unseen_pct, color=TEAL, width=0.45, label="Phim mới chưa xem (Hợp lệ)")
    ax.bar(labels, seen_pct, bottom=unseen_pct, color=CORAL, width=0.45, label="Phim đã xem bị rò rỉ (Không hợp lệ)")
    ax.set_title("Kiểm toán Chất lượng Tầng Gold Top-10 (5.000 Users = 50.000 lượt gợi ý)", color=NAVY)
    ax.set_ylabel("Tỷ lệ (%)")
    ax.set_ylim(0, 114)
    ax.grid(axis="y")
    ax.set_axisbelow(True)
    ax.legend(loc="upper center", ncol=2, frameon=True, facecolor="white")

    ax.text(0, unseen_pct[0] / 2, f"{unseen_pct[0]:.2f}%\n({old_g['total_recommendation_rows'] - old_g['already_seen_movie_rows']:,} dòng)", ha="center", va="center", color="white", fontweight="bold")
    ax.text(0, unseen_pct[0] + seen_pct[0] / 2, f"Rò rỉ {seen_pct[0]:.2f}% ({old_g['already_seen_movie_rows']:,})", ha="center", va="center", color="white", fontweight="bold", fontsize=9)
    ax.text(1, 50, f"100.00% Phim mới\n(0 dòng trùng đã xem\n5.000/5.000 users đủ Top-10)", ha="center", va="center", color="white", fontweight="bold")

    fig.tight_layout()
    save_fig(fig, "03_gold_audit_seen_leakage.png")


def chart_04_paramgrid_heatmap() -> None:
    d = load_json(DATA_DIR / "p1_model_evaluation_results.json")
    if not d:
        return

    pg = d["param_grid_search"]
    ranks = sorted(pg["ranks_tested"])
    regs = sorted(pg["reg_params_tested"])
    grid = np.zeros((len(regs), len(ranks)))
    for item in pg["validation_results"]:
        r_i = regs.index(item["reg_param"])
        k_i = ranks.index(item["rank"])
        grid[r_i, k_i] = item["validation_rmse"]

    fig, ax = plt.subplots(figsize=(7.6, 5.0))
    im = ax.imshow(grid, cmap="YlGnBu_r", aspect="auto", vmin=0.80, vmax=1.35)
    cbar = fig.colorbar(im, ax=ax)
    cbar.set_label("Validation RMSE (thấp hơn tốt hơn)")

    ax.set_xticks(range(len(ranks)))
    ax.set_xticklabels([f"rank = {r}" for r in ranks], fontweight="bold")
    ax.set_yticks(range(len(regs)))
    ax.set_yticklabels([f"λ = {r}" for r in regs], fontweight="bold")
    ax.set_title("Kết quả Dò tìm Siêu tham số Spark ALS (ParamGridBuilder — 9 cấu hình)", color=NAVY, pad=12)

    best_r = pg["best_params"]["rank"]
    best_l = pg["best_params"]["reg_param"]
    for i, reg in enumerate(regs):
        for j, rk in enumerate(ranks):
            val = grid[i, j]
            tag = ""
            if rk == best_r and reg == best_l:
                tag = "\n★ TỐI ƯU"
            elif reg == 0.01:
                tag = "\n(Overfit)"
            elif reg == 1.0:
                tag = "\n(Underfit)"
            txt_color = "white" if val > 1.05 else NAVY
            ax.text(j, i, f"{val:.4f}{tag}", ha="center", va="center", color=txt_color, fontweight="bold", fontsize=9.5)

    fig.tight_layout()
    save_fig(fig, "04_paramgrid_heatmap_als.png")


def chart_05_model_comparison() -> None:
    d = load_json(DATA_DIR / "p1_model_evaluation_results.json")
    if not d:
        return

    m = d["models"]
    order = [
        ("SVD Gốc\n(Zero-imputed)", m["sklearn_svd_raw"]),
        ("SVD Công bằng\n(Mean-Centered)", m["sklearn_svd_mean_centered"]),
        ("Spark ALS\n(Mặc định r=20)", m["spark_als_default"]),
        ("Spark ALS\n(Tối ưu r=50)", m["spark_als_tuned"]),
    ]
    labels = [x[0] for x in order]
    rmses = [x[1]["test_rmse"] for x in order]
    p10 = [x[1]["precision_at_10"] for x in order]
    r10 = [x[1]["recall_at_10"] for x in order]
    n10 = [x[1]["ndcg_at_10"] for x in order]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2))
    fig.suptitle(
        "Đối sánh 4 Mô hình trên Tập Test 20% Độc lập (6.583 Users — RMSE & Top-10 Ranking)",
        fontsize=13,
        fontweight="bold",
        color=NAVY,
        y=1.02,
    )

    # Panel A: Test RMSE
    bars = ax1.bar(labels, rmses, color=[CORAL, AMBER, NAVY, TEAL], width=0.54)
    ax1.set_title("Sai số Dự đoán Điểm số — Test RMSE (↓ thấp hơn tốt hơn)")
    ax1.set_ylabel("Test RMSE")
    ax1.set_ylim(0, max(rmses) * 1.18)
    ax1.grid(axis="y")
    ax1.set_axisbelow(True)
    for bar, val in zip(bars, rmses):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 0.06, f"{val:.4f}", ha="center", fontweight="bold", color=NAVY)

    # Panel B: Ranking Metrics @10
    x = np.arange(len(labels))
    w = 0.25
    b1 = ax2.bar(x - w, p10, w, label="Precision@10", color=NAVY)
    b2 = ax2.bar(x, r10, w, label="Recall@10", color=TEAL)
    b3 = ax2.bar(x + w, n10, w, label="NDCG@10", color=AMBER)
    ax2.set_title("Chất lượng Xếp hạng Top-10 (↑ cao hơn tốt hơn, ngưỡng ≥ 4.0★)")
    ax2.set_ylabel("Giá trị chỉ số")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylim(0, max(n10) * 1.24)
    ax2.grid(axis="y")
    ax2.set_axisbelow(True)
    ax2.legend(frameon=True, facecolor="white")

    for group in (b1, b2, b3):
        for bar in group:
            h = bar.get_height()
            ax2.text(bar.get_x() + bar.get_width() / 2, h + 0.006, f"{h:.3f}", ha="center", fontsize=7.5, color=NAVY)

    fig.tight_layout()
    save_fig(fig, "05_model_comparison_rmse_and_ranking.png")


def chart_06_scalability_curve() -> None:
    d = load_json(DATA_DIR / "scalability_results.json")
    if not d or not d.get("spark_als_scalability"):
        return

    als_rows = [r for r in d["spark_als_scalability"] if r.get("status") == "completed"]
    svd_rows = d.get("sklearn_svd_scalability", [])
    if not als_rows:
        return

    x_m = [r["actual_rows"] / 1_000_000 for r in als_rows]
    als_t = [r["train_time_sec"] for r in als_rows]
    als_rmse = [r["test_rmse"] for r in als_rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2))
    fig.suptitle(
        "Đường cong Khả năng Mở rộng (Scalability Curve: 1M → 5M → 10M → Toàn bộ 25M dòng)",
        fontsize=13,
        fontweight="bold",
        color=NAVY,
        y=1.02,
    )

    # Panel A: Spark ALS Training Time & Test RMSE across scale
    line1 = ax1.plot(x_m, als_t, marker="o", linewidth=2.5, markersize=8, color=NAVY, label="Thời gian Train Spark ALS (s)")
    ax1.set_title("Spark MLlib ALS: Thời gian Huấn luyện & Độ chính xác theo Quy mô")
    ax1.set_xlabel("Quy mô dữ liệu (Triệu lượt đánh giá)")
    ax1.set_ylabel("Thời gian huấn luyện (giây)", color=NAVY)
    ax1.tick_params(axis="y", labelcolor=NAVY)
    ax1.grid(True)
    for xm, ts in zip(x_m, als_t):
        ax1.annotate(f"{ts:.1f}s", (xm, ts), textcoords="offset points", xytext=(0, 9), ha="center", fontweight="bold", color=NAVY, fontsize=9)

    ax1b = ax1.twinx()
    line2 = ax1b.plot(x_m, als_rmse, marker="s", linestyle="--", linewidth=2.0, markersize=7, color=TEAL, label="Test RMSE Spark ALS")
    ax1b.set_ylabel("Test RMSE (thấp hơn tốt hơn)", color=TEAL)
    ax1b.tick_params(axis="y", labelcolor=TEAL)
    ax1b.set_ylim(min(als_rmse) - 0.04, max(als_rmse) + 0.05)
    for xm, rm in zip(x_m, als_rmse):
        ax1b.annotate(f"{rm:.4f}", (xm, rm), textcoords="offset points", xytext=(0, -15), ha="center", fontweight="bold", color=TEAL, fontsize=8.5)

    lines = line1 + line2
    ax1.legend(lines, [l.get_label() for l in lines], loc="upper left", frameon=True, facecolor="white")

    # Panel B: Single-node SVD Peak RAM growth & RMSE comparison
    svd_ok = [r for r in svd_rows if r.get("status") == "completed"]
    if svd_ok:
        sx = [r["actual_rows"] / 1_000_000 for r in svd_ok]
        s_ram = [r["peak_python_ram_mb"] for r in svd_ok]
        s_rmse = [r["test_rmse"] for r in svd_ok]

        bars = ax2.bar([f"{v:.1f}M" for v in sx], s_ram, color=CORAL, width=0.5, alpha=0.88, label="Peak Python RAM (Mean-Centered SVD)")
        ax2.set_title("Đơn máy (Scikit-learn SVD): Mức tăng RAM Đỉnh & Test RMSE")
        ax2.set_xlabel("Quy mô dữ liệu (Triệu lượt đánh giá)")
        ax2.set_ylabel("Peak Python RAM (MB)", color=CORAL)
        ax2.set_ylim(0, max(s_ram) * 1.25)
        ax2.grid(axis="y")
        ax2.set_axisbelow(True)
        for bar, ram, rm in zip(bars, s_ram, s_rmse):
            ax2.text(
                bar.get_x() + bar.get_width() / 2,
                ram + max(s_ram) * 0.025,
                f"{ram:.0f} MB\n(RMSE {rm:.4f})",
                ha="center",
                fontsize=8.5,
                fontweight="bold",
                color=NAVY,
            )
    else:
        ax2.text(0.5, 0.5, "Chưa có dữ liệu SVD Scalability", ha="center", va="center")

    fig.tight_layout()
    save_fig(fig, "06_scalability_curve_1m_to_25m.png")


def chart_07_streaming_trending() -> None:
    d = load_json(DATA_DIR / "gold_streaming" / "trending_latest.json")
    if not d or not d.get("top_movies"):
        return

    top10 = d["top_movies"][:10][::-1]
    hist = d.get("batch_history", [])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.8, 5.2), gridspec_kw={"width_ratios": [1.5, 1]})
    fig.suptitle(
        "Speed Layer — Apache Spark Structured Streaming (Watermark 10p | Sliding Window 10p / 2p)",
        fontsize=13,
        fontweight="bold",
        color=NAVY,
        y=1.02,
    )

    titles = [f"#{m['rank']} {m['title'][:28]}" for m in top10]
    counts = [m["rating_count"] for m in top10]
    avgs = [m["avg_rating"] for m in top10]

    bars = ax1.barh(titles, counts, color=TEAL, height=0.62)
    ax1.set_title(f"Top 10 Phim Thịnh hành ({d['current_window']['total_events']:,} sự kiện hợp lệ)")
    ax1.set_xlabel("Số lượt đánh giá trong cửa sổ trượt 10 phút")
    ax1.set_xlim(0, max(counts) * 1.24)
    ax1.grid(axis="x")
    ax1.set_axisbelow(True)
    for bar, cnt, avg_r in zip(bars, counts, avgs):
        ax1.text(cnt + 0.8, bar.get_y() + bar.get_height() / 2, f"{cnt} lượt ({avg_r:.2f}★)", va="center", fontsize=8.5, fontweight="bold", color=NAVY)

    if hist:
        b_ids = [f"Batch #{b['batch_id']}" for b in hist]
        b_ms = [b["processing_ms"] / 1000.0 for b in hist]
        b2 = ax2.bar(b_ids, b_ms, color=[AMBER if t > 3.0 else NAVY for t in b_ms], width=0.45)
        ax2.axhline(3.0, color=CORAL, linestyle="--", linewidth=1.6, label="Ngưỡng chu kỳ Trigger (3.0s)")
        ax2.set_title("Độ trễ Xử lý từng Micro-batch (giây)")
        ax2.set_ylabel("Thời gian xử lý (giây)")
        ax2.set_ylim(0, max(max(b_ms), 3.2) * 1.25)
        ax2.grid(axis="y")
        ax2.set_axisbelow(True)
        ax2.legend(frameon=True, facecolor="white")
        for bar, val in zip(b2, b_ms):
            ax2.text(bar.get_x() + bar.get_width() / 2, val + 0.12, f"{val:.2f}s", ha="center", fontweight="bold", color=NAVY)

    fig.tight_layout()
    save_fig(fig, "07_streaming_trending_movies.png")


def main() -> None:
    print("=" * 68)
    print("  SINH BỘ BIỂU ĐỒ CHUẨN BÁO CÁO & SLIDE (300 DPI PNG)")
    print("=" * 68)
    chart_01_fair_benchmark_25m()
    chart_02_partition_tuning()
    chart_03_gold_audit()
    chart_04_paramgrid_heatmap()
    chart_05_model_comparison()
    chart_06_scalability_curve()
    chart_07_streaming_trending()
    print(f"\n[✓] Hoàn tất! Thư mục biểu đồ: {OUT_DIR}")


if __name__ == "__main__":
    main()
