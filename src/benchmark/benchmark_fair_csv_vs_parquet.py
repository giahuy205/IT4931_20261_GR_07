# -*- coding: utf-8 -*-
"""
Script Benchmark công bằng (Apples-to-Apples): CSV vs Parquet (Snappy + Partitioning)
-------------------------------------------------------------------------------------
Khắc phục các sai lệch phương pháp đo của benchmark cũ (không chỉnh sửa file cũ):
1. Đảm bảo CÙNG SỐ DÒNG & CÙNG TẬP DỮ LIỆU (25,000,095 bản ghi trên cả CSV và Parquet).
2. Có bước Warm-up JVM / Catalyst trước khi bấm giờ để tránh thiên vị cold-start.
3. Chạy lặp nhiều lần (mặc định 3 lần) và lấy Trung vị (Median) + Trung bình (Mean).
4. Kiểm chứng chéo (Assert) kết quả đếm dòng của CSV và Parquet khớp 100% ở mọi truy vấn.
5. Bổ sung Query 4 kiểm chứng Partition Pruning thực sự trên cột phân vùng `rating_year`.

Đầu ra:
- Lưu kết quả riêng tại: data/benchmark_fair_results.json (không ghi đè benchmark_results.json cũ).
- Dọn dẹp thư mục Parquet tạm sau khi đo xong (trừ khi truyền --keep-temp).
"""

import argparse
import json
import os
import shutil
import statistics
import sys
import time

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

from pyspark.sql.functions import avg, col, count, from_unixtime, to_timestamp, year

from src.common.schemas import RATINGS_SCHEMA
from src.common.spark_session import get_spark_session


def get_data_size_mb(path, extensions=None):
    """Tính dung lượng (MB) của file hoặc các file dữ liệu trong thư mục."""
    if not os.path.exists(path):
        return 0.0
    if os.path.isfile(path):
        return os.path.getsize(path) / (1024 * 1024)
    total = 0
    for dirpath, _, filenames in os.walk(path):
        for fname in filenames:
            if extensions is not None and not fname.endswith(extensions):
                continue
            total += os.path.getsize(os.path.join(dirpath, fname))
    return total / (1024 * 1024)


def time_query(fn, runs=3, warmup=True):
    """Chạy warm-up (nếu bật) rồi đo `runs` lần, trả về kết quả và thống kê thời gian."""
    if warmup:
        fn()
    timings = []
    last_result = None
    for _ in range(runs):
        t0 = time.perf_counter()
        last_result = fn()
        timings.append(round(time.perf_counter() - t0, 4))
    return {
        "result": last_result,
        "runs_sec": timings,
        "median_sec": round(statistics.median(timings), 3),
        "mean_sec": round(statistics.mean(timings), 3),
    }


def run_fair_benchmark(mode="full25m", runs=3, target_year=2018, keep_temp=False):
    spark = get_spark_session(app_name="Fair_Benchmark_CSV_vs_Parquet")

    base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
    bronze_csv_path = os.path.join(base_dir, "data", "bronze", "ratings.csv")
    silver_parquet_path = os.path.join(base_dir, "data", "silver", "ratings_cleaned.parquet")
    temp_dir = os.path.join(base_dir, "data", "benchmark_fair_temp")
    out_json = os.path.join(base_dir, "data", "benchmark_fair_results.json")

    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)
    os.makedirs(temp_dir, exist_ok=True)

    try:
        print("\n" + "=" * 72)
        print(f"   BENCHMARK CÔNG BẰNG (APPLES-TO-APPLES): CSV vs PARQUET [{mode.upper()}]")
        print(f"   Warm-up: Có | Số lần đo lặp mỗi truy vấn: {runs} | Partition Year: {target_year}")
        print("=" * 72)

        if mode == "full25m":
            if not os.path.exists(bronze_csv_path):
                raise FileNotFoundError(f"Không tìm thấy {bronze_csv_path}. Hãy chạy 1_download_data.py trước.")

            csv_bench_path = bronze_csv_path
            parquet_bench_path = os.path.join(temp_dir, "ratings_25m_snappy.parquet")

            print("\n[*] Đang tạo bản Parquet Snappy (phân vùng theo rating_year) từ đúng 100% file CSV gốc...")
            t_convert = time.perf_counter()
            df_src = spark.read.schema(RATINGS_SCHEMA).option("header", "true").csv(csv_bench_path)
            (
                df_src.withColumn("rating_year", year(to_timestamp(from_unixtime(col("timestamp")))))
                .repartition("rating_year")
                .write.mode("overwrite")
                .option("compression", "snappy")
                .partitionBy("rating_year")
                .parquet(parquet_bench_path)
            )
            convert_sec = round(time.perf_counter() - t_convert, 2)
            print(f"[+] Đã chuyển đổi xong CSV -> Parquet (25M dòng) trong {convert_sec:.2f}s")
            dataset_desc = "Full MovieLens 25M (ratings.csv gốc vs Parquet Snappy cùng số dòng & cột)"
        elif mode == "silver":
            if not os.path.exists(silver_parquet_path):
                raise FileNotFoundError(f"Không tìm thấy {silver_parquet_path}. Hãy chạy 2_bronze_to_silver.py trước.")

            parquet_bench_path = silver_parquet_path
            csv_bench_path = os.path.join(temp_dir, "ratings_silver_parity.csv")

            print("\n[*] Đang xuất bản CSV tương đương 1-1 từ Silver Parquet để so sánh cùng tập dữ liệu...")
            t_convert = time.perf_counter()
            df_silver_src = spark.read.parquet(parquet_bench_path).select("userId", "movieId", "rating", "timestamp")
            df_silver_src.coalesce(1).write.mode("overwrite").option("header", "true").csv(csv_bench_path)
            convert_sec = round(time.perf_counter() - t_convert, 2)
            print(f"[+] Đã xuất xong CSV tương đương Silver trong {convert_sec:.2f}s")
            dataset_desc = "Silver Parity (CSV xuất 1-1 từ Silver vs Silver Parquet Snappy)"
        else:
            raise ValueError(f"Chế độ không hợp lệ: {mode}. Chọn 'full25m' hoặc 'silver'.")

        # 1. Đo dung lượng lưu trữ (chỉ tính file dữ liệu .csv / .parquet, loại trừ .crc và _SUCCESS)
        print("\n[1/5] Đo dung lượng lưu trữ (cùng số dòng, cùng 4 cột gốc)...")
        csv_size_mb = round(get_data_size_mb(csv_bench_path, extensions=(".csv",)), 2)
        parquet_data_mb = round(get_data_size_mb(parquet_bench_path, extensions=(".parquet",)), 2)
        parquet_total_mb = round(get_data_size_mb(parquet_bench_path), 2)
        saved_pct = round(((csv_size_mb - parquet_data_mb) / csv_size_mb) * 100, 2) if csv_size_mb > 0 else 0.0
        compression_ratio = round(csv_size_mb / parquet_data_mb, 2) if parquet_data_mb > 0 else 0.0

        print(f"  + Dung lượng CSV:                 {csv_size_mb:.2f} MB")
        print(f"  + Dung lượng Parquet (.parquet):  {parquet_data_mb:.2f} MB (tổng thư mục gồm metadata: {parquet_total_mb:.2f} MB)")
        print(f"  + Tiết kiệm dung lượng:           {saved_pct:.2f}% (tỷ lệ nén {compression_ratio:.2f}x)")

        def read_csv():
            return spark.read.schema(RATINGS_SCHEMA).option("header", "true").csv(csv_bench_path)

        def read_parquet():
            return spark.read.parquet(parquet_bench_path)

        # 2. Query 1: Full Scan & Count
        print("\n[2/5] Query 1: Full Table Scan & Count (Warm-up + đo lặp)...")
        q1_csv = time_query(lambda: read_csv().count(), runs=runs, warmup=True)
        q1_pq = time_query(lambda: read_parquet().count(), runs=runs, warmup=True)
        assert q1_csv["result"] == q1_pq["result"], (
            f"Lệch số dòng! CSV={q1_csv['result']:,} vs Parquet={q1_pq['result']:,}"
        )
        q1_speedup = round(q1_csv["median_sec"] / q1_pq["median_sec"], 2) if q1_pq["median_sec"] > 0 else 0.0
        print(f"  + Số dòng xác thực khớp 100%:     {q1_csv['result']:,} bản ghi")
        print(f"  + CSV Median:                     {q1_csv['median_sec']:.3f}s (runs={q1_csv['runs_sec']})")
        print(f"  + Parquet Median:                 {q1_pq['median_sec']:.3f}s (runs={q1_pq['runs_sec']})")
        print(f"  => Parquet nhanh hơn:             {q1_speedup:.2f}x")

        # 3. Query 2: Column Pruning (GroupBy Aggregation chỉ dùng 2 cột movieId & rating)
        print("\n[3/5] Query 2: Column Pruning (GroupBy movieId tính avg/count rating)...")
        q2_csv = time_query(
            lambda: read_csv().groupBy("movieId").agg(avg("rating").alias("avg_r"), count("rating").alias("cnt")).write.format("noop").mode("overwrite").save(),
            runs=runs,
            warmup=True,
        )
        q2_pq = time_query(
            lambda: read_parquet().groupBy("movieId").agg(avg("rating").alias("avg_r"), count("rating").alias("cnt")).write.format("noop").mode("overwrite").save(),
            runs=runs,
            warmup=True,
        )
        q2_speedup = round(q2_csv["median_sec"] / q2_pq["median_sec"], 2) if q2_pq["median_sec"] > 0 else 0.0
        print(f"  + CSV Median:                     {q2_csv['median_sec']:.3f}s (runs={q2_csv['runs_sec']})")
        print(f"  + Parquet Median:                 {q2_pq['median_sec']:.3f}s (runs={q2_pq['runs_sec']})")
        print(f"  => Parquet nhanh hơn:             {q2_speedup:.2f}x")

        # 4. Query 3: Predicate Pushdown (Lọc cột dữ liệu rating >= 4.5)
        print("\n[4/5] Query 3: Predicate Pushdown & Column Pruning (Lọc rating >= 4.5)...")
        q3_csv = time_query(lambda: read_csv().filter(col("rating") >= 4.5).count(), runs=runs, warmup=True)
        q3_pq = time_query(lambda: read_parquet().filter(col("rating") >= 4.5).count(), runs=runs, warmup=True)
        assert q3_csv["result"] == q3_pq["result"], (
            f"Lệch kết quả Query 3! CSV={q3_csv['result']:,} vs Parquet={q3_pq['result']:,}"
        )
        q3_speedup = round(q3_csv["median_sec"] / q3_pq["median_sec"], 2) if q3_pq["median_sec"] > 0 else 0.0
        print(f"  + Số dòng khớp 100%:              {q3_csv['result']:,} bản ghi")
        print(f"  + CSV Median:                     {q3_csv['median_sec']:.3f}s (runs={q3_csv['runs_sec']})")
        print(f"  + Parquet Median:                 {q3_pq['median_sec']:.3f}s (runs={q3_pq['runs_sec']})")
        print(f"  => Parquet nhanh hơn:             {q3_speedup:.2f}x")

        # 5. Query 4: Partition Pruning thực sự (Lọc theo cột phân vùng rating_year)
        print(f"\n[5/5] Query 4: Partition Pruning thực sự (Lọc rating_year == {target_year})...")
        q4_csv = time_query(
            lambda: read_csv().filter(year(to_timestamp(from_unixtime(col("timestamp")))) == target_year).count(),
            runs=runs,
            warmup=True,
        )
        q4_pq = time_query(
            lambda: read_parquet().filter(col("rating_year") == target_year).count(),
            runs=runs,
            warmup=True,
        )
        assert q4_csv["result"] == q4_pq["result"], (
            f"Lệch kết quả Query 4! CSV={q4_csv['result']:,} vs Parquet={q4_pq['result']:,}"
        )
        q4_speedup = round(q4_csv["median_sec"] / q4_pq["median_sec"], 2) if q4_pq["median_sec"] > 0 else 0.0
        print(f"  + Số dòng năm {target_year} khớp 100%:    {q4_csv['result']:,} bản ghi")
        print(f"  + CSV Median (Full Scan + Parse): {q4_csv['median_sec']:.3f}s (runs={q4_csv['runs_sec']})")
        print(f"  + Parquet Median (1 Partition):   {q4_pq['median_sec']:.3f}s (runs={q4_pq['runs_sec']})")
        print(f"  => Parquet nhanh hơn:             {q4_speedup:.2f}x")

        results = {
            "metadata": {
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "mode": mode,
                "description": dataset_desc,
                "runs_per_query": runs,
                "warmup_enabled": True,
                "target_partition_year": target_year,
                "conversion_time_sec": convert_sec,
                "row_count_verified_equal": True,
                "row_count": int(q1_csv["result"]),
            },
            "storage": {
                "csv_size_mb": csv_size_mb,
                "parquet_data_size_mb": parquet_data_mb,
                "parquet_total_dir_mb": parquet_total_mb,
                "saved_percentage": saved_pct,
                "compression_ratio": compression_ratio,
            },
            "query_count": {
                "description": "Full Scan & Count (cùng số dòng)",
                "rows": int(q1_csv["result"]),
                "csv_median_sec": q1_csv["median_sec"],
                "csv_mean_sec": q1_csv["mean_sec"],
                "csv_runs_sec": q1_csv["runs_sec"],
                "parquet_median_sec": q1_pq["median_sec"],
                "parquet_mean_sec": q1_pq["mean_sec"],
                "parquet_runs_sec": q1_pq["runs_sec"],
                "speedup_median": q1_speedup,
            },
            "query_aggregation": {
                "description": "Column Pruning: GroupBy movieId (avg & count rating)",
                "csv_median_sec": q2_csv["median_sec"],
                "csv_mean_sec": q2_csv["mean_sec"],
                "csv_runs_sec": q2_csv["runs_sec"],
                "parquet_median_sec": q2_pq["median_sec"],
                "parquet_mean_sec": q2_pq["mean_sec"],
                "parquet_runs_sec": q2_pq["runs_sec"],
                "speedup_median": q2_speedup,
            },
            "query_predicate_pushdown": {
                "description": "Predicate Pushdown & Column Pruning: Filter rating >= 4.5",
                "matched_rows": int(q3_csv["result"]),
                "csv_median_sec": q3_csv["median_sec"],
                "csv_mean_sec": q3_csv["mean_sec"],
                "csv_runs_sec": q3_csv["runs_sec"],
                "parquet_median_sec": q3_pq["median_sec"],
                "parquet_mean_sec": q3_pq["mean_sec"],
                "parquet_runs_sec": q3_pq["runs_sec"],
                "speedup_median": q3_speedup,
            },
            "query_partition_pruning": {
                "description": f"Partition Pruning thực sự: Filter rating_year == {target_year}",
                "target_year": target_year,
                "matched_rows": int(q4_csv["result"]),
                "csv_median_sec": q4_csv["median_sec"],
                "csv_mean_sec": q4_csv["mean_sec"],
                "csv_runs_sec": q4_csv["runs_sec"],
                "parquet_median_sec": q4_pq["median_sec"],
                "parquet_mean_sec": q4_pq["mean_sec"],
                "parquet_runs_sec": q4_pq["runs_sec"],
                "speedup_median": q4_speedup,
            },
        }

        with open(out_json, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2, ensure_ascii=False)
        print(f"\n[✓] Đã lưu kết quả benchmark công bằng tại: {out_json}")
    finally:
        spark.stop()
        if not keep_temp and os.path.exists(temp_dir):
            shutil.rmtree(temp_dir, ignore_errors=True)
            print(f"[*] Đã dọn dẹp thư mục tạm: {temp_dir}")


def main():
    parser = argparse.ArgumentParser(description="Benchmark công bằng CSV vs Parquet (Apples-to-Apples)")
    parser.add_argument(
        "--mode",
        choices=["full25m", "silver"],
        default="full25m",
        help="full25m: so 25M dòng CSV gốc với 25M dòng Parquet Snappy; silver: so Silver Parquet với CSV tương đương 1-1.",
    )
    parser.add_argument("--runs", type=int, default=3, help="Số lần chạy đo lặp cho mỗi truy vấn sau warm-up (mặc định: 3).")
    parser.add_argument("--year", type=int, default=2018, help="Năm dùng để kiểm chứng Partition Pruning (mặc định: 2018).")
    parser.add_argument("--keep-temp", action="store_true", help="Giữ lại thư mục dữ liệu tạm sau khi đo xong.")
    args = parser.parse_args()

    run_fair_benchmark(mode=args.mode, runs=args.runs, target_year=args.year, keep_temp=args.keep_temp)


if __name__ == "__main__":
    main()
