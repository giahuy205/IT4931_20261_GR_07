# -*- coding: utf-8 -*-
"""
Script Thực nghiệm Đường cong Khả năng Mở rộng (Scalability Curve: 1M -> 5M -> 10M -> Full 25M)
----------------------------------------------------------------------------------------------
Bám sát Báo cáo tiến độ (Mục 5.2) & Đề xuất đề tài (Mục 9.2, 9.5):
- Hoàn toàn độc lập, KHÔNG chỉnh sửa hay ghi đè bất kỳ code/dữ liệu cũ nào (`data/silver/`, `data/gold/`, `models/als_best_model/`).
- Quy trình:
  1. Đọc toàn bộ `data/bronze/ratings.csv` (25,000,095 dòng), làm sạch hợp lệ và lọc ngưỡng >= 150 lượt đánh giá/phim
     (đúng tiêu chuẩn Mục 2.2 Báo cáo tiến độ) -> lưu tạm tại `data/scalability_temp/ratings_full_25m.parquet`.
     Ghi nhận chính xác thống kê Bronze 25M vs Silver 25M thật.
  2. Chạy Spark MLlib ALS (`rank=20, maxIter=10, regParam=0.1, checkpointInterval=2`) theo 4 mốc quy mô tăng dần:
     1,000,000 -> 5,000,000 -> 10,000,000 -> Toàn bộ tập 25M đã lọc (~23.8M dòng).
     Đo thời gian huấn luyện, thời gian đánh giá, thông lượng (rows/sec) và Test RMSE (20% độc lập).
  3. Sau khi giải phóng Spark JVM, chạy đối chứng mô hình đơn máy `Mean-Centered TruncatedSVD` (Scikit-learn)
     trên cùng các mốc quy mô (có bảo vệ MemoryError) để đo chính xác mức tăng Peak RAM (MB) và thời gian đơn máy.
  4. Lưu toàn bộ kết quả tại: `data/scalability_results.json` và tự dọn dẹp thư mục tạm.

Cách chạy:
  python -u src/batch/scalability_benchmark.py
"""

import argparse
import gc
import json
import os
import shutil
import sys
import time
import tracemalloc
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from sklearn.decomposition import TruncatedSVD

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from pyspark import StorageLevel
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, functions as F

from src.common.schemas import RATINGS_SCHEMA
from src.common.spark_session import get_spark_session


def get_memory_safe_spark(app_name: str, driver_memory: str = "5g"):
    """Khởi tạo SparkSession giới hạn heap an toàn trên Windows (hỗ trợ spill-to-disk khi chạy 25M)."""
    # Tận dụng thiết lập JAVA_HOME / HADOOP_HOME từ module chung rồi cấu hình heap phù hợp
    if "JAVA_HOME" not in os.environ:
        default_java = r"C:\Program Files\Java\jdk-21.0.12.1"
        if os.path.exists(default_java):
            os.environ["JAVA_HOME"] = default_java
            os.environ["PATH"] = os.path.join(default_java, "bin") + os.pathsep + os.environ.get("PATH", "")
    hadoop_dir = str(PROJECT_ROOT / "hadoop")
    if os.path.exists(os.path.join(hadoop_dir, "bin", "winutils.exe")):
        os.environ["HADOOP_HOME"] = hadoop_dir
        os.environ["hadoop.home.dir"] = hadoop_dir
        os.environ["PATH"] = os.path.join(hadoop_dir, "bin") + os.pathsep + os.environ.get("PATH", "")
    os.environ["TZ"] = "UTC"

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.maxResultSize", "1500m")
        .config("spark.driver.extraJavaOptions", "-Xss8m -XX:+UseG1GC")
        .config("spark.memory.fraction", "0.65")
        .config("spark.memory.storageFraction", "0.3")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def save_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def prepare_clean_25m_parquet(spark, bronze_csv: Path, temp_parquet: Path, min_ratings: int = 150) -> dict:
    print("\n" + "=" * 72)
    print(f"[1/3] CHUẨN BỊ TẬP TOÀN PHẦN 25M (LỌC NGƯỠNG >= {min_ratings} LƯỢT/PHIM)")
    print("=" * 72)
    t0 = time.perf_counter()

    df_raw = spark.read.schema(RATINGS_SCHEMA).option("header", "true").csv(str(bronze_csv))
    df_valid = df_raw.filter(
        F.col("userId").isNotNull()
        & F.col("movieId").isNotNull()
        & F.col("rating").isNotNull()
        & (F.col("userId") > 0)
        & (F.col("movieId") > 0)
        & (F.col("rating") >= 0.5)
        & (F.col("rating") <= 5.0)
    ).select("userId", "movieId", "rating").cache()

    bronze_rows = df_valid.count()
    bronze_movies = df_valid.select("movieId").distinct().count()
    bronze_users = df_valid.select("userId").distinct().count()
    print(f"[+] Bronze 25M hợp lệ: {bronze_rows:,} lượt | {bronze_users:,} users | {bronze_movies:,} phim")

    movie_counts = df_valid.groupBy("movieId").agg(F.count("rating").alias("cnt"))
    active_movies = movie_counts.filter(F.col("cnt") >= min_ratings).select("movieId")
    df_filtered = df_valid.join(F.broadcast(active_movies), on="movieId", how="left_semi")

    # Ghi ra Parquet nén Snappy với 24 phân vùng cân bằng
    df_filtered.repartition(24, "userId").write.mode("overwrite").option("compression", "snappy").parquet(str(temp_parquet))
    df_valid.unpersist()

    df_check = spark.read.parquet(str(temp_parquet)).cache()
    silver_rows = df_check.count()
    silver_movies = df_check.select("movieId").distinct().count()
    silver_users = df_check.select("userId").distinct().count()
    df_check.unpersist()

    prep_sec = round(time.perf_counter() - t0, 2)
    retained_ratings_pct = round((silver_rows / bronze_rows) * 100, 2) if bronze_rows else 0.0
    removed_movies_pct = round(((bronze_movies - silver_movies) / bronze_movies) * 100, 2) if bronze_movies else 0.0

    print(
        f"[✓] Silver 25M (min_ratings={min_ratings}): {silver_rows:,} lượt ({retained_ratings_pct:.2f}% giữ lại) | "
        f"{silver_users:,} users | {silver_movies:,} phim (giảm {removed_movies_pct:.2f}% phim nhiễu) trong {prep_sec:.2f}s"
    )

    return {
        "min_ratings_threshold": int(min_ratings),
        "prep_time_sec": prep_sec,
        "bronze_valid_rows": int(bronze_rows),
        "bronze_distinct_users": int(bronze_users),
        "bronze_distinct_movies": int(bronze_movies),
        "silver_filtered_rows": int(silver_rows),
        "silver_distinct_users": int(silver_users),
        "silver_distinct_movies": int(silver_movies),
        "retained_ratings_pct": retained_ratings_pct,
        "removed_movies_pct": removed_movies_pct,
    }


def run_spark_scalability(spark, full_parquet: Path, scales: list[int], total_filtered_rows: int, rank: int, max_iter: int, reg_param: float, out_json: Path, payload: dict) -> list[dict]:
    print("\n" + "=" * 72)
    print(f"[2/3] ĐO ĐƯỜNG CONG SCALABILITY — APACHE SPARK MLLIB ALS (rank={rank}, iter={max_iter}, λ={reg_param})")
    print("=" * 72)

    full_df = spark.read.parquet(str(full_parquet)).select("userId", "movieId", "rating")
    results = list(payload.get("spark_als_scalability", []))
    done_labels = {r["scale_label"] for r in results if r.get("status") == "completed"}

    for target_n in scales:
        is_full = target_n >= total_filtered_rows or target_n <= 0
        label = "Full 25M (Filtered)" if is_full else f"{target_n // 1_000_000}M"
        if label in done_labels:
            print(f"\n[*] Bỏ qua mốc {label} (đã hoàn thành trước đó trong JSON).")
            continue

        # Điều chỉnh phân vùng phù hợp theo quy mô (16 blocks cho 25M giữ bộ nhớ ổn định & spill-to-disk)
        p = 16 if (is_full or target_n >= 5_000_000) else 8

        print(f"\n--- [Spark ALS] Quy mô: {label} (partitions={p}, StorageLevel=MEMORY_AND_DISK) ---")
        spark.conf.set("spark.sql.shuffle.partitions", str(p))

        if is_full:
            sub_df = full_df
        else:
            frac = min(1.0, (target_n * 1.02) / total_filtered_rows)
            sub_df = full_df.sample(withReplacement=False, fraction=frac, seed=42).limit(target_n)

        sub_df = sub_df.repartition(p, "userId").persist(StorageLevel.MEMORY_AND_DISK)
        actual_rows = sub_df.count()
        n_users = sub_df.select("userId").distinct().count()
        n_movies = sub_df.select("movieId").distinct().count()

        train_df, test_df = sub_df.randomSplit([0.8, 0.2], seed=42)
        train_df = train_df.persist(StorageLevel.MEMORY_AND_DISK)
        test_df = test_df.persist(StorageLevel.MEMORY_AND_DISK)
        train_cnt = train_df.count()
        test_cnt = test_df.count()
        sub_df.unpersist()

        als = ALS(
            rank=rank,
            maxIter=max_iter,
            regParam=reg_param,
            numUserBlocks=p,
            numItemBlocks=p,
            checkpointInterval=2,
            intermediateStorageLevel="MEMORY_AND_DISK",
            finalStorageLevel="MEMORY_AND_DISK",
            userCol="userId",
            itemCol="movieId",
            ratingCol="rating",
            coldStartStrategy="drop",
            nonnegative=True,
            seed=42,
        )

        t_train = time.perf_counter()
        model = als.fit(train_df)
        train_sec = round(time.perf_counter() - t_train, 2)

        t_eval = time.perf_counter()
        preds = model.transform(test_df)
        rmse = float(
            preds.select(F.sqrt(F.mean((F.col("rating") - F.col("prediction")) ** 2)).alias("rmse")).collect()[0]["rmse"]
        )
        eval_sec = round(time.perf_counter() - t_eval, 2)
        throughput = round(train_cnt / train_sec, 1) if train_sec > 0 else 0.0

        print(
            f"  [✓] {label}: {actual_rows:,} dòng ({n_users:,} users x {n_movies:,} phim) | "
            f"Train={train_sec:.2f}s | Eval={eval_sec:.2f}s | Throughput={throughput:,.0f} rows/s | Test RMSE={rmse:.4f}"
        )

        rec = {
            "scale_label": label,
            "target_rows": int(total_filtered_rows if is_full else target_n),
            "actual_rows": int(actual_rows),
            "distinct_users": int(n_users),
            "distinct_movies": int(n_movies),
            "train_rows": int(train_cnt),
            "test_rows": int(test_cnt),
            "partitions": int(p),
            "train_time_sec": train_sec,
            "eval_time_sec": eval_sec,
            "total_time_sec": round(train_sec + eval_sec, 2),
            "throughput_train_rows_per_sec": throughput,
            "test_rmse": round(rmse, 4),
            "status": "completed",
        }
        results.append(rec)

        train_df.unpersist()
        test_df.unpersist()

        # Lưu tiến độ từng mốc ngay lập tức
        payload["spark_als_scalability"] = results
        save_json(out_json, payload)

    return results


def run_single_node_svd_scalability(full_parquet: Path, scales: list[int], total_filtered_rows: int, rank: int, out_json: Path, payload: dict) -> list[dict]:
    print("\n" + "=" * 72)
    print(f"[3/3] ĐỐI CHỨNG ĐƠN MÁY — SCIKIT-LEARN MEAN-CENTERED SVD (rank={rank})")
    print("=" * 72)

    # Đọc toàn bộ cột tối thiểu (int32/float32) bằng pyarrow để đo chuẩn mức RAM đơn máy
    df_all = pd.read_parquet(full_parquet, columns=["userId", "movieId", "rating"])
    df_all["userId"] = df_all["userId"].astype(np.int32)
    df_all["movieId"] = df_all["movieId"].astype(np.int32)
    df_all["rating"] = df_all["rating"].astype(np.float32)

    results = []
    for target_n in scales:
        is_full = target_n >= len(df_all) or target_n <= 0
        label = "Full 25M (Filtered)" if is_full else f"{target_n // 1_000_000}M"
        print(f"\n--- [Single-node SVD] Quy mô: {label} ---")

        gc.collect()
        tracemalloc.start()
        t_total = time.perf_counter()
        try:
            if is_full:
                sub = df_all
            else:
                sub = df_all.sample(n=target_n, random_state=42)

            rng = np.random.default_rng(42)
            mask_train = rng.random(len(sub)) < 0.8
            train_df = sub.iloc[mask_train]
            test_df = sub.iloc[~mask_train]

            # Ánh xạ ID bằng pd.factorize nhanh hơn dict Python rất nhiều và tiết kiệm RAM hơn
            t_mat = time.perf_counter()
            u_codes, u_uniques = pd.factorize(train_df["userId"].to_numpy(), sort=False)
            m_codes, m_uniques = pd.factorize(train_df["movieId"].to_numpy(), sort=False)
            n_u, n_m = len(u_uniques), len(m_uniques)

            r_vals = train_df["rating"].to_numpy(dtype=np.float32)
            # Tính user mean bằng np.bincount O(N) siêu nhanh
            u_sums = np.bincount(u_codes, weights=r_vals, minlength=n_u).astype(np.float64)
            u_cnts = np.bincount(u_codes, minlength=n_u).astype(np.float64)
            u_means = (u_sums / np.maximum(u_cnts, 1.0)).astype(np.float32)
            centered = (r_vals - u_means[u_codes]).astype(np.float32)

            R_csr = csr_matrix((centered, (u_codes, m_codes)), shape=(n_u, n_m), dtype=np.float32)
            matrix_sec = round(time.perf_counter() - t_mat, 2)

            t_fit = time.perf_counter()
            svd = TruncatedSVD(n_components=rank, algorithm="randomized", n_iter=7, random_state=42)
            U = svd.fit_transform(R_csr)
            VT = svd.components_
            fit_sec = round(time.perf_counter() - t_fit, 2)

            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            peak_ram_mb = round(peak_bytes / (1024 * 1024), 2)

            # Tính Test RMSE theo batch để không tạo ma trận khổng lồ
            u_lookup = pd.Series(np.arange(n_u, dtype=np.int32), index=u_uniques)
            m_lookup = pd.Series(np.arange(n_m, dtype=np.int32), index=m_uniques)
            tu = u_lookup.reindex(test_df["userId"].to_numpy()).to_numpy()
            tm = m_lookup.reindex(test_df["movieId"].to_numpy()).to_numpy()
            valid = (~np.isnan(tu)) & (~np.isnan(tm))
            tu_i = tu[valid].astype(np.int32)
            tm_i = tm[valid].astype(np.int32)
            y_true = test_df["rating"].to_numpy(dtype=np.float64)[valid]

            sq_err = 0.0
            batch = 250_000
            V = VT.T
            for s in range(0, len(tu_i), batch):
                bu = tu_i[s : s + batch]
                bm = tm_i[s : s + batch]
                p_vals = np.clip(u_means[bu] + np.sum(U[bu] * V[bm], axis=1), 0.5, 5.0)
                sq_err += float(np.sum((y_true[s : s + batch] - p_vals) ** 2))
            rmse = round(float(np.sqrt(sq_err / len(y_true))), 4) if len(y_true) > 0 else 0.0
            total_sec = round(time.perf_counter() - t_total, 2)

            print(
                f"  [✓] {label}: {len(sub):,} dòng | Matrix={matrix_sec:.2f}s | Fit={fit_sec:.2f}s | "
                f"Total={total_sec:.2f}s | Peak Python RAM={peak_ram_mb:.1f} MB | Test RMSE={rmse:.4f}"
            )

            results.append({
                "scale_label": label,
                "actual_rows": int(len(sub)),
                "matrix_shape": [int(n_u), int(n_m)],
                "matrix_build_sec": matrix_sec,
                "fit_time_sec": fit_sec,
                "total_time_sec": total_sec,
                "peak_python_ram_mb": peak_ram_mb,
                "test_rmse": rmse,
                "status": "completed",
            })

            del R_csr, U, VT, V, u_codes, m_codes, centered, u_lookup, m_lookup
            gc.collect()
        except MemoryError as exc:
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            peak_ram_mb = round(peak_bytes / (1024 * 1024), 2)
            print(f"  [!] {label}: TRÀN BỘ NHỚ (OOM) tại ~{peak_ram_mb:.1f} MB: {exc}")
            results.append({
                "scale_label": label,
                "actual_rows": int(total_filtered_rows if is_full else target_n),
                "peak_python_ram_mb": peak_ram_mb,
                "status": "OOM",
                "error": str(exc),
            })

        payload["sklearn_svd_scalability"] = results
        save_json(out_json, payload)

    del df_all
    gc.collect()
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Đo đường cong Scalability (1M -> 5M -> 10M -> Full 25M)")
    parser.add_argument("--scales", type=int, nargs="+", default=[1_000_000, 5_000_000, 10_000_000, 25_000_000], help="Các mốc số dòng đo (mặc định: 1M 5M 10M 25M)")
    parser.add_argument("--min-ratings", type=int, default=150, help="Ngưỡng lọc phim cho tập 25M (mặc định: 150 theo Báo cáo Mục 2.2)")
    parser.add_argument("--rank", type=int, default=20, help="Số chiều tiềm ẩn ALS/SVD (mặc định: 20)")
    parser.add_argument("--max-iter", type=int, default=10, help="Số vòng lặp ALS (mặc định: 10)")
    parser.add_argument("--reg-param", type=float, default=0.1, help="Hệ số điều chuẩn ALS (mặc định: 0.1)")
    parser.add_argument("--keep-temp", action="store_true", help="Giữ lại thư mục Parquet tạm 25M sau khi chạy xong")
    parser.add_argument("--resume", action="store_true", help="Tiếp tục các mốc chưa chạy từ data/scalability_results.json")
    parser.add_argument("--driver-memory", type=str, default="5g", help="Giới hạn RAM driver an toàn cho full 25M (mặc định: 5g)")
    args = parser.parse_args()

    bronze_csv = PROJECT_ROOT / "data" / "bronze" / "ratings.csv"
    temp_dir = PROJECT_ROOT / "data" / "scalability_temp"
    temp_parquet = temp_dir / "ratings_full_25m.parquet"
    checkpoint_dir = temp_dir / "checkpoints"
    out_json = PROJECT_ROOT / "data" / "scalability_results.json"

    if not bronze_csv.exists():
        raise FileNotFoundError(f"Không tìm thấy {bronze_csv}. Hãy chạy 1_download_data.py trước.")

    if temp_dir.exists():
        shutil.rmtree(temp_dir, ignore_errors=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    if args.resume and out_json.exists():
        payload = json.loads(out_json.read_text(encoding="utf-8"))
        print(f"[*] Chế độ RESUME: đã nạp {len(payload.get('spark_als_scalability', []))} mốc Spark ALS từ {out_json}")
    else:
        payload = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "config": {
                "scales_requested": args.scales,
                "min_ratings_threshold": args.min_ratings,
                "rank": args.rank,
                "max_iter": args.max_iter,
                "reg_param": args.reg_param,
                "driver_memory": args.driver_memory,
                "storage_level": "MEMORY_AND_DISK",
            },
            "full_25m_curation_stats": {},
            "spark_als_scalability": [],
            "sklearn_svd_scalability": [],
        }

    try:
        spark = get_memory_safe_spark("Scalability_Benchmark_1M_to_25M", driver_memory=args.driver_memory)
        spark.sparkContext.setCheckpointDir(str(checkpoint_dir))
        try:
            curation_stats = prepare_clean_25m_parquet(spark, bronze_csv, temp_parquet, min_ratings=args.min_ratings)
            payload["full_25m_curation_stats"] = curation_stats
            save_json(out_json, payload)

            run_spark_scalability(
                spark=spark,
                full_parquet=temp_parquet,
                scales=args.scales,
                total_filtered_rows=curation_stats["silver_filtered_rows"],
                rank=args.rank,
                max_iter=args.max_iter,
                reg_param=args.reg_param,
                out_json=out_json,
                payload=payload,
            )
        finally:
            spark.stop()

        # Sau khi Spark dừng và giải phóng RAM JVM, đo đối chứng đơn máy trên cùng dữ liệu
        run_single_node_svd_scalability(
            full_parquet=temp_parquet,
            scales=args.scales,
            total_filtered_rows=payload["full_25m_curation_stats"]["silver_filtered_rows"],
            rank=args.rank,
            out_json=out_json,
            payload=payload,
        )

        payload["timestamp_completed"] = time.strftime("%Y-%m-%d %H:%M:%S")
        save_json(out_json, payload)
        print(f"\n[✓] Hoàn tất đo đường cong Scalability! Đã lưu tại: {out_json}")
    finally:
        if not args.keep_temp and temp_dir.exists():
            shutil.rmtree(temp_dir, ignore_errors=True)
            print(f"[*] Đã dọn dẹp thư mục tạm: {temp_dir}")


if __name__ == "__main__":
    main()
