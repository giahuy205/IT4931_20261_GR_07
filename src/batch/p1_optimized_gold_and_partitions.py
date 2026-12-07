# -*- coding: utf-8 -*-
"""
Script P1 #1 (Độc lập - KHÔNG chỉnh sửa code cũ):
1. Tối ưu xuất tầng Gold Top-10 gợi ý (cache, F.broadcast, left_anti loại 100% phim đã xem,
   không global orderBy dư thừa) -> lưu riêng tại:
   data/gold_p1/user_recommendations_top10_unseen.parquet
   Đồng thời kiểm toán (audit) Gold cũ vs Gold P1 về tỷ lệ phim đã xem bị lọt vào Top-10.
2. Thực nghiệm cấu hình phân vùng Spark (4, 8, 16, 24 partitions) theo đúng yêu cầu
   Mục 9.5 & Tuần 8 của Đề xuất đề tài: đo thời gian truy vấn & huấn luyện ALS trong cùng môi trường.

Đầu ra:
- data/gold_p1/user_recommendations_top10_unseen.parquet
- data/p1_partition_benchmark.json
"""

import argparse
import json
import os
import statistics
import sys
import time
from pathlib import Path

project_root = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(project_root))

from pyspark.ml.recommendation import ALS, ALSModel
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.common.spark_session import get_spark_session


def audit_and_export_optimized_gold(spark, silver_ratings_path, silver_movies_path, model_dir, old_gold_path, out_gold_path, num_recs=10, candidate_pool=100, max_users=5000):
    print("\n" + "=" * 72)
    print("[P1 #1A] TỐI ƯU XUẤT TẦNG GOLD (CACHE + BROADCAST + LEFT_ANTI UNSEEN)")
    print("=" * 72)

    t0 = time.perf_counter()

    # 1. Đọc & cache lịch sử tương tác (chỉ 2 cột userId, movieId — Column Pruning)
    seen_df = spark.read.parquet(silver_ratings_path).select("userId", "movieId").distinct().cache()
    total_seen_pairs = seen_df.count()
    print(f"[+] Đã cache lịch sử đánh giá: {total_seen_pairs:,} cặp (userId, movieId)")

    # 2. Kiểm toán Gold cũ (nếu có) để chứng minh giá trị của left_anti join
    old_gold_audit = None
    if os.path.exists(old_gold_path):
        old_gold_df = spark.read.parquet(old_gold_path).select("userId", "movieId").cache()
        old_total_rows = old_gold_df.count()
        old_distinct_users = old_gold_df.select("userId").distinct().count()
        old_seen_leaks = old_gold_df.join(seen_df, on=["userId", "movieId"], how="inner").count()
        leak_pct = round((old_seen_leaks / old_total_rows) * 100, 2) if old_total_rows > 0 else 0.0
        old_gold_audit = {
            "path": "data/gold/user_recommendations_top10.parquet",
            "total_recommendation_rows": int(old_total_rows),
            "distinct_users": int(old_distinct_users),
            "already_seen_movie_rows": int(old_seen_leaks),
            "already_seen_rate_pct": leak_pct,
        }
        old_gold_df.unpersist()
        print(f"[!] Kiểm toán Gold cũ: {old_seen_leaks:,}/{old_total_rows:,} gợi ý ({leak_pct:.2f}%) là phim người dùng ĐÃ XEM!")

    # 3. Nạp mô hình Spark ALS đã huấn luyện
    als_model = ALSModel.load(model_dir)

    # Chọn tập user xuất Gold (khớp tập user của Gold cũ nếu có để so sánh 1-1)
    if max_users:
        users_subset = als_model.userFactors.select(F.col("id").alias("userId")).orderBy("userId").limit(max_users).cache()
        user_count = users_subset.count()
        print(f"[*] Sinh ứng viên Top-{candidate_pool} cho {user_count:,} users để đảm bảo đủ Top-{num_recs} phim chưa xem...")
        raw_recs = als_model.recommendForUserSubset(users_subset, candidate_pool)
    else:
        users_subset = None
        user_count = als_model.userFactors.count()
        print(f"[*] Sinh ứng viên Top-{candidate_pool} cho toàn bộ {user_count:,} users...")
        raw_recs = als_model.recommendForAllUsers(candidate_pool)

    # 4. Explode ứng viên & lọc triệt để phim đã xem bằng left_anti join
    t_rec_start = time.perf_counter()
    exploded = raw_recs.select(
        F.col("userId"),
        F.explode(F.col("recommendations")).alias("rec"),
    ).select(
        F.col("userId"),
        F.col("rec.movieId").cast("int").alias("movieId"),
        F.round(F.least(F.greatest(F.col("rec.rating"), F.lit(0.5)), F.lit(5.0)), 2).alias("predicted_rating"),
    )

    unseen_recs = exploded.join(seen_df, on=["userId", "movieId"], how="left_anti")

    # Xếp hạng lại lấy đúng Top-10 phim CHƯA XEM cao nhất cho mỗi user
    rank_window = Window.partitionBy("userId").orderBy(F.col("predicted_rating").desc(), F.col("movieId").asc())
    top_unseen = (
        unseen_recs.withColumn("rank_order", F.row_number().over(rank_window))
        .filter(F.col("rank_order") <= num_recs)
    )

    # 5. Ghép danh mục phim bằng Broadcast Join (movies nhỏ ~62K dòng) + tránh global orderBy
    movies_df = (
        spark.read.parquet(silver_movies_path)
        .select("movieId", "title", "year", "genre_array")
        .withColumn("genres", F.concat_ws(", ", F.col("genre_array")))
        .drop("genre_array")
    )

    final_gold_p1 = (
        top_unseen.join(F.broadcast(movies_df), on="movieId", how="left")
        .select("userId", "rank_order", "movieId", "title", "year", "genres", "predicted_rating")
        .repartition(4, "userId")
        .sortWithinPartitions("userId", "rank_order")
        .cache()
    )

    # Ghi Parquet Snappy trước, đồng thời kiểm chứng số liệu từ bộ nhớ cache (không chạy lại DAG!)
    final_gold_p1.write.mode("overwrite").option("compression", "snappy").parquet(out_gold_path)
    rec_generation_sec = round(time.perf_counter() - t_rec_start, 2)

    new_total_rows = final_gold_p1.count()
    new_distinct_users = final_gold_p1.select("userId").distinct().count()
    new_seen_leaks = final_gold_p1.join(seen_df, on=["userId", "movieId"], how="inner").count()
    users_with_full_top10 = (
        final_gold_p1.groupBy("userId").count().filter(F.col("count") == num_recs).count()
    )

    assert new_seen_leaks == 0, f"Phát hiện rò rỉ {new_seen_leaks} phim đã xem trong Gold P1!"

    total_sec = round(time.perf_counter() - t0, 2)
    print(f"[✓] Gold P1 hoàn tất trong {total_sec:.2f}s (thời gian sinh & ghi gợi ý: {rec_generation_sec:.2f}s)")
    print(f"[✓] Tổng bản ghi Gold P1: {new_total_rows:,} ({new_distinct_users:,} users, {users_with_full_top10:,} users đủ trọn {num_recs} phim mới)")
    print(f"[✓] Kiểm chứng rò rỉ phim đã xem: {new_seen_leaks} bản ghi (0.00%)!")

    final_gold_p1.unpersist()
    if users_subset is not None:
        users_subset.unpersist()
    seen_df.unpersist()

    return {
        "old_gold_audit": old_gold_audit,
        "new_gold_p1": {
            "path": "data/gold_p1/user_recommendations_top10_unseen.parquet",
            "candidate_pool_size": candidate_pool,
            "top_k": num_recs,
            "total_recommendation_rows": int(new_total_rows),
            "distinct_users": int(new_distinct_users),
            "users_with_full_top_k": int(users_with_full_top10),
            "already_seen_movie_rows": int(new_seen_leaks),
            "already_seen_rate_pct": 0.0,
            "recommendation_generation_sec": rec_generation_sec,
            "total_pipeline_sec": total_sec,
            "optimizations_applied": [
                "DataFrame.cache() & unpersist() loại bỏ tái tính toán DAG",
                "F.broadcast(movies_df) cho Broadcast Hash Join thay vì SortMergeJoin",
                "left_anti join với lịch sử đánh giá đảm bảo 0% phim đã xem",
                "repartition(4, 'userId') + sortWithinPartitions thay cho global orderBy",
            ],
        },
    }


def benchmark_spark_partitions(spark, silver_ratings_path, partitions_list=(4, 8, 16, 24), als_rank=20, als_max_iter=10, als_reg=0.1, query_runs=3):
    print("\n" + "=" * 72)
    print(f"[P1 #1B] THỰC NGHIỆM CẤU HÌNH PHÂN VÙNG SPARK: {list(partitions_list)} PARTITIONS")
    print("=" * 72)

    base_df = spark.read.parquet(silver_ratings_path).select("userId", "movieId", "rating").cache()
    total_rows = base_df.count()
    print(f"[*] Tập dữ liệu thực nghiệm phân vùng: {total_rows:,} bản ghi Silver")

    # Warm-up 1 lượt chung cho Catalyst/JVM
    _ = base_df.groupBy("movieId").agg(F.avg("rating"), F.count("rating")).write.format("noop").mode("overwrite").save()

    records = []
    for p in partitions_list:
        print(f"\n--- Đang đo cấu hình {p} partitions ---")
        spark.conf.set("spark.sql.shuffle.partitions", str(p))
        # Tắt AQE coalescePartitions tạm thời trong lúc đo để đánh giá đúng hiệu ứng của đúng `p` phân vùng
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")

        part_df = base_df.repartition(p, "userId").cache()
        part_df.count()  # materialize cache trước khi bấm giờ

        # 1. Đo thời gian truy vấn tổng hợp (GroupBy movieId + userId stats) lặp `query_runs` lần
        query_timings = []
        for _ in range(query_runs):
            tq0 = time.perf_counter()
            (
                part_df.groupBy("movieId")
                .agg(F.avg("rating").alias("avg_r"), F.count("rating").alias("cnt_r"))
                .write.format("noop")
                .mode("overwrite")
                .save()
            )
            query_timings.append(round(time.perf_counter() - tq0, 4))
        query_median = round(statistics.median(query_timings), 3)

        # 2. Đo thời gian huấn luyện ALS phân tán với đúng `p` user/item blocks & shuffle partitions
        train_df, test_df = part_df.randomSplit([0.8, 0.2], seed=42)
        train_df = train_df.repartition(p, "userId").cache()
        test_df = test_df.repartition(p, "userId").cache()
        train_df.count()
        test_df.count()

        als = ALS(
            rank=als_rank,
            maxIter=als_max_iter,
            regParam=als_reg,
            numUserBlocks=p,
            numItemBlocks=p,
            checkpointInterval=2,
            userCol="userId",
            itemCol="movieId",
            ratingCol="rating",
            coldStartStrategy="drop",
            nonnegative=True,
            seed=42,
        )

        ta0 = time.perf_counter()
        model = als.fit(train_df)
        als_train_sec = round(time.perf_counter() - ta0, 2)

        # Đo thời gian dự đoán + RMSE để kiểm chứng tính nhất quán kết quả
        te0 = time.perf_counter()
        preds = model.transform(test_df)
        rmse = float(
            preds.select(F.sqrt(F.mean((F.col("rating") - F.col("prediction")) ** 2)).alias("rmse")).collect()[0]["rmse"]
        )
        als_eval_sec = round(time.perf_counter() - te0, 3)

        print(f"  + Query GroupBy Median ({query_runs} runs): {query_median:.3f}s (runs={query_timings})")
        print(f"  + ALS Train Time (iter={als_max_iter}):    {als_train_sec:.2f}s | Eval: {als_eval_sec:.3f}s | Test RMSE: {rmse:.4f}")

        records.append({
            "partitions": int(p),
            "query_groupby_median_sec": query_median,
            "query_groupby_runs_sec": query_timings,
            "als_train_sec": als_train_sec,
            "als_eval_sec": als_eval_sec,
            "test_rmse": round(rmse, 4),
        })

        train_df.unpersist()
        test_df.unpersist()
        part_df.unpersist()

    # Khôi phục AQE mặc định
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "24")
    base_df.unpersist()

    best_train = min(records, key=lambda x: x["als_train_sec"])
    best_query = min(records, key=lambda x: x["query_groupby_median_sec"])

    return {
        "dataset_rows": int(total_rows),
        "als_config": {"rank": als_rank, "max_iter": als_max_iter, "reg_param": als_reg},
        "query_runs_per_config": query_runs,
        "results": records,
        "best_for_als_training_partitions": best_train["partitions"],
        "best_for_sql_query_partitions": best_query["partitions"],
    }


def main():
    parser = argparse.ArgumentParser(description="P1 #1: Tối ưu Gold (left_anti/cache/broadcast) & Benchmark phân vùng Spark")
    parser.add_argument("--partitions", type=int, nargs="+", default=[4, 8, 16, 24], help="Danh sách số phân vùng cần đo (mặc định: 4 8 16 24)")
    parser.add_argument("--max-users", type=int, default=5000, help="Số user xuất Gold P1 (mặc định: 5000, đặt 0 để xuất toàn bộ)")
    parser.add_argument("--candidate-pool", type=int, default=100, help="Số ứng viên sinh trước khi left_anti lọc phim đã xem")
    args = parser.parse_args()

    spark = get_spark_session("P1_Optimized_Gold_And_Partitions")
    checkpoint_dir = project_root / "data" / "checkpoints_p1"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(str(checkpoint_dir))

    silver_ratings = str(project_root / "data" / "silver" / "ratings_cleaned.parquet")
    silver_movies = str(project_root / "data" / "silver" / "movies_cleaned.parquet")
    model_dir = str(project_root / "models" / "als_best_model")
    old_gold_path = str(project_root / "data" / "gold" / "user_recommendations_top10.parquet")
    out_gold_p1 = str(project_root / "data" / "gold_p1" / "user_recommendations_top10_unseen.parquet")
    out_json = project_root / "data" / "p1_partition_benchmark.json"

    try:
        gold_report = audit_and_export_optimized_gold(
            spark=spark,
            silver_ratings_path=silver_ratings,
            silver_movies_path=silver_movies,
            model_dir=model_dir,
            old_gold_path=old_gold_path,
            out_gold_path=out_gold_p1,
            num_recs=10,
            candidate_pool=args.candidate_pool,
            max_users=args.max_users if args.max_users > 0 else None,
        )

        partition_report = benchmark_spark_partitions(
            spark=spark,
            silver_ratings_path=silver_ratings,
            partitions_list=args.partitions,
        )

        payload = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "gold_optimization": gold_report,
            "partition_benchmark": partition_report,
        }
        out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"\n[✓] Đã lưu toàn bộ kết quả P1 #1 tại: {out_json}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
