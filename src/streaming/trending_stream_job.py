# -*- coding: utf-8 -*-
"""
Speed Layer — Bộ xử lý luồng Apache Spark Structured Streaming (Trending Movies)
--------------------------------------------------------------------------------
Bám sát Đề xuất đề tài (Mục 8.5) & Báo cáo tiến độ (Mục 1.2):
1. Đọc luồng micro-batch bằng `spark.readStream` với Schema tường minh từ `data/streaming_inputs/`.
2. Stream Validation: lọc bỏ tức thì bản ghi lỗi (userId <= 0, movieId <= 0, rating ngoài [0.5, 5.0], null).
3. Watermarking (`10 minutes`): chịu trễ cho các sự kiện đến muộn và giải phóng trạng thái cũ.
4. Sliding Window Aggregation: cửa sổ 10 phút, trượt mỗi 2 phút (`window(event_time, "10 minutes", "2 minutes")`)
   để tính toán danh sách Top phim thịnh hành thời gian thực (Real-time Trending Movies).
5. Trigger micro-batch mỗi 3 giây (`processingTime='3 seconds'`) hoặc chế độ 1 lượt (`--available-now`).
6. Sink (`foreachBatch`):
   - Ghi bảng Gold Streaming Parquet tại: `data/gold_streaming/trending_movies.parquet`
   - Ghi snapshot JSON nhẹ tại: `data/gold_streaming/trending_latest.json`
     để Web Demo FastAPI & Dashboard đọc tức thì (< 1 ms) và tự động làm mới mỗi 3 giây.
   - Lưu Checkpoint tại: `data/streaming_checkpoint/trending_movies/`

Cách chạy:
  # Chế độ kiểm thử xử lý toàn bộ lô hiện có rồi dừng sạch:
  python -u src/streaming/trending_stream_job.py --available-now

  # Chế độ chạy liên tục khi demo trực tiếp (trigger mỗi 3 giây, nhấn Ctrl+C để dừng):
  python -u src/streaming/trending_stream_job.py --trigger-seconds 3
"""

import argparse
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, IntegerType, StructField, StructType, TimestampType

from src.common.spark_session import get_spark_session

STREAM_RATINGS_SCHEMA = StructType(
    [
        StructField("userId", IntegerType(), nullable=True),
        StructField("movieId", IntegerType(), nullable=True),
        StructField("rating", FloatType(), nullable=True),
        StructField("event_time", TimestampType(), nullable=True),
    ]
)


def atomic_write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, path)


def run_streaming_job(
    input_dir: Path,
    checkpoint_dir: Path,
    gold_streaming_dir: Path,
    trigger_seconds: int = 3,
    available_now: bool = False,
    duration_seconds: int = 0,
    reset_checkpoint: bool = False,
    top_n: int = 12,
) -> None:
    input_dir.mkdir(parents=True, exist_ok=True)
    gold_streaming_dir.mkdir(parents=True, exist_ok=True)

    if reset_checkpoint and checkpoint_dir.exists():
        shutil.rmtree(checkpoint_dir, ignore_errors=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    latest_json_path = gold_streaming_dir / "trending_latest.json"
    parquet_out_path = gold_streaming_dir / "trending_movies.parquet"
    silver_movies_path = PROJECT_ROOT / "data" / "silver" / "movies_cleaned.parquet"

    spark = get_spark_session("SpeedLayer_Trending_Movies_Streaming")
    # Giảm số shuffle partitions cho micro-batch nhỏ để phản hồi cực nhanh trong vòng 3 giây
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # Nạp và cache danh mục phim tầng Silver để broadcast join trong mỗi micro-batch
    movies_df = (
        spark.read.parquet(str(silver_movies_path))
        .select("movieId", "clean_title", "title", "year", "genre_array")
        .withColumn("display_title", F.coalesce(F.col("clean_title"), F.col("title")))
        .withColumn("genres", F.concat_ws(", ", F.col("genre_array")))
        .select("movieId", F.col("display_title").alias("title"), "year", "genres")
        .cache()
    )
    movies_count = movies_df.count()

    batch_history: list[dict] = []
    if latest_json_path.exists() and not reset_checkpoint:
        try:
            old_payload = json.loads(latest_json_path.read_text(encoding="utf-8"))
            batch_history = list(old_payload.get("batch_history", []))[-19:]
        except (OSError, ValueError):
            batch_history = []

    print("\n" + "=" * 72)
    print("  SPEED LAYER: APACHE SPARK STRUCTURED STREAMING (TRENDING MOVIES)")
    print(f"  Nguồn luồng:     {input_dir}")
    print(f"  Checkpoint:      {checkpoint_dir}")
    print(f"  Gold Streaming:  {gold_streaming_dir}")
    print(f"  Watermark:       10 minutes | Sliding Window: 10 minutes / slide 2 minutes")
    print(f"  Chế độ Trigger:  {'availableNow (chạy hết rồi dừng)' if available_now else f'processingTime={trigger_seconds} seconds'}")
    print(f"  Danh mục phim:   {movies_count:,} phim đã cache để Broadcast Join")
    print("=" * 72)

    # 1. Đọc luồng CSV với Schema tường minh
    raw_stream = (
        spark.readStream.schema(STREAM_RATINGS_SCHEMA)
        .option("header", "true")
        .option("maxFilesPerTrigger", 2)
        .csv(str(input_dir))
    )

    # 2. Stream Validation (lọc bỏ bản ghi lỗi format / ngoài miền [0.5, 5.0])
    valid_stream = raw_stream.filter(
        F.col("userId").isNotNull()
        & F.col("movieId").isNotNull()
        & F.col("rating").isNotNull()
        & F.col("event_time").isNotNull()
        & (F.col("userId") > 0)
        & (F.col("movieId") > 0)
        & (F.col("rating") >= 0.5)
        & (F.col("rating") <= 5.0)
    )

    # 3. Watermarking + Sliding Window Aggregation (Mục 8.5 Đề xuất đề tài)
    windowed_trending = (
        valid_stream.withWatermark("event_time", "10 minutes")
        .groupBy(
            F.window(F.col("event_time"), "10 minutes", "2 minutes").alias("time_window"),
            F.col("movieId"),
        )
        .agg(
            F.count("rating").alias("rating_count"),
            F.round(F.avg("rating"), 2).alias("avg_rating"),
        )
    )

    def write_micro_batch(batch_df, batch_id: int) -> None:
        t0 = time.perf_counter()
        cached_batch = batch_df.cache()
        row_count = cached_batch.count()
        if row_count == 0:
            cached_batch.unpersist()
            print(f"[Streaming] Micro-batch #{batch_id}: chưa có sự kiện hợp lệ mới.")
            return

        # Chọn cửa sổ trượt 10 phút đang hoạt động chứa đầy đủ sự kiện nhất (tránh cửa sổ mép vừa mở)
        best_win_row = (
            cached_batch.groupBy("time_window")
            .agg(F.sum("rating_count").alias("win_events"))
            .orderBy(F.col("win_events").desc(), F.col("time_window.end").desc())
            .first()
        )
        active_window = best_win_row["time_window"]
        latest_window_df = cached_batch.filter(
            (F.col("time_window.start") == F.lit(active_window["start"]))
            & (F.col("time_window.end") == F.lit(active_window["end"]))
        )

        enriched_df = (
            latest_window_df.join(F.broadcast(movies_df), on="movieId", how="left")
            .select(
                F.col("time_window.start").alias("window_start"),
                F.col("time_window.end").alias("window_end"),
                "movieId",
                F.coalesce(F.col("title"), F.concat(F.lit("Movie #"), F.col("movieId"))).alias("title"),
                "year",
                F.coalesce(F.col("genres"), F.lit("")).alias("genres"),
                "rating_count",
                "avg_rating",
            )
            .orderBy(F.col("rating_count").desc(), F.col("avg_rating").desc(), F.col("movieId").asc())
            .cache()
        )

        # Ghi bảng Gold Streaming Parquet phục vụ phân tích / kiểm toán
        enriched_df.coalesce(1).write.mode("overwrite").option("compression", "snappy").parquet(str(parquet_out_path))

        agg_stats = enriched_df.agg(
            F.sum("rating_count").alias("total_events"),
            F.count("movieId").alias("active_movies"),
            F.round(F.avg("avg_rating"), 2).alias("mean_rating"),
            F.first("window_start").alias("win_start"),
            F.first("window_end").alias("win_end"),
        ).collect()[0]

        top_rows = enriched_df.limit(top_n).collect()
        top_movies = [
            {
                "rank": idx + 1,
                "movie_id": int(r["movieId"]),
                "title": str(r["title"]),
                "year": int(r["year"]) if r["year"] is not None else None,
                "genres": str(r["genres"] or ""),
                "rating_count": int(r["rating_count"]),
                "avg_rating": round(float(r["avg_rating"]), 2),
            }
            for idx, r in enumerate(top_rows)
        ]

        proc_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        win_start_str = str(agg_stats["win_start"])
        win_end_str = str(agg_stats["win_end"])
        total_events = int(agg_stats["total_events"] or 0)
        active_movies = int(agg_stats["active_movies"] or 0)

        batch_history.append(
            {
                "batch_id": int(batch_id),
                "processed_at": now_iso,
                "window_end": win_end_str,
                "events_in_window": total_events,
                "active_movies": active_movies,
                "processing_ms": proc_ms,
                "top_movie": top_movies[0]["title"] if top_movies else "—",
            }
        )
        del batch_history[:-20]

        payload = {
            "status": "active",
            "engine": "Apache Spark Structured Streaming (Speed Layer)",
            "updated_at": now_iso,
            "batch_id": int(batch_id),
            "processing_ms": proc_ms,
            "config": {
                "watermark": "10 minutes",
                "window_duration": "10 minutes",
                "slide_duration": "2 minutes",
                "trigger": "availableNow" if available_now else f"{trigger_seconds} seconds",
                "validation_rules": "userId > 0, movieId > 0, 0.5 <= rating <= 5.0, non-null",
                "sink_parquet": "data/gold_streaming/trending_movies.parquet",
            },
            "current_window": {
                "window_start": win_start_str,
                "window_end": win_end_str,
                "total_events": total_events,
                "active_movies": active_movies,
                "mean_rating": float(agg_stats["mean_rating"] or 0.0),
            },
            "top_movies": top_movies,
            "batch_history": batch_history,
        }
        atomic_write_json(latest_json_path, payload)

        top1 = top_movies[0] if top_movies else None
        top1_text = f"{top1['title']} ({top1['rating_count']} lượt, {top1['avg_rating']}★)" if top1 else "N/A"
        print(
            f"[Streaming] Micro-batch #{batch_id} xong trong {proc_ms:.1f} ms | "
            f"Cửa sổ [{win_start_str} -> {win_end_str}] | {total_events:,} lượt ({active_movies} phim) | Top #1: {top1_text}"
        )

        enriched_df.unpersist()
        cached_batch.unpersist()

    writer = (
        windowed_trending.writeStream.outputMode("complete")
        .option("checkpointLocation", str(checkpoint_dir))
        .foreachBatch(write_micro_batch)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{trigger_seconds} seconds")

    query = writer.start()
    try:
        if available_now:
            query.awaitTermination()
        elif duration_seconds > 0:
            query.awaitTermination(timeout=duration_seconds)
            query.stop()
        else:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("\n[Streaming] Đã dừng Spark Structured Streaming an toàn.")
        query.stop()
    finally:
        movies_df.unpersist()
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming — Top phim thịnh hành (Speed Layer)")
    parser.add_argument("--trigger-seconds", type=int, default=3, help="Chu kỳ kích hoạt micro-batch (mặc định: 3 giây)")
    parser.add_argument("--available-now", action="store_true", help="Xử lý toàn bộ file đang chờ trong streaming_inputs rồi dừng")
    parser.add_argument("--duration", type=int, default=0, help="Giới hạn thời gian chạy (giây), 0 = chạy vô hạn cho tới khi Ctrl+C")
    parser.add_argument("--reset-checkpoint", action="store_true", help="Xóa checkpoint cũ để xử lý lại từ đầu")
    parser.add_argument("--top-n", type=int, default=12, help="Số phim thịnh hành lưu trong snapshot (mặc định: 12)")
    args = parser.parse_args()

    run_streaming_job(
        input_dir=PROJECT_ROOT / "data" / "streaming_inputs",
        checkpoint_dir=PROJECT_ROOT / "data" / "streaming_checkpoint" / "trending_movies",
        gold_streaming_dir=PROJECT_ROOT / "data" / "gold_streaming",
        trigger_seconds=args.trigger_seconds,
        available_now=args.available_now,
        duration_seconds=args.duration,
        reset_checkpoint=args.reset_checkpoint,
        top_n=args.top_n,
    )


if __name__ == "__main__":
    main()
