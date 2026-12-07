# -*- coding: utf-8 -*-
"""
Speed Layer — Bộ mô phỏng luồng sự kiện đánh giá phim (Stream Data Producer)
---------------------------------------------------------------------------
Bám sát Đề xuất đề tài (Mục 8.5) & Báo cáo tiến độ (Mục 1.2):
- Trích xuất các lượt đánh giá thật từ tầng Silver (`ratings_cleaned.parquet`)
  hoặc Bronze (`ratings.csv`) và chia thành từng tệp micro-batch nhỏ (CSV).
- Gắn `event_time` là thời gian thực hiện tại (có thể trộn thêm độ trễ nhẹ 0–90 giây
  để kiểm chứng cơ chế Watermarking 10 phút) và tùy chọn chèn một tỷ lệ nhỏ bản ghi
  không hợp lệ để kiểm chứng bước Stream Validation.
- Sử dụng cơ chế ghi nguyên tử (ghi file tạm .tmp rồi đổi tên sang .csv) để
  Spark Structured Streaming không bao giờ đọc phải tệp đang ghi dở.

Cách chạy:
  # Chạy 5 lô liên tiếp (mỗi lô 300 sự kiện, nghỉ 3 giây) để kiểm thử / demo nhanh:
  python -u src/streaming/data_producer.py --batches 5 --batch-size 300 --interval 3

  # Chạy liên tục khi trình diễn trực tiếp trước hội đồng (nhấn Ctrl+C để dừng):
  python -u src/streaming/data_producer.py --batches 0 --batch-size 250 --interval 3
"""

import argparse
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_INPUT_DIR = PROJECT_ROOT / "data" / "streaming_inputs"
SILVER_RATINGS = PROJECT_ROOT / "data" / "silver" / "ratings_cleaned.parquet"
BRONZE_RATINGS = PROJECT_ROOT / "data" / "bronze" / "ratings.csv"


def load_source_ratings(max_pool: int = 200000) -> pd.DataFrame:
    """Nạp nguồn đánh giá sạch để lấy mẫu tạo sự kiện thời gian thực."""
    if SILVER_RATINGS.exists():
        df = pd.read_parquet(SILVER_RATINGS, columns=["userId", "movieId", "rating"])
    elif BRONZE_RATINGS.exists():
        df = pd.read_csv(BRONZE_RATINGS, usecols=["userId", "movieId", "rating"], nrows=max_pool)
    else:
        raise FileNotFoundError("Không tìm thấy dữ liệu Silver hoặc Bronze ratings để mô phỏng luồng.")

    if len(df) > max_pool:
        df = df.sample(n=max_pool, random_state=42).reset_index(drop=True)
    return df


def build_micro_batch(
    pool_df: pd.DataFrame,
    batch_size: int,
    hot_movie_ids: list[int],
    invalid_ratio: float = 0.02,
    rng: random.Random | None = None,
) -> tuple[pd.DataFrame, int]:
    """
    Sinh 1 lô sự kiện đánh giá thời gian thực:
    - 65% lấy ngẫu nhiên từ tập dữ liệu thật.
    - 35% tập trung vào nhóm phim đang "nóng" (hot_movie_ids) để tạo xu hướng Trending rõ nét.
    - Một phần nhỏ (~invalid_ratio) cố tình tạo bản ghi lỗi để kiểm chứng Stream Validation.
    """
    rng = rng or random.Random()
    now_utc = datetime.now(timezone.utc)

    n_invalid = max(0, int(round(batch_size * invalid_ratio)))
    n_valid = max(1, batch_size - n_invalid)
    n_hot = int(n_valid * 0.35)
    n_normal = n_valid - n_hot

    normal_sample = pool_df.sample(n=n_normal, replace=True).copy()

    # Nhóm sự kiện xu hướng (Trending) để bảng xếp hạng Sliding Window sinh động
    hot_pool = pool_df[pool_df["movieId"].isin(hot_movie_ids)]
    if len(hot_pool) > 0 and n_hot > 0:
        hot_sample = hot_pool.sample(n=n_hot, replace=True).copy()
        batch_df = pd.concat([normal_sample, hot_sample], ignore_index=True)
    else:
        batch_df = normal_sample.reset_index(drop=True)

    # Gắn dấu thời gian thực + độ trễ ngẫu nhiên 0–90 giây (mô phỏng sự kiện đến muộn)
    event_times = [
        (now_utc - timedelta(seconds=rng.randint(0, 90))).strftime("%Y-%m-%d %H:%M:%S")
        for _ in range(len(batch_df))
    ]
    batch_df["event_time"] = event_times

    # Chèn vài bản ghi lỗi kiểm chứng Stream Validation (rating ngoài [0.5, 5.0] hoặc userId <= 0)
    if n_invalid > 0:
        bad_rows = []
        for idx in range(n_invalid):
            if idx % 2 == 0:
                bad_rows.append({"userId": -1, "movieId": 1, "rating": 4.0, "event_time": now_utc.strftime("%Y-%m-%d %H:%M:%S")})
            else:
                bad_rows.append({"userId": 999999, "movieId": 1, "rating": 9.5, "event_time": now_utc.strftime("%Y-%m-%d %H:%M:%S")})
        batch_df = pd.concat([batch_df, pd.DataFrame(bad_rows)], ignore_index=True)

    # Xáo trộn thứ tự các dòng trong micro-batch
    batch_df = batch_df.sample(frac=1.0).reset_index(drop=True)
    return batch_df[["userId", "movieId", "rating", "event_time"]], n_invalid


def produce_stream(
    output_dir: Path = DEFAULT_INPUT_DIR,
    batches: int = 5,
    batch_size: int = 300,
    interval_sec: float = 3.0,
    invalid_ratio: float = 0.02,
    clean_first: bool = False,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    if clean_first:
        for old_csv in output_dir.glob("batch_*.csv"):
            old_csv.unlink(missing_ok=True)

    pool_df = load_source_ratings()
    # Chọn 25 phim phổ biến làm cụm xu hướng luân phiên theo thời gian
    top_movies = pool_df["movieId"].value_counts().head(40).index.tolist()
    rng = random.Random(42)

    print("=" * 72)
    print("  SPEED LAYER PRODUCER: MÔ PHỎNG LUỒNG ĐÁNH GIÁ THỜI GIAN THỰC")
    print(f"  Thư mục đích: {output_dir}")
    print(f"  Kích thước lô: {batch_size} sự kiện | Chu kỳ: {interval_sec}s | Tổng lô: {'Vô hạn' if batches == 0 else batches}")
    print("=" * 72)

    batch_idx = 0
    try:
        while batches == 0 or batch_idx < batches:
            batch_idx += 1
            # Mỗi 3 batch đổi nhẹ nhóm phim thịnh hành để thấy xu hướng dịch chuyển
            shift = ((batch_idx - 1) // 3) * 4 % max(1, len(top_movies) - 10)
            hot_movies = top_movies[shift : shift + 12]

            batch_df, n_invalid = build_micro_batch(
                pool_df=pool_df,
                batch_size=batch_size,
                hot_movie_ids=hot_movies,
                invalid_ratio=invalid_ratio,
                rng=rng,
            )

            ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
            final_path = output_dir / f"batch_{batch_idx:04d}_{ts_tag}.csv"
            tmp_path = output_dir / f".tmp_{batch_idx:04d}_{ts_tag}.part"

            batch_df.to_csv(tmp_path, index=False)
            os.replace(tmp_path, final_path)

            print(
                f"[Producer] Lô #{batch_idx:03d} -> {final_path.name} "
                f"({len(batch_df)} dòng: {len(batch_df) - n_invalid} hợp lệ + {n_invalid} mẫu lỗi kiểm chứng)"
            )

            if batches == 0 or batch_idx < batches:
                time.sleep(interval_sec)
    except KeyboardInterrupt:
        print("\n[Producer] Đã dừng phát luồng theo yêu cầu người dùng.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Mô phỏng luồng đánh giá phim cho Spark Structured Streaming")
    parser.add_argument("--batches", type=int, default=5, help="Số lô cần phát (0 = chạy liên tục khi demo)")
    parser.add_argument("--batch-size", type=int, default=300, help="Số sự kiện mỗi micro-batch (mặc định: 300)")
    parser.add_argument("--interval", type=float, default=3.0, help="Thời gian nghỉ giữa 2 lô tính bằng giây (mặc định: 3.0)")
    parser.add_argument("--invalid-ratio", type=float, default=0.02, help="Tỷ lệ bản ghi lỗi chèn vào để test Stream Validation")
    parser.add_argument("--clean-first", action="store_true", help="Xóa các file batch_*.csv cũ trước khi phát mới")
    args = parser.parse_args()

    produce_stream(
        output_dir=DEFAULT_INPUT_DIR,
        batches=args.batches,
        batch_size=args.batch_size,
        interval_sec=args.interval,
        invalid_ratio=args.invalid_ratio,
        clean_first=args.clean_first,
    )


if __name__ == "__main__":
    main()
