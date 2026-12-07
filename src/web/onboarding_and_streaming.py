# -*- coding: utf-8 -*-
"""
Module độc lập cho Web Demo:
1. Interactive Cold-Start Onboarding (chọn thể loại yêu thích / loại trừ thể loại
   và đề xuất 8 phim tiêu biểu nằm trong ma trận itemFactors để kích hoạt ALS Folding-in).
2. Speed Layer Reader: đọc bảng Top phim thịnh hành thời gian thực do
   Apache Spark Structured Streaming xuất ra tại `data/gold_streaming/trending_latest.json`.
"""
from __future__ import annotations

import json
import sqlite3
import time
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
STREAMING_LATEST_JSON = ROOT / "data" / "gold_streaming" / "trending_latest.json"


def _parse_genre_tokens(genres_text: Any) -> set[str]:
    if not genres_text or not isinstance(genres_text, str):
        return set()
    sep = "|" if "|" in genres_text else ","
    tokens = {tok.strip() for tok in genres_text.split(sep) if tok.strip()}
    tokens.discard("(no genres listed)")
    return tokens


def ensure_preferences_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS user_preferences (
            user_id INTEGER PRIMARY KEY,
            liked_genres TEXT NOT NULL DEFAULT '[]',
            excluded_genres TEXT NOT NULL DEFAULT '[]',
            updated_at INTEGER NOT NULL
        )
        """
    )
    conn.commit()


def load_user_preferences(conn: sqlite3.Connection, user_id: int) -> dict[str, list[str]]:
    ensure_preferences_table(conn)
    row = conn.execute(
        "SELECT liked_genres, excluded_genres FROM user_preferences WHERE user_id=?",
        (user_id,),
    ).fetchone()
    if row is None:
        return {"liked_genres": [], "excluded_genres": []}
    try:
        liked = list(json.loads(row["liked_genres"]))
    except (ValueError, TypeError):
        liked = []
    try:
        excluded = list(json.loads(row["excluded_genres"]))
    except (ValueError, TypeError):
        excluded = []
    return {"liked_genres": liked, "excluded_genres": excluded}


def save_user_preferences(
    conn: sqlite3.Connection,
    user_id: int,
    liked_genres: list[str],
    excluded_genres: list[str],
) -> dict[str, list[str]]:
    ensure_preferences_table(conn)
    liked_clean = sorted({g.strip() for g in liked_genres if g and g.strip()})
    excluded_clean = sorted({g.strip() for g in excluded_genres if g and g.strip()} - set(liked_clean))
    conn.execute(
        """
        INSERT INTO user_preferences (user_id, liked_genres, excluded_genres, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(user_id) DO UPDATE SET
            liked_genres = excluded.liked_genres,
            excluded_genres = excluded.excluded_genres,
            updated_at = excluded.updated_at
        """,
        (user_id, json.dumps(liked_clean, ensure_ascii=False), json.dumps(excluded_clean, ensure_ascii=False), int(time.time())),
    )
    conn.commit()
    return {"liked_genres": liked_clean, "excluded_genres": excluded_clean}


def list_available_genres(catalog: pd.DataFrame, valid_item_ids: set[int] | None = None) -> list[dict[str, Any]]:
    df = catalog
    if valid_item_ids:
        df = df.loc[df["movieId"].isin(valid_item_ids)]
    counts: Counter[str] = Counter()
    for text in df["genres"]:
        for g in _parse_genre_tokens(text):
            counts[g] += 1
    return [{"genre": genre, "movie_count": int(cnt)} for genre, cnt in counts.most_common()]


def filter_frame_by_excluded_genres(df: pd.DataFrame, excluded_genres: list[str]) -> pd.DataFrame:
    if df.empty or not excluded_genres:
        return df
    excluded_set = {g.strip().casefold() for g in excluded_genres if g and g.strip()}
    if not excluded_set:
        return df
    mask = df["genres"].apply(
        lambda text: not any(tok.casefold() in excluded_set for tok in _parse_genre_tokens(text))
    )
    return df.loc[mask]


def select_onboarding_movies(
    catalog: pd.DataFrame,
    valid_item_ids: set[int],
    liked_genres: list[str],
    excluded_genres: list[str],
    exclude_movie_ids: set[int] | None = None,
    limit: int = 8,
) -> pd.DataFrame:
    """
    Chọn `limit` (mặc định 8) bộ phim tiêu biểu thuộc ma trận itemFactors của Spark ALS:
    - Loại bỏ hoàn toàn phim đã đánh giá và phim chứa thể loại bị loại trừ.
    - Ưu tiên phim khớp nhiều thể loại yêu thích + độ phổ biến cao để người dùng dễ nhận diện và chấm điểm.
    """
    df = catalog.copy()
    if valid_item_ids:
        df = df.loc[df["movieId"].isin(valid_item_ids)]
    if exclude_movie_ids:
        df = df.loc[~df["movieId"].isin(exclude_movie_ids)]

    df = filter_frame_by_excluded_genres(df, excluded_genres)
    if df.empty:
        return df

    liked_set = {g.strip().casefold() for g in liked_genres if g and g.strip()}
    if liked_set:
        df = df.copy()
        df["_genre_hits"] = df["genres"].apply(
            lambda text: sum(1 for tok in _parse_genre_tokens(text) if tok.casefold() in liked_set)
        )
        matched = df.loc[df["_genre_hits"] > 0]
        if not matched.empty:
            df = matched
        df = df.sort_values(["_genre_hits", "count", "score"], ascending=False)
    else:
        df = df.sort_values(["count", "score"], ascending=False)

    return df.head(limit)


def read_streaming_trending(path: Path = STREAMING_LATEST_JSON) -> dict[str, Any]:
    """Đọc snapshot JSON mới nhất từ Speed Layer (Spark Structured Streaming)."""
    if not path.exists():
        return {
            "status": "waiting",
            "engine": "Apache Spark Structured Streaming (Speed Layer)",
            "updated_at": None,
            "batch_id": None,
            "processing_ms": None,
            "config": {
                "watermark": "10 minutes",
                "window_duration": "10 minutes",
                "slide_duration": "2 minutes",
                "trigger": "3 seconds",
                "validation_rules": "userId > 0, movieId > 0, 0.5 <= rating <= 5.0, non-null",
                "sink_parquet": "data/gold_streaming/trending_movies.parquet",
            },
            "current_window": None,
            "top_movies": [],
            "batch_history": [],
            "hint": "Chưa có dữ liệu luồng. Chạy `python src/streaming/data_producer.py` và `python src/streaming/trending_stream_job.py`.",
        }

    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {
            "status": "error",
            "engine": "Apache Spark Structured Streaming (Speed Layer)",
            "detail": f"Không đọc được snapshot luồng: {exc}",
            "top_movies": [],
            "batch_history": [],
        }
