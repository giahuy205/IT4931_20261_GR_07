# -*- coding: utf-8 -*-
"""
Dịch vụ cung cấp nội dung chi tiết phim (on-demand + cache SQLite) và Tag cộng đồng:
1. Đọc tag người dùng đã làm sạch từ `data/silver/tags_cleaned.parquet` (45.251 phim).
2. Khi người dùng mở Modal chi tiết một bộ phim, tra cứu `imdbId` từ `data/bronze/links.csv`
   và lấy tóm tắt nội dung, thời lượng, đạo diễn, diễn viên qua endpoint công khai,
   lưu đệm vào bảng `movie_details` trong `data/user_app.sqlite3` để các lần sau trả < 1 ms.
"""
from __future__ import annotations

import json
import sqlite3
import time
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from src.web.parquet_loader import read_parquet_for_web
from src.web.poster_service import _imdb_map

ROOT = Path(__file__).resolve().parents[2]
SILVER_TAGS = ROOT / "data" / "silver" / "tags_cleaned.parquet"
DB_PATH = ROOT / "data" / "user_app.sqlite3"
CINEMETA_URL = "https://v3-cinemeta.strem.io/meta/movie/tt{imdb_id}.json"


def _ensure_details_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS movie_details (
            movie_id INTEGER PRIMARY KEY,
            imdb_id TEXT,
            description TEXT,
            runtime TEXT,
            director TEXT,
            cast_list TEXT,
            imdb_rating TEXT,
            updated_at INTEGER NOT NULL
        )
        """
    )
    conn.commit()


@lru_cache(maxsize=1)
def _load_tags_frame() -> pd.DataFrame | None:
    if not SILVER_TAGS.exists():
        return None
    try:
        df = read_parquet_for_web(
            SILVER_TAGS,
            columns=["movieId", "tag_cleaned"],
            cache_name="tags_cleaned_web",
        )
    except Exception:
        return None
    if df.empty or "tag_cleaned" not in df.columns:
        return None
    df = df.dropna(subset=["movieId", "tag_cleaned"]).copy()
    df["movieId"] = df["movieId"].astype("int64")
    df["tag_cleaned"] = df["tag_cleaned"].astype(str).str.strip()
    df = df.loc[df["tag_cleaned"] != ""]
    return df


def get_movie_top_tags(movie_id: int, limit: int = 8) -> list[dict[str, Any]]:
    """Lấy Top tag cộng đồng phổ biến nhất của phim từ tầng Silver (`tags_cleaned.parquet`)."""
    df = _load_tags_frame()
    if df is None or df.empty:
        return []
    sub = df.loc[df["movieId"] == int(movie_id), "tag_cleaned"]
    if sub.empty:
        return []
    counts = sub.value_counts().head(limit)
    return [{"tag": str(tag), "count": int(cnt)} for tag, cnt in counts.items()]


def _fetch_remote_details(imdb_id: str) -> dict[str, Any] | None:
    try:
        resp = requests.get(
            CINEMETA_URL.format(imdb_id=imdb_id),
            timeout=4.0,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        if resp.status_code != 200:
            return None
        meta = resp.json().get("meta")
        if not isinstance(meta, dict):
            return None

        desc = str(meta.get("description") or "").strip() or None
        runtime = str(meta.get("runtime") or "").strip() or None
        imdb_rating = str(meta.get("imdbRating") or "").strip() or None
        directors = [str(x).strip() for x in (meta.get("director") or []) if str(x).strip()][:3]
        cast = [str(x).strip() for x in (meta.get("cast") or []) if str(x).strip()][:5]
        return {
            "description": desc,
            "runtime": runtime,
            "director": directors,
            "cast": cast,
            "imdb_rating": imdb_rating,
        }
    except Exception:
        return None


def get_movie_details(movie_id: int) -> dict[str, Any]:
    """Lấy chi tiết phim theo cơ chế cache-aside trong SQLite, kết hợp tag cộng đồng."""
    mid = int(movie_id)
    imdb_id = _imdb_map().get(mid)
    tags = get_movie_top_tags(mid, limit=8)

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        _ensure_details_table(conn)
        row = conn.execute(
            "SELECT imdb_id, description, runtime, director, cast_list, imdb_rating, updated_at "
            "FROM movie_details WHERE movie_id=?",
            (mid,),
        ).fetchone()

        now = int(time.time())
        if row is not None and (row["description"] or (now - int(row["updated_at"]) < 86400)):
            return {
                "movie_id": mid,
                "imdb_id": row["imdb_id"] or imdb_id,
                "description": row["description"],
                "runtime": row["runtime"],
                "director": json.loads(row["director"] or "[]"),
                "cast": json.loads(row["cast_list"] or "[]"),
                "imdb_rating": row["imdb_rating"],
                "tags": tags,
                "cached": True,
            }

        fetched = _fetch_remote_details(imdb_id) if imdb_id else None
        payload = fetched or {
            "description": None,
            "runtime": None,
            "director": [],
            "cast": [],
            "imdb_rating": None,
        }

        conn.execute(
            """
            INSERT INTO movie_details (movie_id, imdb_id, description, runtime, director, cast_list, imdb_rating, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(movie_id) DO UPDATE SET
                imdb_id = excluded.imdb_id,
                description = excluded.description,
                runtime = excluded.runtime,
                director = excluded.director,
                cast_list = excluded.cast_list,
                imdb_rating = excluded.imdb_rating,
                updated_at = excluded.updated_at
            """,
            (
                mid,
                imdb_id,
                payload["description"],
                payload["runtime"],
                json.dumps(payload["director"], ensure_ascii=False),
                json.dumps(payload["cast"], ensure_ascii=False),
                payload["imdb_rating"],
                now,
            ),
        )
        conn.commit()
        return {
            "movie_id": mid,
            "imdb_id": imdb_id,
            **payload,
            "tags": tags,
            "cached": False,
        }
    finally:
        conn.close()
