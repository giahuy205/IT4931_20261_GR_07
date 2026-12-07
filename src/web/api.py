"""Separate user-facing API. Existing Spark jobs and Streamlit dashboard are untouched."""
from __future__ import annotations

import sqlite3
import time
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from src.web.als_folding_in import MODEL_DIR, get_folding_in_engine
from src.web.onboarding_and_streaming import (
    filter_frame_by_excluded_genres,
    list_available_genres,
    load_user_preferences,
    read_streaming_trending,
    save_user_preferences,
    select_onboarding_movies,
)
from src.web.parquet_loader import read_parquet_for_web, warm_web_caches_via_spark
from src.web.poster_service import get_cached_poster, resolve_posters_for_ids

ROOT = Path(__file__).resolve().parents[2]
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold" / "user_recommendations_top10.parquet"
DB = ROOT / "data" / "user_app.sqlite3"

app = FastAPI(title="MovieLens User API", version="1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_methods=["GET", "POST"], allow_headers=["*"])


class LoginBody(BaseModel):
    user_id: int = Field(gt=0)


class RegisterBody(BaseModel):
    display_name: str = Field(min_length=1, max_length=60)


class RatingBody(BaseModel):
    rating: float = Field(ge=0.5, le=5.0)


class OnboardingBody(BaseModel):
    liked_genres: list[str] = Field(default_factory=list)
    excluded_genres: list[str] = Field(default_factory=list)
    limit: int = Field(default=8, ge=4, le=16)


def db() -> sqlite3.Connection:
    DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY, name TEXT NOT NULL, created_at INTEGER NOT NULL)")
    conn.execute("CREATE TABLE IF NOT EXISTS ratings (user_id INTEGER NOT NULL, movie_id INTEGER NOT NULL, rating REAL NOT NULL, rated_at INTEGER NOT NULL, PRIMARY KEY(user_id,movie_id))")
    conn.commit()
    return conn


@lru_cache(maxsize=1)
def data() -> dict[str, Any]:
    movies_path, ratings_path = SILVER / "movies_cleaned.parquet", SILVER / "ratings_cleaned.parquet"
    if not movies_path.exists() or not ratings_path.exists() or not GOLD.exists():
        raise RuntimeError("Thiếu Silver/Gold; hãy chạy pipeline Quickstart trước.")
    try:
        movies = pd.read_parquet(movies_path)
        ratings = pd.read_parquet(ratings_path, columns=["userId", "movieId", "rating", "timestamp"])
        gold = pd.read_parquet(GOLD)
    except ImportError:
        # Khởi tạo đệm bằng 1 SparkSession duy nhất nếu pyarrow/fastparquet bị chặn DLL
        warm_web_caches_via_spark([
            ("movies_cleaned", movies_path, None),
            ("ratings_cleaned", ratings_path, ["userId", "movieId", "rating", "timestamp"]),
            ("user_recommendations_top10", GOLD, None),
            ("als_item_factors", MODEL_DIR / "itemFactors", ["id", "features"]),
        ])
        movies = read_parquet_for_web(movies_path, cache_name="movies_cleaned")
        ratings = read_parquet_for_web(
            ratings_path,
            columns=["userId", "movieId", "rating", "timestamp"],
            cache_name="ratings_cleaned",
        )
        gold = read_parquet_for_web(GOLD, cache_name="user_recommendations_top10")

    title = "clean_title" if "clean_title" in movies else "title"
    genre = "genre_array" if "genre_array" in movies else "genres"
    movies = movies[["movieId", title, "year", genre]].copy()
    movies.columns = ["movieId", "title", "year", "genres"]
    def genre_text(value: Any) -> str:
        if value is None:
            return ""
        if isinstance(value, str):
            return value
        try:
            return ", ".join(str(item) for item in value)
        except TypeError:
            return str(value)

    movies["genres"] = movies["genres"].apply(genre_text)
    stats = ratings.groupby("movieId").rating.agg(["mean", "count"]).reset_index()
    prior = float(ratings.rating.mean())
    stats["score"] = (stats["mean"] * stats["count"] + 30 * prior) / (stats["count"] + 30)
    catalog = movies.merge(stats, on="movieId", how="left").fillna({"mean": 0, "count": 0, "score": 0})
    return {"movies": movies, "ratings": ratings, "catalog": catalog, "gold": gold,
            "gold_users": set(map(int, gold.userId.unique())), "max_id": int(ratings.userId.max())}


def local_user(user_id: int):
    conn = db()
    try:
        return conn.execute("SELECT user_id,name FROM users WHERE user_id=?", (user_id,)).fetchone()
    finally:
        conn.close()


def profile_for(user_id: int) -> dict[str, Any]:
    d = data()
    local = local_user(user_id)
    if user_id not in d["gold_users"] and local is None:
        raise HTTPException(404, "Không tìm thấy User ID trong hệ thống.")
    return {"user_id": user_id, "display_name": local["name"] if local else f"Người dùng #{user_id}", "is_new": local is not None}


def local_ratings_map(user_id: int) -> dict[int, float]:
    conn = db()
    try:
        rows = conn.execute("SELECT movie_id, rating FROM ratings WHERE user_id=?", (user_id,)).fetchall()
    finally:
        conn.close()
    return {int(row["movie_id"]): float(row["rating"]) for row in rows}


def history_frame(user_id: int) -> pd.DataFrame:
    d = data()
    base = d["ratings"].loc[d["ratings"].userId == user_id].rename(columns={"userId": "user_id", "movieId": "movie_id"})
    conn = db()
    try:
        extra = pd.read_sql_query("SELECT user_id,movie_id,rating,rated_at AS timestamp FROM ratings WHERE user_id=?", conn, params=(user_id,))
    finally:
        conn.close()
    frame = pd.concat([base, extra], ignore_index=True)
    if frame.empty:
        return frame
    frame = frame.sort_values("timestamp").drop_duplicates("movie_id", keep="last")
    return frame.merge(d["catalog"], left_on="movie_id", right_on="movieId", how="left").sort_values("timestamp", ascending=False)


def serialize(
    row: pd.Series,
    rating_field: str | None = None,
    poster_map: dict[int, str | None] | None = None,
) -> dict[str, Any]:
    year = row.get("year")
    movie_id = int(row.get("movieId", row.get("movie_id")))
    poster_url = (poster_map or {}).get(movie_id) or get_cached_poster(movie_id)
    return {
        "movie_id": movie_id,
        "title": str(row.get("title", "Unknown")),
        "year": int(year) if pd.notna(year) else None,
        "genres": str(row.get("genres") or ""),
        "average_rating": round(float(row.get("mean", 0) or 0), 2),
        "rating_count": int(row.get("count", 0) or 0),
        "score": round(float(row.get("predicted_rating", row.get("score", 0)) or 0), 2),
        "user_rating": round(float(row.get(rating_field, 0) or 0), 1) if rating_field else None,
        "rated_at": int(row["timestamp"]) if "timestamp" in row and pd.notna(row["timestamp"]) else None,
        "poster_url": poster_url,
    }


def serialize_frame(
    df: pd.DataFrame,
    rating_field: str | None = None,
    resolve_limit: int = 24,
) -> list[dict[str, Any]]:
    if df.empty:
        return []
    col = "movieId" if "movieId" in df.columns else "movie_id"
    ids = [int(mid) for mid in df[col].tolist()]
    poster_map = resolve_posters_for_ids(ids, max_fetch=resolve_limit)
    return [serialize(row, rating_field=rating_field, poster_map=poster_map) for _, row in df.iterrows()]


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.post("/api/auth/login")
def login(body: LoginBody):
    return profile_for(body.user_id)


@app.post("/api/auth/register")
def register(body: RegisterBody):
    name = body.display_name.strip()
    if not name:
        raise HTTPException(422, "Hãy nhập tên hiển thị.")
    d = data()
    conn = db()
    try:
        existing_max = conn.execute("SELECT COALESCE(MAX(user_id),0) FROM users").fetchone()[0]
        user_id = max(d["max_id"], int(existing_max)) + 1
        conn.execute("INSERT INTO users VALUES (?,?,?)", (user_id, name, int(time.time())))
        conn.commit()
    finally:
        conn.close()
    return {"user_id": user_id, "display_name": name, "is_new": True}


@app.get("/api/users/{user_id}/profile")
def get_profile(user_id: int):
    return profile_for(user_id)


@app.get("/api/users/{user_id}/recommendations")
def recommendations(user_id: int, limit: int = Query(12, ge=1, le=40)):
    user = profile_for(user_id)
    d = data()
    hist = history_frame(user_id)
    seen = set(map(int, hist.movie_id)) if not hist.empty else set()
    extra_ratings = local_ratings_map(user_id)
    conn = db()
    try:
        prefs = load_user_preferences(conn, user_id)
    finally:
        conn.close()
    excluded_genres = prefs["excluded_genres"]
    engine = get_folding_in_engine()

    # Kích hoạt ALS Folding-in trực tuyến nếu là user mới đã có đánh giá,
    # hoặc user cũ vừa bổ sung đánh giá mới trong phiên demo.
    should_fold_in = (user["is_new"] and not hist.empty) or (not user["is_new"] and bool(extra_ratings))
    if should_fold_in and engine.is_ready:
        user_rating_dict = {int(row.movie_id): float(row.rating) for row in hist.itertuples(index=False)}
        fetch_limit = min(limit * 4, 160) if excluded_genres else limit
        folded = engine.recommend(user_rating_dict, exclude_movie_ids=seen, limit=fetch_limit)
        if folded and folded["items"]:
            pred_df = pd.DataFrame(folded["items"]).rename(columns={"movie_id": "movieId"})
            merged = pred_df.merge(d["catalog"], on="movieId", how="left")
            merged = filter_frame_by_excluded_genres(merged, excluded_genres).head(limit)
            meta = {**folded["meta"], "excluded_genres": excluded_genres}
            return {
                "source": "als_folding_in",
                "meta": meta,
                "items": serialize_frame(merged),
            }

    if not user["is_new"]:
        rows = d["gold"].loc[d["gold"].userId == user_id]
        rows = rows.loc[~rows.movieId.isin(seen)]
        rows = rows.merge(d["catalog"][["movieId", "mean", "count"]], on="movieId", how="left")
        rows = filter_frame_by_excluded_genres(rows, excluded_genres).head(limit)
        return {
            "source": "spark_als",
            "meta": {
                "algorithm": "Apache Spark MLlib ALS (Batch Gold)",
                "rank": engine.rank or 20,
                "reg_param": engine.reg_param,
                "source_layer": "data/gold/user_recommendations_top10.parquet",
                "excluded_genres": excluded_genres,
            },
            "items": serialize_frame(rows),
        }

    rows = d["catalog"].loc[(~d["catalog"].movieId.isin(seen)) & (d["catalog"]["count"] >= 30)]
    rows = filter_frame_by_excluded_genres(rows, excluded_genres)
    rows = rows.sort_values(["score", "count"], ascending=False).head(limit)
    return {
        "source": "popular",
        "meta": {
            "algorithm": "Bayesian Average (Khởi tạo Cold-Start)",
            "prior_weight": 30,
            "min_ratings": 30,
            "matched_ratings": 0,
            "excluded_genres": excluded_genres,
        },
        "items": serialize_frame(rows),
    }


@app.get("/api/users/{user_id}/history")
def get_history(user_id: int):
    profile_for(user_id)
    hist = history_frame(user_id)
    return {"items": serialize_frame(hist, rating_field="rating", resolve_limit=16)}


@app.get("/api/movies")
def search_movies(q: str = "", limit: int = Query(48, ge=1, le=100)):
    rows = data()["catalog"]
    if q.strip():
        term = q.strip().casefold()
        rows = rows.loc[rows.title.str.casefold().str.contains(term, regex=False) | rows.genres.str.casefold().str.contains(term, regex=False)]
    rows = rows.sort_values(["count", "score"], ascending=False).head(limit)
    return {"items": serialize_frame(rows, resolve_limit=24)}


@app.post("/api/users/{user_id}/ratings/{movie_id}")
def submit_rating(user_id: int, movie_id: int, body: RatingBody):
    profile_for(user_id)
    if abs(body.rating * 2 - round(body.rating * 2)) > 1e-8:
        raise HTTPException(422, "Điểm đánh giá dùng nấc 0,5 sao.")
    if movie_id not in set(map(int, data()["movies"].movieId)):
        raise HTTPException(404, "Không tìm thấy phim.")
    conn = db()
    try:
        conn.execute("INSERT INTO ratings VALUES (?,?,?,?) ON CONFLICT(user_id,movie_id) DO UPDATE SET rating=excluded.rating,rated_at=excluded.rated_at",
                     (user_id, movie_id, body.rating, int(time.time())))
        conn.commit()
    finally:
        conn.close()
    return {"saved": True, "movie_id": movie_id, "rating": body.rating}


@app.get("/api/genres")
def get_genres():
    engine = get_folding_in_engine()
    valid_ids = set(engine.movie_id_to_idx.keys()) if engine.is_ready else None
    return {"items": list_available_genres(data()["catalog"], valid_item_ids=valid_ids)}


@app.get("/api/users/{user_id}/preferences")
def get_preferences(user_id: int):
    profile_for(user_id)
    conn = db()
    try:
        return load_user_preferences(conn, user_id)
    finally:
        conn.close()


@app.post("/api/users/{user_id}/preferences")
def update_preferences(user_id: int, body: OnboardingBody):
    profile_for(user_id)
    conn = db()
    try:
        return save_user_preferences(conn, user_id, body.liked_genres, body.excluded_genres)
    finally:
        conn.close()


@app.post("/api/users/{user_id}/onboarding/movies")
def onboarding_movies(user_id: int, body: OnboardingBody):
    profile_for(user_id)
    d = data()
    hist = history_frame(user_id)
    seen = set(map(int, hist.movie_id)) if not hist.empty else set()
    conn = db()
    try:
        prefs = save_user_preferences(conn, user_id, body.liked_genres, body.excluded_genres)
    finally:
        conn.close()
    engine = get_folding_in_engine()
    valid_ids = set(engine.movie_id_to_idx.keys()) if engine.is_ready else set()
    rows = select_onboarding_movies(
        catalog=d["catalog"],
        valid_item_ids=valid_ids,
        liked_genres=prefs["liked_genres"],
        excluded_genres=prefs["excluded_genres"],
        exclude_movie_ids=seen,
        limit=body.limit,
    )
    return {
        "preferences": prefs,
        "items": serialize_frame(rows),
    }


@app.get("/api/streaming/trending")
def streaming_trending():
    payload = read_streaming_trending()
    movies = payload.get("top_movies") or []
    if movies:
        ids = [int(m["movie_id"]) for m in movies if m.get("movie_id") is not None]
        poster_map = resolve_posters_for_ids(ids, max_fetch=12)
        payload["top_movies"] = [
            {**m, "poster_url": poster_map.get(int(m["movie_id"])) if m.get("movie_id") is not None else None}
            for m in movies
        ]
    return payload
