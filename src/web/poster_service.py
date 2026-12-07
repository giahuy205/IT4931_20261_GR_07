# -*- coding: utf-8 -*-
"""
Dịch vụ ánh xạ Poster phim cho Web Demo PHIMMOI:
1. Đọc bảng ánh xạ nhỏ `data/movie_posters.csv` (movieId -> poster_url).
2. Nếu thiếu poster cho các phim đang hiển thị (Gold / Onboarding / Trending / Search),
   tự động tra cứu theo `imdbId` từ `data/bronze/links.csv` qua endpoint công khai
   và lưu đệm lại vào `data/movie_posters.csv`.
"""
from __future__ import annotations

import os
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]
POSTERS_CSV = ROOT / "data" / "movie_posters.csv"
LINKS_CSV = ROOT / "data" / "bronze" / "links.csv"

_LOCK = threading.Lock()
_POSTER_CACHE: dict[int, str] | None = None
_FAILED_IDS: set[int] = set()


@lru_cache(maxsize=1)
def _imdb_map() -> dict[int, str]:
    if not LINKS_CSV.exists():
        return {}
    df = pd.read_csv(LINKS_CSV, usecols=["movieId", "imdbId"], dtype={"imdbId": str})
    df = df.dropna(subset=["movieId", "imdbId"])
    return {int(row.movieId): str(row.imdbId).strip().zfill(7) for row in df.itertuples(index=False)}


def _load_cache() -> dict[int, str]:
    global _POSTER_CACHE
    if _POSTER_CACHE is not None:
        return _POSTER_CACHE
    cache: dict[int, str] = {}
    if POSTERS_CSV.exists():
        try:
            df = pd.read_csv(POSTERS_CSV, dtype={"poster_url": str})
            for row in df.itertuples(index=False):
                url = str(getattr(row, "poster_url", "") or "").strip()
                if url.startswith("http"):
                    cache[int(row.movieId)] = url
        except Exception:
            pass
    _POSTER_CACHE = cache
    return _POSTER_CACHE


def _save_cache(cache: dict[int, str]) -> None:
    POSTERS_CSV.parent.mkdir(parents=True, exist_ok=True)
    tmp = POSTERS_CSV.with_suffix(".csv.tmp")
    rows = sorted(cache.items(), key=lambda item: item[0])
    pd.DataFrame(rows, columns=["movieId", "poster_url"]).to_csv(tmp, index=False)
    os.replace(tmp, POSTERS_CSV)


def _fetch_imdb_poster(imdb_id: str) -> str | None:
    tt_id = f"tt{imdb_id}"
    url = f"https://v3.sg.media-imdb.com/suggestion/t/{tt_id}.json"
    try:
        resp = requests.get(url, timeout=2.5, headers={"User-Agent": "Mozilla/5.0"})
        if resp.status_code != 200:
            return None
        payload = resp.json()
        for entry in payload.get("d", []):
            if entry.get("id") == tt_id and isinstance(entry.get("i"), dict):
                img = entry["i"].get("imageUrl")
                if img and str(img).startswith("http"):
                    return str(img).replace("._V1_.jpg", "._V1_UX500_.jpg")
        # Fallback về phần tử đầu có ảnh nếu khớp tiêu đề gần đúng
        for entry in payload.get("d", []):
            if isinstance(entry.get("i"), dict) and entry["i"].get("imageUrl"):
                return str(entry["i"]["imageUrl"]).replace("._V1_.jpg", "._V1_UX500_.jpg")
    except Exception:
        return None
    return None


def resolve_posters_for_ids(movie_ids: list[int], max_fetch: int = 24) -> dict[int, str | None]:
    """Trả về map movieId -> poster_url cho danh sách phim; tự fetch nhẹ các ID còn thiếu."""
    with _LOCK:
        cache = _load_cache()
        missing = [
            int(mid)
            for mid in dict.fromkeys(movie_ids)
            if int(mid) not in cache and int(mid) not in _FAILED_IDS
        ][:max_fetch]

    if missing:
        imdb_lookup = _imdb_map()
        targets = [(mid, imdb_lookup.get(mid)) for mid in missing if imdb_lookup.get(mid)]
        resolved: dict[int, str] = {}
        failed: set[int] = {mid for mid in missing if not imdb_lookup.get(mid)}

        if targets:
            def _worker(pair: tuple[int, str]) -> tuple[int, str | None]:
                mid, imdb_id = pair
                return mid, _fetch_imdb_poster(imdb_id)

            with ThreadPoolExecutor(max_workers=8) as pool:
                for mid, url in pool.map(_worker, targets):
                    if url:
                        resolved[mid] = url
                    else:
                        failed.add(mid)

        with _LOCK:
            cache = _load_cache()
            if resolved:
                cache.update(resolved)
                _save_cache(cache)
            _FAILED_IDS.update(failed)

    with _LOCK:
        cache = _load_cache()
        return {int(mid): cache.get(int(mid)) for mid in movie_ids}


def get_cached_poster(movie_id: int) -> str | None:
    return _load_cache().get(int(movie_id))
