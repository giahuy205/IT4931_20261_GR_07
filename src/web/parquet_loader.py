# -*- coding: utf-8 -*-
"""
Bộ nạp Parquet cho Web API khi môi trường Windows Smart App Control chặn DLL của pyarrow/fastparquet.

Chiến lược:
1. Thử đọc trực tiếp bằng `pandas.read_parquet` (nhanh nhất nếu pyarrow hoạt động).
2. Nếu gặp lỗi `ImportError` (ví dụ Application Control chặn `.pyd` của pyarrow/fastparquet):
   - Kiểm tra bộ đệm cục bộ tại `data/web_cache/<name>.pkl` (cập nhật tự động theo mtime của Parquet).
   - Nếu bộ đệm chưa có hoặc dữ liệu Parquet mới hơn, tự động dùng **Apache Spark (Java)** đọc
     các tệp `.parquet` (tắt Arrow để không chạm DLL bị chặn), lưu đệm `.pkl` và giải phóng SparkSession.
"""
from __future__ import annotations

import glob
import os
from pathlib import Path
from typing import Iterable

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
CACHE_DIR = ROOT / "data" / "web_cache"


def _list_parquet_files(path: Path) -> list[str]:
    if path.is_file():
        return [str(path)]
    if not path.exists():
        return []
    files = sorted(glob.glob(str(path / "**" / "*.parquet"), recursive=True))
    return [f for f in files if Path(f).is_file()]


def _latest_mtime(files: Iterable[str]) -> float:
    mtimes = [os.path.getmtime(f) for f in files if os.path.exists(f)]
    return max(mtimes) if mtimes else 0.0


def _cache_path(cache_name: str) -> Path:
    return CACHE_DIR / f"{cache_name}.pkl"


def _is_cache_fresh(cache_file: Path, parquet_files: list[str]) -> bool:
    if not cache_file.exists() or not parquet_files:
        return False
    return cache_file.stat().st_mtime >= _latest_mtime(parquet_files)


def warm_web_caches_via_spark(
    specs: list[tuple[str, Path, list[str] | None]],
) -> None:
    """
    Dùng một SparkSession duy nhất đọc toàn bộ bảng Parquet còn thiếu hoặc cũ sang `data/web_cache/`.
    """
    pending: list[tuple[str, list[str], list[str] | None, Path]] = []
    for cache_name, path, columns in specs:
        parquet_files = _list_parquet_files(Path(path))
        if not parquet_files:
            continue
        cache_file = _cache_path(cache_name)
        if not _is_cache_fresh(cache_file, parquet_files):
            pending.append((cache_name, parquet_files, columns, cache_file))

    if not pending:
        return

    from src.common.spark_session import get_spark_session

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    spark = get_spark_session("MovieLens_Web_Parquet_Loader")
    # Tắt Arrow để PySpark không import pyarrow khi chuyển dữ liệu sang Pandas
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")
    try:
        for cache_name, parquet_files, columns, cache_file in pending:
            sdf = spark.read.parquet(*parquet_files)
            if columns:
                sdf = sdf.select(*columns)
            rows = [row.asDict(recursive=False) for row in sdf.toLocalIterator()]
            pdf = pd.DataFrame(rows, columns=sdf.columns)
            tmp_file = cache_file.with_suffix(".pkl.tmp")
            pdf.to_pickle(tmp_file)
            os.replace(tmp_file, cache_file)
    finally:
        spark.stop()


def read_parquet_for_web(
    path: Path,
    columns: list[str] | None = None,
    cache_name: str | None = None,
) -> pd.DataFrame:
    """
    Đọc Parquet cho Web API: ưu tiên `pd.read_parquet`, tự động fallback sang PySpark + cache `.pkl`
    nếu `pyarrow`/`fastparquet` bị chặn nạp DLL.
    """
    target = Path(path)
    try:
        return pd.read_parquet(target, columns=columns)
    except ImportError:
        key = cache_name or target.stem
        parquet_files = _list_parquet_files(target)
        if not parquet_files:
            raise FileNotFoundError(f"Không tìm thấy dữ liệu Parquet tại: {target}")

        cache_file = _cache_path(key)
        if not _is_cache_fresh(cache_file, parquet_files):
            warm_web_caches_via_spark([(key, target, columns)])

        df = pd.read_pickle(cache_file)
        if columns:
            missing = [c for c in columns if c not in df.columns]
            if missing:
                warm_web_caches_via_spark([(key, target, columns)])
                df = pd.read_pickle(cache_file)
            return df[columns].copy()
        return df
