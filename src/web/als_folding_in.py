# -*- coding: utf-8 -*-
"""
Module độc lập: ALS Folding-in (Online Cold-Start bằng Hồi quy Ridge có trọng số)
---------------------------------------------------------------------------------
Không chỉnh sửa mô hình Spark ALS đã huấn luyện; đọc trực tiếp ma trận đặc trưng phim V
từ `models/als_best_model/itemFactors` để tính vector đặc trưng người dùng mới u_new
ngay trên CPU theo công thức đóng của Spark MLlib ALS (Zhou et al., 2008):

    u_new = (V_sub^T * V_sub + (lambda * n_u) * I)^(-1) * V_sub^T * r_new

Trong đó:
- V_sub: ma trận (n_u x k) gồm vector đặc trưng của các phim người dùng vừa đánh giá.
- r_new: vector (n_u,) điểm đánh giá người dùng vừa nhập (0.5 -> 5.0).
- lambda: hệ số điều chuẩn regParam của mô hình ALS (mặc định 0.1).
- n_u: số phim người dùng đã đánh giá có mặt trong mô hình.

Thời gian thực thi điển hình: < 1 ms trên CPU, không cần retrain lại toàn bộ mô hình Spark.
"""
from __future__ import annotations

import json
import time
from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.web.parquet_loader import read_parquet_for_web

ROOT = Path(__file__).resolve().parents[2]
MODEL_DIR = ROOT / "models" / "als_best_model"
COMPARISON_JSON = ROOT / "data" / "model_comparison_results.json"


def _load_reg_param(default: float = 0.1) -> float:
    """Đọc regParam đã dùng khi huấn luyện Spark ALS (mặc định 0.1)."""
    if COMPARISON_JSON.exists():
        try:
            payload = json.loads(COMPARISON_JSON.read_text(encoding="utf-8"))
            reg = payload.get("models", {}).get("spark_als", {}).get("reg_param")
            if reg is not None and float(reg) > 0:
                return float(reg)
        except (OSError, ValueError, TypeError):
            pass
    return default


class ALSFoldingInEngine:
    """Bộ suy luận trực tuyến ALS Folding-in đọc itemFactors từ mô hình Spark ALS."""

    def __init__(self, model_dir: Path = MODEL_DIR, reg_param: float | None = None):
        self.model_dir = Path(model_dir)
        self.reg_param = float(reg_param if reg_param is not None else _load_reg_param())
        self.movie_ids: np.ndarray = np.empty(0, dtype=np.int64)
        self.item_matrix: np.ndarray = np.empty((0, 0), dtype=np.float64)
        self.item_norm_matrix: np.ndarray = np.empty((0, 0), dtype=np.float64)
        self.movie_id_to_idx: dict[int, int] = {}
        self.rank: int = 0
        self.is_ready: bool = False
        self._load()

    def _load(self) -> None:
        item_factors_dir = self.model_dir / "itemFactors"
        if not item_factors_dir.exists():
            return

        df = read_parquet_for_web(
            item_factors_dir,
            columns=["id", "features"],
            cache_name="als_item_factors",
        )
        if df.empty:
            return

        self.movie_ids = df["id"].to_numpy(dtype=np.int64)
        self.item_matrix = np.vstack(df["features"].to_numpy()).astype(np.float64, copy=False)
        norms = np.linalg.norm(self.item_matrix, axis=1, keepdims=True)
        norms[norms == 0] = 1.0
        self.item_norm_matrix = self.item_matrix / norms
        self.rank = int(self.item_matrix.shape[1])
        self.movie_id_to_idx = {int(mid): idx for idx, mid in enumerate(self.movie_ids)}
        # Warm-up BLAS để request đầu tiên trong buổi demo đạt độ trễ < 1 ms
        if self.rank > 0 and len(self.movie_ids) > 0:
            v0 = self.item_matrix[:1]
            _ = np.linalg.solve(v0.T @ v0 + self.reg_param * np.eye(self.rank), v0.T @ np.array([4.0]))
        self.is_ready = True

    def recommend(
        self,
        user_ratings: dict[int, float],
        exclude_movie_ids: set[int] | None = None,
        limit: int = 12,
    ) -> dict[str, Any] | None:
        """
        Giải nghiệm u_new bằng ALS Folding-in và trả về Top-`limit` phim gợi ý chưa xem.
        Trả về None nếu mô hình chưa sẵn sàng hoặc chưa có đánh giá nào khớp itemFactors.
        """
        if not self.is_ready or not user_ratings:
            return None

        matched_indices: list[int] = []
        matched_scores: list[float] = []
        for movie_id, rating in user_ratings.items():
            idx = self.movie_id_to_idx.get(int(movie_id))
            if idx is not None:
                matched_indices.append(idx)
                matched_scores.append(float(rating))

        n_u = len(matched_indices)
        if n_u == 0:
            return None

        t_total_start = time.perf_counter()

        # 1. Giải hệ phương trình tuyến tính Ridge: (V_sub^T V_sub + lambda * n_u * I) u = V_sub^T r
        V_sub = self.item_matrix[matched_indices]  # shape: (n_u, rank)
        r_new = np.asarray(matched_scores, dtype=np.float64)  # shape: (n_u,)
        effective_lambda = self.reg_param * n_u

        t_solve_start = time.perf_counter()
        gram = V_sub.T @ V_sub
        gram[np.diag_indices(self.rank)] += effective_lambda
        rhs = V_sub.T @ r_new
        u_new = np.linalg.solve(gram, rhs)
        solve_ms = (time.perf_counter() - t_solve_start) * 1000.0

        # 2. Dự đoán điểm cho toàn bộ danh mục phim trong mô hình (vectorized BLAS)
        preds = np.clip(self.item_matrix @ u_new, 0.5, 5.0)

        # 3. Loại bỏ các phim người dùng đã đánh giá / đã xem
        excluded = set(exclude_movie_ids or ())
        excluded.update(int(mid) for mid in user_ratings.keys())
        if excluded:
            mask_indices = [self.movie_id_to_idx[mid] for mid in excluded if mid in self.movie_id_to_idx]
            if mask_indices:
                preds[mask_indices] = -np.inf

        # 4. Chọn Top-K bằng argpartition O(M) rồi sắp giảm dần
        valid_count = int(np.isfinite(preds).sum())
        k = min(max(1, int(limit)), valid_count)
        if k == 0:
            return None

        if k < len(preds):
            top_part = np.argpartition(preds, -k)[-k:]
            top_indices = top_part[np.argsort(preds[top_part])[::-1]]
        else:
            top_indices = np.argsort(preds)[::-1][:k]

        total_ms = (time.perf_counter() - t_total_start) * 1000.0

        items = [
            {
                "movie_id": int(self.movie_ids[idx]),
                "predicted_rating": round(float(preds[idx]), 2),
            }
            for idx in top_indices
        ]

        return {
            "items": items,
            "meta": {
                "algorithm": "ALS Folding-in (Weighted Ridge Regression)",
                "formula": "u_new = (V_sub^T V_sub + lambda * n_u * I)^(-1) V_sub^T r_new",
                "rank": self.rank,
                "reg_param": self.reg_param,
                "effective_lambda": round(effective_lambda, 4),
                "matched_ratings": n_u,
                "candidate_movies": int(len(self.movie_ids)),
                "solve_ms": round(solve_ms, 4),
                "total_ms": round(total_ms, 4),
            },
        }

    def similar_items(
        self,
        movie_id: int,
        exclude_movie_ids: set[int] | None = None,
        limit: int = 16,
    ) -> dict[str, Any] | None:
        """Tính Top-`limit` phim tương đồng nhất theo Cosine Similarity trên ma trận itemFactors."""
        if not self.is_ready:
            return None

        idx = self.movie_id_to_idx.get(int(movie_id))
        if idx is None:
            return None

        t_start = time.perf_counter()
        sims = self.item_norm_matrix @ self.item_norm_matrix[idx]

        excluded = set(exclude_movie_ids or ())
        excluded.add(int(movie_id))
        mask_indices = [self.movie_id_to_idx[mid] for mid in excluded if mid in self.movie_id_to_idx]
        if mask_indices:
            sims[mask_indices] = -np.inf

        valid_count = int(np.isfinite(sims).sum())
        k = min(max(1, int(limit)), valid_count)
        if k == 0:
            return None

        if k < len(sims):
            top_part = np.argpartition(sims, -k)[-k:]
            top_indices = top_part[np.argsort(sims[top_part])[::-1]]
        else:
            top_indices = np.argsort(sims)[::-1][:k]

        solve_ms = (time.perf_counter() - t_start) * 1000.0
        items = [
            {
                "movie_id": int(self.movie_ids[i]),
                "similarity": round(float(sims[i]), 4),
            }
            for i in top_indices
        ]
        return {
            "items": items,
            "meta": {
                "algorithm": "ALS Item Cosine Similarity",
                "seed_movie_id": int(movie_id),
                "rank": self.rank,
                "solve_ms": round(solve_ms, 4),
            },
        }


@lru_cache(maxsize=1)
def get_folding_in_engine() -> ALSFoldingInEngine:
    """Singleton cache để nạp ma trận itemFactors đúng 1 lần trong tiến trình API."""
    return ALSFoldingInEngine()


if __name__ == "__main__":
    engine = get_folding_in_engine()
    print(f"ALSFoldingInEngine ready={engine.is_ready} | movies={len(engine.movie_ids):,} | rank={engine.rank} | reg={engine.reg_param}")
    # Warm-up + kiểm thử mẫu với 3 phim kinh điển (Toy Story=1, The Matrix=2571, Inception=79132)
    sample_ratings = {1: 5.0, 2571: 5.0, 79132: 4.5}
    engine.recommend(sample_ratings, limit=10)
    res = engine.recommend(sample_ratings, limit=5)
    print("Kết quả tự kiểm thử ALS Folding-in:")
    print(json.dumps(res, indent=2, ensure_ascii=False))
