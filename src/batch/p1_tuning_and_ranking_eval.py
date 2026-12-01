# -*- coding: utf-8 -*-
"""
Script P1 #2 (Độc lập - KHÔNG chỉnh sửa code cũ):
Thực hiện đầy đủ yêu cầu của Đề xuất đề tài (Mục 9.3, 9.4, 9.5) & Báo cáo tiến độ (Mục 5.2):
1. Tách tập dữ liệu chuẩn khoa học:
   - Train_Full (80%) và Test (20%) hoàn toàn độc lập (`seed=42`).
   - Tập Test TUYỆT ĐỐI không dùng để huấn luyện hay chọn siêu tham số.
2. Dò tìm siêu tham số tối ưu cho Apache Spark MLlib ALS bằng `ParamGridBuilder` +
   `TrainValidationSplit` (80% sub-train / 20% validation trên tập Train_Full):
   - rank: [10, 20, 50]
   - regParam: [0.01, 0.1, 1.0]
   - maxIter: 15 (có checkpointInterval=2 chống StackOverflowError)
   Ghi nhận đầy đủ bảng Validation RMSE cho từng tổ hợp tham số!
3. Đối sánh công bằng 3 mô hình trên cùng tập Test (20%) độc lập:
   - Baseline 1: Scikit-learn TruncatedSVD (Zero-imputed — giữ nguyên từ báo cáo giữa kỳ để đối chiếu)
   - Baseline 2: Mean-Centered TruncatedSVD (User-bias Adjusted — khắc phục thiên lệch ô trống = 0)
   - Model 3: Apache Spark MLlib ALS (Cấu hình mặc định báo cáo: rank=20, reg=0.1)
   - Model 4: Apache Spark MLlib ALS (Cấu hình tốt nhất sau ParamGridBuilder)
4. Đánh giá đầy đủ 4 chỉ số chất lượng + 2 chỉ số hiệu năng trên cùng tập Test độc lập:
   - RMSE (độ chính xác dự đoán điểm số)
   - Precision@10, Recall@10, NDCG@10 (chất lượng xếp hạng Top-10 phim CHƯA XEM trong Train, ngưỡng phù hợp rating >= 4.0)
   - Thời gian huấn luyện (Training Time) & Thời gian tạo gợi ý Top-10 (Inference / Rec Gen Time)

Đầu ra riêng biệt (không ghi đè model hay JSON cũ):
- models/als_p1_tuned_model/
- data/p1_model_evaluation_results.json
"""

import argparse
import json
import math
import os
import sys
import time
import tracemalloc
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from sklearn.decomposition import TruncatedSVD

project_root = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(project_root))

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import functions as F

from src.common.spark_session import get_spark_session


def compute_ranking_metrics_top_k(
    user_factors_map: dict[int, np.ndarray],
    item_ids: np.ndarray,
    item_matrix: np.ndarray,
    train_seen_by_user: dict[int, set[int]],
    test_relevant_by_user: dict[int, set[int]],
    k: int = 10,
    user_bias_map: dict[int, float] | None = None,
    global_mean: float = 0.0,
    max_eval_users: int | None = None,
):
    """
    Tính Precision@K, Recall@K, NDCG@K trên danh sách Top-K phim CHƯA XEM trong Train.
    Phim phù hợp (relevant): phim nằm trong tập Test của user có điểm thực tế >= 4.0.
    Sử dụng vector hóa NumPy/BLAS trên toàn bộ danh mục phim để đánh giá nhất quán giữa SVD và ALS.
    """
    t0 = time.perf_counter()
    movie_to_idx = {int(mid): idx for idx, mid in enumerate(item_ids)}
    item_matrix_t = item_matrix.T  # shape: (rank, n_items)

    eval_users = [
        uid for uid, rel_set in test_relevant_by_user.items()
        if rel_set and uid in user_factors_map
    ]
    eval_users.sort()
    if max_eval_users and len(eval_users) > max_eval_users:
        eval_users = eval_users[:max_eval_users]

    precisions = []
    recalls = []
    ndcgs = []
    # Discount factors: 1 / log2(rank + 1) với rank = 1..k
    discounts = np.array([1.0 / math.log2(rank + 1) for rank in range(1, k + 1)], dtype=np.float64)

    batch_size = 512
    for start in range(0, len(eval_users), batch_size):
        batch_uids = eval_users[start : start + batch_size]
        U_batch = np.vstack([user_factors_map[uid] for uid in batch_uids])
        scores_batch = U_batch @ item_matrix_t  # shape: (B, n_items)

        if user_bias_map is not None:
            biases = np.array([user_bias_map.get(uid, global_mean) for uid in batch_uids], dtype=np.float64)[:, None]
            scores_batch = scores_batch + biases

        for row_i, uid in enumerate(batch_uids):
            scores = scores_batch[row_i].copy()
            seen = train_seen_by_user.get(uid)
            if seen:
                mask_idx = [movie_to_idx[mid] for mid in seen if mid in movie_to_idx]
                if mask_idx:
                    scores[mask_idx] = -np.inf

            if k < len(scores):
                part = np.argpartition(scores, -k)[-k:]
                top_idx = part[np.argsort(scores[part])[::-1]]
            else:
                top_idx = np.argsort(scores)[::-1][:k]

            top_movies = item_ids[top_idx]
            rel_set = test_relevant_by_user[uid]
            hits = np.array([1.0 if int(mid) in rel_set else 0.0 for mid in top_movies], dtype=np.float64)

            hit_count = float(hits.sum())
            precisions.append(hit_count / k)
            recalls.append(hit_count / len(rel_set))

            dcg = float(np.dot(hits, discounts[: len(hits)]))
            ideal_hits = min(len(rel_set), k)
            idcg = float(discounts[:ideal_hits].sum())
            ndcgs.append(dcg / idcg if idcg > 0 else 0.0)

    elapsed = round(time.perf_counter() - t0, 3)
    return {
        "evaluated_users": int(len(eval_users)),
        "precision_at_10": round(float(np.mean(precisions)) if precisions else 0.0, 4),
        "recall_at_10": round(float(np.mean(recalls)) if recalls else 0.0, 4),
        "ndcg_at_10": round(float(np.mean(ndcgs)) if ndcgs else 0.0, 4),
        "ranking_gen_sec": elapsed,
    }


def evaluate_svd_baselines(train_pdf, test_pdf, train_seen_by_user, test_relevant_by_user, rank=20):
    """
    Huấn luyện và đánh giá 2 biến thể Single-node Scikit-learn TruncatedSVD:
    1. Raw TruncatedSVD (Zero-imputed — giữ nguyên từ báo cáo giữa kỳ)
    2. Mean-Centered TruncatedSVD (User-bias Adjusted — so sánh công bằng hơn)
    """
    unique_users = train_pdf["userId"].unique()
    unique_movies = train_pdf["movieId"].unique()
    user_to_idx = {int(uid): idx for idx, uid in enumerate(unique_users)}
    movie_to_idx = {int(mid): idx for idx, mid in enumerate(unique_movies)}
    n_users, n_movies = len(unique_users), len(unique_movies)

    train_rows = train_pdf["userId"].map(user_to_idx).to_numpy()
    train_cols = train_pdf["movieId"].map(movie_to_idx).to_numpy()
    train_vals = train_pdf["rating"].to_numpy(dtype=np.float32)

    valid_test = test_pdf[
        test_pdf["userId"].isin(user_to_idx) & test_pdf["movieId"].isin(movie_to_idx)
    ].copy()
    test_u_idx = valid_test["userId"].map(user_to_idx).to_numpy()
    test_m_idx = valid_test["movieId"].map(movie_to_idx).to_numpy()
    test_actual = valid_test["rating"].to_numpy(dtype=np.float64)

    # --- Baseline 1: Raw TruncatedSVD (Zero-imputed) ---
    print("\n>>> [Baseline 1] Scikit-learn TruncatedSVD (Zero-imputed — Gốc báo cáo giữa kỳ)")
    tracemalloc.start()
    t0 = time.perf_counter()
    R_raw = csr_matrix((train_vals, (train_rows, train_cols)), shape=(n_users, n_movies), dtype=np.float32)
    svd_raw = TruncatedSVD(n_components=rank, algorithm="randomized", n_iter=7, random_state=42)
    U_raw = svd_raw.fit_transform(R_raw).astype(np.float64)
    V_raw = svd_raw.components_.T.astype(np.float64)  # shape: (n_movies, rank)
    train_sec_raw = round(time.perf_counter() - t0, 3)
    _, peak_raw = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    preds_raw = np.clip(np.sum(U_raw[test_u_idx] * V_raw[test_m_idx], axis=1), 0.5, 5.0)
    rmse_raw = round(float(np.sqrt(np.mean((test_actual - preds_raw) ** 2))), 4)

    u_map_raw = {int(uid): U_raw[idx] for uid, idx in user_to_idx.items()}
    rank_raw = compute_ranking_metrics_top_k(
        user_factors_map=u_map_raw,
        item_ids=unique_movies.astype(np.int64),
        item_matrix=V_raw,
        train_seen_by_user=train_seen_by_user,
        test_relevant_by_user=test_relevant_by_user,
        k=10,
    )
    print(f"  + Train: {train_sec_raw:.3f}s | Peak RAM: {peak_raw / (1024**2):.2f} MB | Test RMSE: {rmse_raw:.4f}")
    print(f"  + Top-10 Ranking: Precision@10={rank_raw['precision_at_10']:.4f} | Recall@10={rank_raw['recall_at_10']:.4f} | NDCG@10={rank_raw['ndcg_at_10']:.4f} ({rank_raw['ranking_gen_sec']:.2f}s)")

    # --- Baseline 2: Mean-Centered TruncatedSVD (User-bias Adjusted) ---
    print("\n>>> [Baseline 2] Scikit-learn Mean-Centered TruncatedSVD (Trừ trung bình người dùng — Công bằng hơn)")
    tracemalloc.start()
    t0 = time.perf_counter()
    global_mean = float(train_pdf["rating"].mean())
    user_means = train_pdf.groupby("userId")["rating"].mean().to_dict()
    user_bias_arr = np.array([user_means[int(uid)] for uid in unique_users], dtype=np.float64)
    centered_vals = (train_vals - user_bias_arr[train_rows]).astype(np.float32)

    R_centered = csr_matrix((centered_vals, (train_rows, train_cols)), shape=(n_users, n_movies), dtype=np.float32)
    svd_mc = TruncatedSVD(n_components=rank, algorithm="randomized", n_iter=7, random_state=42)
    U_mc = svd_mc.fit_transform(R_centered).astype(np.float64)
    V_mc = svd_mc.components_.T.astype(np.float64)
    train_sec_mc = round(time.perf_counter() - t0, 3)
    _, peak_mc = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    preds_mc = np.clip(user_bias_arr[test_u_idx] + np.sum(U_mc[test_u_idx] * V_mc[test_m_idx], axis=1), 0.5, 5.0)
    rmse_mc = round(float(np.sqrt(np.mean((test_actual - preds_mc) ** 2))), 4)

    u_map_mc = {int(uid): U_mc[idx] for uid, idx in user_to_idx.items()}
    rank_mc = compute_ranking_metrics_top_k(
        user_factors_map=u_map_mc,
        item_ids=unique_movies.astype(np.int64),
        item_matrix=V_mc,
        train_seen_by_user=train_seen_by_user,
        test_relevant_by_user=test_relevant_by_user,
        k=10,
        user_bias_map={int(k): float(v) for k, v in user_means.items()},
        global_mean=global_mean,
    )
    print(f"  + Train: {train_sec_mc:.3f}s | Peak RAM: {peak_mc / (1024**2):.2f} MB | Test RMSE: {rmse_mc:.4f}")
    print(f"  + Top-10 Ranking: Precision@10={rank_mc['precision_at_10']:.4f} | Recall@10={rank_mc['recall_at_10']:.4f} | NDCG@10={rank_mc['ndcg_at_10']:.4f} ({rank_mc['ranking_gen_sec']:.2f}s)")

    return {
        "sklearn_svd_raw": {
            "model_name": "Scikit-learn TruncatedSVD (Zero-imputed)",
            "paradigm": "Single-node (Đơn máy)",
            "rank": rank,
            "train_time_sec": train_sec_raw,
            "peak_ram_mb": round(peak_raw / (1024**2), 2),
            "test_rmse": rmse_raw,
            **rank_raw,
        },
        "sklearn_svd_mean_centered": {
            "model_name": "Scikit-learn Mean-Centered TruncatedSVD",
            "paradigm": "Single-node (Đơn máy — Điều chỉnh User Bias)",
            "rank": rank,
            "train_time_sec": train_sec_mc,
            "peak_ram_mb": round(peak_mc / (1024**2), 2),
            "test_rmse": rmse_mc,
            **rank_mc,
        },
    }


def evaluate_spark_als_model(als_model, test_df, train_seen_by_user, test_relevant_by_user):
    """Đánh giá một ALSModel đã huấn luyện trên tập Test (RMSE + Precision@10 + Recall@10 + NDCG@10)."""
    t_eval = time.perf_counter()
    preds = als_model.transform(test_df)
    rmse = float(
        preds.select(F.sqrt(F.mean((F.col("rating") - F.col("prediction")) ** 2)).alias("rmse")).collect()[0]["rmse"]
    )
    rmse_eval_sec = round(time.perf_counter() - t_eval, 3)

    # Trích xuất userFactors & itemFactors (chỉ ~6.7K users x 20 và ~4.4K items x 20) để đo Top-10 Ranking chuẩn
    uf_pdf = als_model.userFactors.toPandas()
    if_pdf = als_model.itemFactors.toPandas()

    u_map = {int(uid): np.asarray(vec, dtype=np.float64) for uid, vec in zip(uf_pdf["id"], uf_pdf["features"])}
    item_ids = if_pdf["id"].to_numpy(dtype=np.int64)
    item_matrix = np.vstack(if_pdf["features"].to_numpy()).astype(np.float64)

    ranking_stats = compute_ranking_metrics_top_k(
        user_factors_map=u_map,
        item_ids=item_ids,
        item_matrix=item_matrix,
        train_seen_by_user=train_seen_by_user,
        test_relevant_by_user=test_relevant_by_user,
        k=10,
    )
    return {
        "test_rmse": round(rmse, 4),
        "rmse_eval_sec": rmse_eval_sec,
        **ranking_stats,
    }


def main():
    parser = argparse.ArgumentParser(description="P1 #2: Tuning Spark ALS (ParamGridBuilder) + Đánh giá RMSE & Top-10 Ranking")
    parser.add_argument("--ranks", type=int, nargs="+", default=[10, 20, 50], help="Lưới tham số rank (theo Đề xuất Mục 9.3: 10 20 50)")
    parser.add_argument("--regs", type=float, nargs="+", default=[0.01, 0.1, 1.0], help="Lưới tham số regParam (theo Đề xuất Mục 9.3: 0.01 0.1 1.0)")
    parser.add_argument("--max-iter", type=int, default=15, help="Số vòng lặp tối ưu ALS (mặc định: 15)")
    parser.add_argument("--relevance-threshold", type=float, default=4.0, help="Ngưỡng điểm coi là phim phù hợp (mặc định: >= 4.0 sao)")
    args = parser.parse_args()

    spark = get_spark_session("P1_ALS_ParamGrid_Tuning_And_Ranking_Eval")
    checkpoint_dir = project_root / "data" / "checkpoints_p1_tuning"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(str(checkpoint_dir))

    silver_ratings = str(project_root / "data" / "silver" / "ratings_cleaned.parquet")
    out_model_dir = str(project_root / "models" / "als_p1_tuned_model")
    out_json = project_root / "data" / "p1_model_evaluation_results.json"

    try:
        print("\n" + "=" * 72)
        print("[P1 #2] PARAMGRID TUNING (SPARK ALS) & ĐỐI SÁNH MÔ HÌNH + TOP-10 RANKING")
        print("=" * 72)

        ratings_df = spark.read.parquet(silver_ratings).select("userId", "movieId", "rating").cache()
        total_records = ratings_df.count()
        distinct_users = ratings_df.select("userId").distinct().count()
        distinct_movies = ratings_df.select("movieId").distinct().count()
        print(f"[+] Nạp tầng Silver: {total_records:,} bản ghi ({distinct_users:,} users x {distinct_movies:,} movies)")

        # Chia 80% Train_Full và 20% Test độc lập (seed=42 khớp báo cáo)
        train_df, test_df = ratings_df.randomSplit([0.8, 0.2], seed=42)
        train_df = train_df.cache()
        test_df = test_df.cache()
        train_count = train_df.count()
        test_count = test_df.count()
        ratings_df.unpersist()
        print(f"[+] Phân chia độc lập (seed=42): Train={train_count:,} (80%) | Test={test_count:,} (20%)")

        # Chuẩn bị bảng tra cứu tập đã xem trong Train và tập phù hợp (rating >= 4.0) trong Test
        train_pdf = train_df.toPandas()
        test_pdf = test_df.toPandas()

        train_seen_by_user = train_pdf.groupby("userId")["movieId"].apply(lambda s: set(map(int, s))).to_dict()
        rel_test_pdf = test_pdf[test_pdf["rating"] >= args.relevance_threshold]
        test_relevant_by_user = rel_test_pdf.groupby("userId")["movieId"].apply(lambda s: set(map(int, s))).to_dict()
        print(f"[+] Số user có ít nhất 1 phim phù hợp (>= {args.relevance_threshold}★) trong Test: {len(test_relevant_by_user):,}")

        # 1. Đánh giá 2 Baseline đơn máy (Raw SVD & Mean-Centered SVD)
        svd_results = evaluate_svd_baselines(
            train_pdf=train_pdf,
            test_pdf=test_pdf,
            train_seen_by_user=train_seen_by_user,
            test_relevant_by_user=test_relevant_by_user,
            rank=20,
        )

        # 2. Đánh giá Spark ALS cấu hình mặc định (rank=20, regParam=0.1, maxIter=15) để đối chứng trực tiếp
        print("\n>>> [Model 3] Apache Spark MLlib ALS (Cấu hình mặc định báo cáo: rank=20, reg=0.1)")
        als_default = ALS(
            rank=20,
            maxIter=args.max_iter,
            regParam=0.1,
            checkpointInterval=2,
            userCol="userId",
            itemCol="movieId",
            ratingCol="rating",
            coldStartStrategy="drop",
            nonnegative=True,
            seed=42,
        )
        t_def = time.perf_counter()
        default_model = als_default.fit(train_df)
        default_train_sec = round(time.perf_counter() - t_def, 2)
        default_eval = evaluate_spark_als_model(default_model, test_df, train_seen_by_user, test_relevant_by_user)
        print(f"  + Train: {default_train_sec:.2f}s | Test RMSE: {default_eval['test_rmse']:.4f}")
        print(f"  + Top-10 Ranking: Precision@10={default_eval['precision_at_10']:.4f} | Recall@10={default_eval['recall_at_10']:.4f} | NDCG@10={default_eval['ndcg_at_10']:.4f}")

        # 3. Dò tìm siêu tham số tối ưu bằng ParamGridBuilder + TrainValidationSplit (chỉ trên tập Train!)
        print("\n>>> [Model 4] Dò tìm siêu tham số bằng ParamGridBuilder + TrainValidationSplit (80/20 nội bộ trên Train)")
        print(f"    Lưới tìm kiếm: rank={args.ranks} x regParam={args.regs} (tổng {len(args.ranks) * len(args.regs)} cấu hình, maxIter={args.max_iter})")

        als_base = ALS(
            maxIter=args.max_iter,
            checkpointInterval=2,
            userCol="userId",
            itemCol="movieId",
            ratingCol="rating",
            coldStartStrategy="drop",
            nonnegative=True,
            seed=42,
        )
        param_grid = (
            ParamGridBuilder()
            .addGrid(als_base.rank, args.ranks)
            .addGrid(als_base.regParam, args.regs)
            .build()
        )
        evaluator = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
        tvs = TrainValidationSplit(
            estimator=als_base,
            estimatorParamMaps=param_grid,
            evaluator=evaluator,
            trainRatio=0.8,
            seed=42,
            parallelism=1,
        )

        t_grid = time.perf_counter()
        tvs_model = tvs.fit(train_df)
        grid_total_sec = round(time.perf_counter() - t_grid, 2)

        grid_summary = []
        for params, val_rmse in zip(param_grid, tvs_model.validationMetrics):
            grid_summary.append({
                "rank": int(params[als_base.rank]),
                "reg_param": float(params[als_base.regParam]),
                "max_iter": int(args.max_iter),
                "validation_rmse": round(float(val_rmse), 4),
            })
        grid_summary.sort(key=lambda x: x["validation_rmse"])

        best_model = tvs_model.bestModel
        best_rank = int(best_model.rank)
        best_reg = float(best_model._java_obj.parent().getRegParam())

        print(f"\n[✓] Hoàn tất ParamGridBuilder ({len(grid_summary)} cấu hình) trong {grid_total_sec:.2f}s:")
        for row in grid_summary:
            marker = " <-- TỐI ƯU" if (row["rank"] == best_rank and row["reg_param"] == best_reg) else ""
            print(f"    rank={row['rank']:>2} | regParam={row['reg_param']:<4} | Validation RMSE={row['validation_rmse']:.4f}{marker}")

        # Đánh giá mô hình tối ưu nhất trên tập Test 20% hoàn toàn độc lập
        tuned_eval = evaluate_spark_als_model(best_model, test_df, train_seen_by_user, test_relevant_by_user)
        print(f"\n[✓] Đánh giá cuối cùng trên tập Test 20% độc lập (rank={best_rank}, reg={best_reg}):")
        print(f"    Test RMSE={tuned_eval['test_rmse']:.4f} | Precision@10={tuned_eval['precision_at_10']:.4f} | Recall@10={tuned_eval['recall_at_10']:.4f} | NDCG@10={tuned_eval['ndcg_at_10']:.4f}")

        # Lưu mô hình tối ưu vào thư mục riêng (KHÔNG ghi đè models/als_best_model/)
        print(f"\n[*] Đang lưu mô hình P1 tối ưu tại: {out_model_dir}")
        best_model.write().overwrite().save(out_model_dir)

        payload = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "dataset_info": {
                "total_silver_records": int(total_records),
                "distinct_users": int(distinct_users),
                "distinct_movies": int(distinct_movies),
                "train_records": int(train_count),
                "test_records": int(test_count),
                "relevance_threshold": float(args.relevance_threshold),
                "eval_users_with_relevant_test_items": int(len(test_relevant_by_user)),
                "split_note": "Test 20% hoàn toàn độc lập; ParamGridBuilder dùng TrainValidationSplit 80/20 nội bộ trên Train 80%.",
            },
            "param_grid_search": {
                "method": "Spark MLlib ParamGridBuilder + TrainValidationSplit (trainRatio=0.8)",
                "ranks_tested": args.ranks,
                "reg_params_tested": args.regs,
                "max_iter": args.max_iter,
                "total_grid_time_sec": grid_total_sec,
                "best_params": {"rank": best_rank, "reg_param": best_reg, "max_iter": args.max_iter},
                "saved_model_path": "models/als_p1_tuned_model",
                "validation_results": grid_summary,
            },
            "models": {
                **svd_results,
                "spark_als_default": {
                    "model_name": "Apache Spark MLlib ALS (Mặc định: rank=20, λ=0.1)",
                    "paradigm": "Distributed (Hệ phân tán)",
                    "rank": 20,
                    "reg_param": 0.1,
                    "max_iter": args.max_iter,
                    "train_time_sec": default_train_sec,
                    **default_eval,
                },
                "spark_als_tuned": {
                    "model_name": f"Apache Spark MLlib ALS (Tối ưu ParamGrid: rank={best_rank}, λ={best_reg})",
                    "paradigm": "Distributed (Hệ phân tán — ParamGridBuilder)",
                    "rank": best_rank,
                    "reg_param": best_reg,
                    "max_iter": args.max_iter,
                    "grid_search_total_sec": grid_total_sec,
                    **tuned_eval,
                },
            },
        }

        out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"[✓] Đã lưu toàn bộ kết quả đánh giá P1 #2 tại: {out_json}")

        train_df.unpersist()
        test_df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
