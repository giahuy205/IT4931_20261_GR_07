# Nhật ký Thay đổi & Đối soát Code (Gói nâng cấp P1)

> **Xác nhận tuân thủ nguyên tắc:**  
> Trong toàn bộ gói **P1**, có **0 tệp code cũ bị chỉnh sửa** (`0 modified files` trên toàn bộ mã nguồn dự án).  
> Toàn bộ tính năng P1 được xây dựng dưới dạng **script độc lập**, lưu kết quả vào **thư mục/tệp đầu ra riêng**, và đi kèm tài liệu hướng dẫn dễ đọc cho cả thành viên kỹ thuật lẫn thành viên viết báo cáo.

---

## 1. Bảng Đối soát Bám sát Tài liệu Đề xuất Đề tài & Báo cáo Tiến độ

| Yêu cầu trong Google Docs (Đề xuất / Báo cáo) | Tệp thực thi P1 tương ứng | Đầu ra đã kiểm chứng |
| :--- | :--- | :--- |
| **Đề xuất Mục 9.5 & Tuần 7:** Sinh Top-10 phim gợi ý, **loại bỏ 100% phim đã xem** + tối ưu Spark (`cache`, `broadcast`, `left_anti`) | `src/batch/p1_optimized_gold_and_partitions.py` | `data/gold_p1/user_recommendations_top10_unseen.parquet` *(giảm rò rỉ phim đã xem từ **14,62% → 0,00%**)* |
| **Đề xuất Mục 9.5 & Tuần 8:** Thử nghiệm các cấu hình phân vùng Spark (**4, 8, 16, 24 partitions**) đo thời gian truy vấn & huấn luyện | `src/batch/p1_optimized_gold_and_partitions.py` | `data/p1_partition_benchmark.json` *(4 partitions nhanh nhất trên 1M dòng: 10,18s train vs 80,67s ở 24 partitions)* |
| **Báo cáo Mục 5.2 & Đề xuất Mục 9.3:** Tối ưu siêu tham số Spark ALS bằng **`ParamGridBuilder`** (`rank ∈ {10,20,50}`, `reg ∈ {0.01,0.1,1.0}`) không rò rỉ tập Test | `src/batch/p1_tuning_and_ranking_eval.py` | `models/als_p1_tuned_model/` & `data/p1_model_evaluation_results.json` *(tối ưu tại `rank=50, reg=0.1`, Test RMSE = **0,8067**)* |
| **Đề xuất Mục 9.4:** Đánh giá đầy đủ **`RMSE`, `Precision@10`, `Recall@10`**, bổ sung **`NDCG@10`** và đối sánh công bằng thêm **Mean-Centered SVD** | `src/batch/p1_tuning_and_ranking_eval.py` | `data/p1_model_evaluation_results.json` *(đầy đủ 4 mô hình trên 6.583 users độc lập)* |

---

## 2. Danh sách Tệp tạo mới trong Gói P1

| Tệp mới | Vai trò |
| :--- | :--- |
| `src/batch/p1_optimized_gold_and_partitions.py` | Script xuất tầng Gold P1 (`left_anti` + `cache` + `broadcast`) và benchmark phân vùng 4/8/16/24 partitions. |
| `src/batch/p1_tuning_and_ranking_eval.py` | Script `ParamGridBuilder` + `TrainValidationSplit`, đánh giá 2 biến thể SVD & 2 biến thể Spark ALS trên RMSE, Precision@10, Recall@10, NDCG@10. |
| `data/gold_p1/user_recommendations_top10_unseen.parquet` | Bảng Gold Top-10 mới đảm bảo 5.000/5.000 users có đủ 10 phim chưa xem (0% trùng lặp). |
| `data/p1_partition_benchmark.json` | Số liệu thực nghiệm kiểm toán Gold + hiệu năng 4/8/16/24 partitions. |
| `data/p1_model_evaluation_results.json` | Số liệu 9 tổ hợp `ParamGridBuilder` + bảng đối sánh 4 mô hình (RMSE & Top-10 Ranking). |
| `models/als_p1_tuned_model/` | Trọng số mô hình Spark ALS tốt nhất sau `ParamGridBuilder` (`rank=50, regParam=0.1`). |
| `docs/P1_OPTIMIZATION_AND_PARTITIONS_GUIDE.md` | Tài liệu giải thích & bảng số liệu sẵn sàng đưa vào báo cáo cho P1 #1. |
| `docs/P1_TUNING_AND_RANKING_METRICS_GUIDE.md` | Tài liệu giải thích & bảng số liệu sẵn sàng đưa vào báo cáo cho P1 #2. |
| `docs/CHANGELOG_P1_MODIFICATIONS.md` | Tệp đối soát tổng hợp này. |

---

## 3. Lưu ý cho Nhóm (Khi muốn áp dụng Gold P1 / Model P1 vào Web Demo hoặc giữ bản cũ)

- **Hiện tại (Mặc định an toàn):** Web Demo (`src/web/api.py`), Dashboard Streamlit (`src/dashboard/app_week4.py`), `data/gold/` và `models/als_best_model/` vẫn chạy ổn định trên dữ liệu gốc như cũ — không có bất kỳ rủi ro xung đột nào.
- **Nếu nhóm muốn Web Demo đọc thẳng tầng Gold P1 (0% phim đã xem) hoặc mô hình `rank=50`:** Chỉ cần đổi 1 dòng đường dẫn trong `src/web/api.py` (`GOLD = ROOT / "data" / "gold_p1" / "user_recommendations_top10_unseen.parquet"`) và/hoặc `src/web/als_folding_in.py` (`MODEL_DIR = ROOT / "models" / "als_p1_tuned_model"`).
