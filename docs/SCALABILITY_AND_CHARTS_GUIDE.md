# Hướng dẫn & Kết quả Thực nghiệm: Đường cong Scalability (1M → 25M) & Bộ Biểu đồ Báo cáo

> **Đối tượng đọc:** Toàn bộ thành viên Nhóm 7 (đặc biệt dành cho thành viên viết **Báo cáo cuối kỳ Word/PDF** và thiết kế **Slide thuyết trình**).  
> **Bám sát tài liệu:** Báo cáo tiến độ (Mục 2.2, Mục 5.2 — *Mở rộng toàn phần 25M & đo đường cong Scalability*) và Đề xuất đề tài (Mục 9.2, Mục 9.5).  
> **Nguyên tắc an toàn:** Hoàn toàn độc lập (**0 tệp code cũ bị chỉnh sửa**).  
> **Tệp script mới:**  
> - Thực nghiệm Scalability: `src/batch/scalability_benchmark.py` → `data/scalability_results.json`  
> - Sinh bộ 7 biểu đồ PNG 300 DPI: `src/utils/generate_report_charts.py` → `docs/charts/*.png`

---

## 1. Thống kê Quy mô Toàn phần 25M Thực tế (Bronze vs Silver — Ngưỡng $\ge 150$ lượt/phim)

Số liệu đo đạc trực tiếp trên toàn bộ tệp gốc `data/bronze/ratings.csv` (thời gian làm sạch & lọc: `35,09 giây`):

| Chỉ số Đo lường | Tập Thô Hợp lệ (Bronze 25M) | Sau Lọc Ngưỡng ($\ge 150$ lượt/phim) | Mức độ Thay đổi |
| :--- | ---: | ---: | :--- |
| **Tổng lượt đánh giá** | **25.000.095** | **24.270.600** | **Giữ lại 97,08%** dữ liệu cốt lõi |
| **Số lượng đầu phim** | **59.047 phim** | **8.916 phim** | **Loại bỏ 84,90%** phim nhiễu thưa |
| **Số người dùng tương tác** | **162.541 users** | **162.540 users** | **Bảo toàn 99,999%** người dùng |

---

## 2. Kết quả Đường cong Khả năng Mở rộng (Scalability Curve: 1M → 5M → 10M → Full 25M)

Thiết lập công bằng trên cùng tập 25M đã lọc (lấy mẫu ngẫu nhiên đều `seed=42`, chia 80% Train / 20% Test độc lập, `rank = 20`, `maxIter = 10`, `regParam = 0.1`, `checkpointInterval = 2`, chế độ lưu trữ `MEMORY_AND_DISK` với giới hạn chỉ `5 GB` Driver Heap):

### 2.1. Apache Spark MLlib ALS (Hệ phân tán — `MEMORY_AND_DISK` spill-to-disk)

| Quy mô dữ liệu | Số dòng thực tế | Số User × Phim | Phân vùng | Thời gian Train | Thời gian Eval | Thông lượng (rows/s) | Test RMSE ↓ |
| :--- | ---: | :---: | :---: | :---: | :---: | ---: | :---: |
| **1M** | 1.000.000 | 140.486 × 8.916 | 8 | **24,62 s** | 3,10 s | 32.509 | 1,0949 |
| **5M** | 5.000.000 | 159.009 × 8.916 | 16 | **68,99 s** | 3,05 s | 57.991 | 0,8650 |
| **10M** | 10.000.000 | 159.208 × 8.916 | 16 | **77,43 s** | 4,31 s | 103.319 | 0,8238 |
| **Full 25M** | **24.270.600** | **162.540 × 8.916** | 16 | **182,14 s (~3,0 phút)** | 58,20 s | **106.598** | **0,8087** |

### 2.2. Đối chứng Đơn máy — Scikit-learn Mean-Centered TruncatedSVD (`rank = 20`)

| Quy mô dữ liệu | Kích thước ma trận CSR | Dựng ma trận | Fit SVD | Tổng thời gian | Peak Python RAM | Test RMSE ↓ |
| :--- | :---: | :---: | :---: | :---: | ---: | :---: |
| **1M** | 132.789 × 8.915 | 0,08 s | 1,05 s | 2,96 s | **112,5 MB** | 1,0374 |
| **5M** | 158.131 × 8.916 | 0,31 s | 1,42 s | 4,14 s | **364,0 MB** | 0,9633 |
| **10M** | 159.170 × 8.916 | 0,72 s | 2,50 s | 6,01 s | **670,1 MB** | 0,9381 |
| **Full 25M** | **162.539 × 8.916** | 1,84 s | 5,42 s | 9,43 s | **1.157,1 MB (~1,16 GB)** | **0,8954** |

### 2.3. Ba kết luận Khoa học cực mạnh cho Báo cáo & Thuyết trình
1. **Khả năng mở rộng vượt trội (Sub-linear Scaling):** Khi dữ liệu tăng gấp **24,27 lần** (từ 1M lên 24,27M dòng), thời gian huấn luyện Spark ALS chỉ tăng **7,40 lần** (từ `24,62 s` lên `182,14 s` — chỉ hơn **3 phút**!), và thông lượng xử lý tăng gấp **3,28 lần** (từ `32.509` lên **`106.598` bản ghi/giây**) nhờ chi phí khởi tạo JVM/block được phân bổ đều trên dữ liệu lớn.
2. **Chất lượng mô hình cải thiện rõ rệt khi có Big Data:** Càng nhiều dữ liệu, ma trận càng bớt thưa → `Test RMSE` của Spark ALS giảm mạnh và đều đặn: **`1,0949` (1M) → `0,8650` (5M) → `0,8238` (10M) → `0,8087` (Full 25M)** — vượt trội **9,7%** về sai số so với ngay cả Mean-Centered SVD trên cùng 24,27M dòng (`0,8954`).
3. **Ổn định bộ nhớ & Phân tích trung thực về giới hạn đơn máy:**
   - Với `StorageLevel.MEMORY_AND_DISK` và `checkpointInterval = 2`, Spark ALS hoàn thành trọn vẹn **24,27 triệu dòng chỉ trong 5 GB Driver Heap** mà không bị `StackOverflowError` hay tràn RAM.
   - Bên đơn máy, nhờ nén `csr_matrix(float32)` và lọc trước còn 8.916 phim, `Mean-Centered SVD` vẫn chạy xong trên máy 32 GB RAM, nhưng **Peak Python RAM tăng tuyến tính gấp 10,3 lần** (từ `112,5 MB` lên `1.157,1 MB` chỉ riêng bước SVD, chưa tính DataFrame gốc) và hoàn toàn không có khả năng chia tải ngang (horizontal scaling) hay spill-to-disk — khi quy mô tăng lên hàng trăm triệu bản ghi hoặc giữ nguyên 62.000 phim chưa lọc, kiến trúc đơn máy sẽ chạm trần RAM vật lý.

---

## 3. Danh mục Bộ 7 Biểu đồ Chuẩn Báo cáo (300 DPI PNG tại `docs/charts/`)

Thành viên làm Báo cáo Word / Slide PowerPoint có thể **kéo thả trực tiếp** 7 ảnh PNG sắc nét dưới đây vào từng chương tương ứng:

| Tệp ảnh PNG (`docs/charts/`) | Chương báo cáo nên chèn | Nội dung thể hiện |
| :--- | :--- | :--- |
| `01_storage_and_query_benchmark_25m.png` | Chương Lưu trữ & Benchmark | So sánh công bằng 25M vs 25M: Dung lượng (`-76,95%`) & 4 truy vấn (`3,23x` → `43,27x` Partition Pruning). |
| `02_partition_tuning_4_8_16_24.png` | Chương Tối ưu Spark | Thực nghiệm 4, 8, 16, 24 partitions (GroupBy & ALS Train) chứng minh Over-partitioning trên 1M & vai trò AQE. |
| `03_gold_audit_seen_leakage.png` | Chương Tầng Gold Serving | Kiểm toán Gold cũ (`14,62%` phim đã xem bị rò rỉ) vs Gold P1 tối ưu (`0,00%` rò rỉ, 100% đủ Top-10). |
| `04_paramgrid_heatmap_als.png` | Chương Tối ưu Siêu tham số | Heatmap 3×3 của `ParamGridBuilder` (Overfit `λ=0.01`, Tối ưu `rank=50, λ=0.1` đạt `0,8141`, Underfit `λ=1.0`). |
| `05_model_comparison_rmse_and_ranking.png` | Chương Đánh giá Mô hình | Đối sánh 4 mô hình (Raw SVD, Mean-Centered SVD, ALS Default, ALS Tuned) trên `Test RMSE` & `Precision@10 / Recall@10 / NDCG@10`. |
| `06_scalability_curve_1m_to_25m.png` | Chương Khả năng Mở rộng | Đường cong Scalability `1M → 5M → 10M → 24,27M`: Thời gian & RMSE Spark ALS + Mức tăng Peak RAM của SVD đơn máy. |
| `07_streaming_trending_movies.png` | Chương Speed Layer Streaming | Top 10 phim thịnh hành (1.764 sự kiện hợp lệ) & độ trễ micro-batch (`5,14s → 2,21s → 1,97s < ngưỡng trigger 3,0s`). |

---

## 4. Hướng dẫn chạy lại (Dành cho thành viên kỹ thuật)

```powershell
# 1. Chạy lại toàn bộ thực nghiệm Scalability 1M -> 25M (~5–6 phút):
python -u src/batch/scalability_benchmark.py --driver-memory 5g

# 2. Hoặc chạy tiếp các mốc chưa hoàn thành (nếu bị gián đoạn):
python -u src/batch/scalability_benchmark.py --resume --driver-memory 5g

# 3. Sinh lại toàn bộ 7 biểu đồ 300 DPI vào docs/charts/:
python src/utils/generate_report_charts.py
```
