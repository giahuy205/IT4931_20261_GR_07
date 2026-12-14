# Hệ thống Gợi ý Phim Cá nhân hóa Quy mô lớn - Apache Spark (MovieLens 25M)

> **Học phần:** IT4931 - Lưu trữ và Xử lý Dữ liệu Lớn (Đại học Bách Khoa Hà Nội - HUST)  
> **Nhóm thực hiện:** Nhóm 7  
> **Thành viên:**  
> - **Dương Gia Huy** - 20236035 (Nhóm trưởng)  
> - **Nguyễn Nhật Linh** - 20236040  
> - **Nguyễn Chí Đức** - 20235042  
> - **Nguyễn Khoa Bằng** - 20230016  

📄 **Tài liệu & Báo cáo trong Repo:**
* [Báo cáo Cuối kỳ Dự án Big Data](./docs/%5BNH%C3%93M%207%5D%20B%C3%81O%20C%C3%81O%20CU%E1%BB%90I%20K%E1%BB%B2%20D%E1%BB%B0%20%C3%81N%20BIG%20DATA.md)
* [Báo cáo Tiến độ Giữa kỳ (Markdown)](./docs/%5BNH%C3%93M%207%5D%20B%C3%81O%20C%C3%81O%20TI%E1%BA%BEN%20%C4%90%E1%BB%98%20D%E1%BB%B0%20%C3%81N%20BIG%20DATA.md) | [Bản Word (.docx)](./docs/%5BNH%C3%93M%207%5D%20B%C3%81O%20C%C3%81O%20TI%E1%BA%BEN%20%C4%90%E1%BB%98%20D%E1%BB%B0%20%C3%81N%20BIG%20DATA.docx)
* [Tài liệu Thiết kế Dự án](./docs/%5BNH%C3%93M%207%5D%20PROJECT%20BIG%20DATA.md)
* [Nhật ký Streaming & Web Demo](./docs/CHANGELOG_STREAMING_AND_WEB.md) | [Hướng dẫn Spark Streaming](./docs/STREAMING_SPEED_LAYER_GUIDE.md)

---

## 1. Kiến trúc Hệ thống

Hệ thống kết hợp **Kiến trúc Hồ dữ liệu Phân tầng Medallion (Bronze – Silver – Gold)** và **Kiến trúc Xử lý Kép (Batch Layer + Speed Layer)**:

* **Batch Layer (`src/batch/`):**
  * **Bronze:** Dữ liệu CSV gốc từ MovieLens 25M (`ratings.csv`, `movies.csv`, `tags.csv`, `links.csv`, `genome-*`).
  * **Silver:** Làm sạch lược đồ (`schemas.py`), trích xuất năm phát hành (`Regex`), chuẩn hóa mảng thể loại, lọc ngưỡng phổ biến (`>= 30` cho mẫu 1M, `>= 150` cho full 25M), lưu **Parquet Snappy** phân vùng theo `rating_year`.
  * **Gold:** Sinh Top-10 gợi ý cá nhân hóa bằng **Spark MLlib ALS** (`user_recommendations_top10.parquet`), kèm bản tối ưu **P1** dùng `cache()` + `F.broadcast()` + `left_anti` lọc 100% phim đã xem (`data/gold_p1/user_recommendations_top10_unseen.parquet`).
* **Speed Layer (`src/streaming/`):**
  * Bộ mô phỏng luồng sự kiện `data_producer.py` ghi micro-batch CSV nguyên tử vào `data/streaming_inputs/`.
  * Job **Apache Spark Structured Streaming** (`trending_stream_job.py`) thực hiện Stream Validation, **Watermark 10 phút**, **Sliding Window 10 phút trượt 2 phút**, xuất bảng `data/gold_streaming/trending_movies.parquet` và snapshot `trending_latest.json`.
* **Lớp Phục vụ & Giao diện (`src/dashboard/` & `src/web/` + `frontend/`):**
  * **Streamlit Dashboard (`src/dashboard/app_week4.py`):** Giao diện 6 tab phục vụ báo cáo tiến độ, trực quan hóa EDA, benchmark lưu trữ, đối sánh mô hình và demo gợi ý.
  * **Ứng dụng Web Demo (`src/web/` + `frontend/`):** Backend **FastAPI** + Frontend **React/Vite** giao diện Netflix-style (Top Navbar, Full-bleed Billboard Hero, các hàng chủ đề *"Vì bạn đã thích..."* tính Cosine Similarity trên `itemFactors` & theo thể loại), tích hợp **ALS Folding-in** (`< 1 ms`), Onboarding chọn thể loại & tự chấm 1–5★, Modal xem nội dung chính + tag cộng đồng + *"Phim tương tự"*, tìm kiếm pre-index tốc độ cao, lưu hồ sơ/đánh giá tại `data/user_app.sqlite3`, và theo dõi Top phim thịnh hành `LIVE` / `Snapshot cuối`.

---

## 2. Kết quả Thực nghiệm Định lượng Nổi bật

### 2.1. Benchmark Lưu trữ Công bằng 1-1 trên Full 25M (`25.000.095` dòng — `data/benchmark_fair_results.json`)
* **Dung lượng đĩa:** Giảm **76,95%** từ **646,84 MB** (CSV) xuống **149,12 MB** (Parquet Snappy, tỷ lệ nén **4,34x**). *(Trên mẫu Silver 1M: giảm 97,83% xuống 14,03 MB).*
* **Tốc độ Truy vấn (Trung vị 3 lần chạy có Warm-up):**
  * Full Scan & Count: **Nhanh hơn 3,23x** (`0,852s` vs `2,756s`).
  * Column Pruning (GroupBy `movieId`): **Nhanh hơn 3,34x** (`2,192s` vs `7,311s`).
  * Predicate Pushdown (`rating >= 4.5`): **Nhanh hơn 12,63x** (`0,418s` vs `5,281s`).
  * Partition Pruning (`rating_year == 2018`): **Nhanh hơn 43,27x** (`0,218s` vs `9,433s`).

### 2.2. Tối ưu Tầng Gold & Khảo sát Phân vùng (`data/p1_partition_benchmark.json`)
* **Kiểm toán rò rỉ phim đã xem:** Ở bản Gold cũ có **14,62%** (`7.312 / 50.000` dòng) phim đã xem lọt vào Top-10; bản tối ưu P1 với `left_anti` join + `broadcast` đạt **0,00%** rò rỉ (`5.000 / 5.000` users đủ 10 phim mới).
* **Khảo sát phân vùng (`4 / 8 / 16 / 24` partitions trên 911.285 dòng):** `4 partitions` cho thời gian tốt nhất (`10,18s` train ALS, `0,167s` GroupBy median), tránh chi phí *over-partitioning*.

### 2.3. Tối ưu Siêu tham số & Đối sánh Mô hình (`data/p1_model_evaluation_results.json`)
Quét lưới `ParamGridBuilder` + `TrainValidationSplit` trên 9 tổ hợp (`rank ∈ {10, 20, 50} × regParam ∈ {0.01, 0.1, 1.0}`) và kiểm thử độc lập trên tập Test 20% (`182.393` dòng):

| Mô hình | Test RMSE | Precision@10 | Recall@10 | NDCG@10 | Thời gian Train |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Scikit-learn TruncatedSVD (Zero-imputed, `rank=20`) | 2,6898 | 0,2331 | 0,2293 | 0,3197 | 0,256s |
| Scikit-learn Mean-Centered TruncatedSVD (`rank=20`) | 0,8917 | 0,1621 | 0,1409 | 0,2178 | 0,224s |
| Spark MLlib ALS (Mặc định `rank=20, λ=0,1`) | 0,8091 | 0,0309 | 0,0317 | 0,0335 | 15,23s |
| **Spark MLlib ALS (Tối ưu `rank=50, λ=0,1`)** | **0,8067** | **0,0372** | **0,0381** | **0,0412** | Grid: 241,98s |

### 2.4. Khả năng Mở rộng 1M → Full 25M (`data/scalability_results.json`)
* Tập toàn phần sau lọc ngưỡng `>= 150`: **24.270.600 bản ghi** (`162.540` users × `8.916` movies, giữ lại `97,08%` tương tác).
* **Spark MLlib ALS** (`rank=20, maxIter=10, checkpointInterval=2, 5 GB Driver Heap`) hoàn thành Full 25M trong **182,14s (~3 phút)** train (`240,34s` gồm eval), thông lượng **106.597,5 dòng/giây**, **Test RMSE = 0,8087** (từ `1,0949` ở mốc 1M).

### 2.5. ALS Folding-in & Speed Layer
* **ALS Folding-in (`src/web/als_folding_in.py`):** Giải nghiệm hồi quy Ridge trên CPU mất **`< 1 ms`** (~`0,06 ms` sau warm-up).
* **Spark Structured Streaming (`data/gold_streaming/trending_latest.json`):** Xử lý micro-batch trong **~1,97 giây** (`1.967,7 ms`), lọc 100% bản ghi lỗi, cập nhật Top phim thịnh hành theo cửa sổ trượt 10 phút / 2 phút.

---

## 3. Cài đặt Môi trường

* **Yêu cầu:**
  * Python 3.10+ (đã kiểm thử trên Python 3.14)
  * Java OpenJDK 21 (mặc định tìm tại `C:\Program Files\Java\jdk-21.0.12.1`)
  * Windows Hadoop native binaries (`hadoop/bin/winutils.exe`, `hadoop.dll` — đã kèm sẵn trong repo)
  * Node.js & npm (nếu chạy giao diện React tại `frontend/`)
* **Cài đặt thư viện:**
  ```powershell
  pip install -r requirements.txt
  pip install -r requirements-web.txt
  cd frontend
  npm install
  ```

---

## 4. Hướng dẫn Chạy Dự án

### 4.1. Luồng Batch Core (Bronze → Silver → Gold)
```powershell
# Bước 1: Tải và giải nén MovieLens 25M vào data/bronze/
python src/batch/1_download_data.py

# Bước 2: Làm sạch & tinh lọc dữ liệu sang tầng Silver (Parquet Snappy)
python src/batch/2_bronze_to_silver.py --sample --min-ratings 30   # Mẫu 1M dòng
# Hoặc toàn bộ 25M dòng:
python src/batch/2_bronze_to_silver.py --min-ratings 150

# Bước 3: Huấn luyện Spark ALS, đối sánh Scikit-learn SVD & xuất tầng Gold
python src/batch/3_train_and_compare_models.py --sample-size 1000000
# Hoặc chạy Spark ALS trên toàn bộ 25M dòng:
python src/batch/3_train_and_compare_models.py --full
```

### 4.2. Các Script Thực nghiệm, Benchmark & Biểu đồ Báo cáo
```powershell
# Benchmark lưu trữ & truy vấn (bản cơ bản và bản công bằng 1-1 trên 25M)
python src/benchmark/benchmark_csv_vs_parquet.py
python src/benchmark/benchmark_fair_csv_vs_parquet.py

# P1: Tối ưu tầng Gold (left_anti unseen) & Benchmark 4/8/16/24 partitions
python src/batch/p1_optimized_gold_and_partitions.py

# P1: Dò tìm siêu tham số ParamGridBuilder & đánh giá Precision/Recall/NDCG@10
python src/batch/p1_tuning_and_ranking_eval.py

# Thực nghiệm Scalability Curve (1M -> 5M -> 10M -> Full 25M)
python -u src/batch/scalability_benchmark.py

# Sinh lại 7 biểu đồ PNG 300 DPI vào docs/charts/
python src/utils/generate_report_charts.py
```

### 4.3. Speed Layer (Spark Structured Streaming)
```powershell
# Terminal 1: Khởi chạy job Spark Streaming (trigger mỗi 3 giây)
python -u src/streaming/trending_stream_job.py --trigger-seconds 3

# Terminal 2: Chạy bộ phát sự kiện đánh giá phim giả lập
python -u src/streaming/data_producer.py --batches 0 --batch-size 250 --interval 3
```
*(Có thể dùng `--available-now` cho `trending_stream_job.py` và `--batches 5` cho `data_producer.py` để test 1 lượt).*

### 4.4. Dashboard Báo cáo Streamlit (6 Tabs)
```powershell
python -m streamlit run src/dashboard/app_week4.py
# Hoặc thông qua entrypoint: python -m streamlit run src/dashboard/app.py
```
Truy cập tại: `http://localhost:8501`

### 4.5. Ứng dụng Web Demo Tương tác (FastAPI + React/Vite)
```powershell
# Terminal 1: Khởi chạy FastAPI Backend (cổng 8000)
python -m uvicorn src.web.api:app --reload --port 8000

# Terminal 2: Khởi chạy React/Vite Frontend (cổng 5173)
cd frontend
npm run dev
```
Truy cập tại: `http://localhost:5173`

> **Lưu ý tương thích Windows Smart App Control:** Trong [parquet_loader.py](./src/web/parquet_loader.py), Backend ưu tiên `pandas.read_parquet`; nếu Windows Smart App Control chặn nạp DLL `.pyd` của `pyarrow`/`fastparquet` (`ImportError`), hệ thống tự động dùng **Apache Spark (Java)** đọc Parquet (tắt Arrow) và lưu đệm vào `data/web_cache/*.pkl` để các lần khởi động/reload tiếp theo tải tức thì (~0,13s) và tự làm mới khi tệp Parquet gốc thay đổi.

---

## 5. Cấu trúc Thư mục Dự án

```text
.
├── data/
│   ├── bronze/                               # Dữ liệu thô gốc MovieLens 25M (CSV)
│   ├── silver/                               # Dữ liệu sạch Parquet Snappy (phân vùng theo rating_year)
│   ├── gold/                                 # user_recommendations_top10.parquet
│   ├── gold_streaming/                       # trending_movies.parquet & trending_latest.json
│   ├── web_cache/                            # Bộ đệm tự động tạo khi fallback Spark cho Web API
│   ├── streaming_inputs/ & streaming_checkpoint/
│   ├── benchmark_results.json                # Benchmark lưu trữ (mẫu Silver)
│   ├── benchmark_fair_results.json           # Benchmark công bằng 1-1 trên 25M dòng
│   ├── model_comparison_results.json         # Đối sánh Spark ALS vs Sklearn SVD (1M)
│   ├── p1_partition_benchmark.json           # Kiểm toán Gold P1 & Benchmark 4/8/16/24 partitions
│   ├── p1_model_evaluation_results.json      # ParamGridBuilder & Precision/Recall/NDCG@10
│   └── scalability_results.json              # Đường cong mở rộng 1M -> 5M -> 10M -> Full 25M
├── docs/
│   ├── charts/                               # 7 biểu đồ PNG 300 DPI phục vụ báo cáo & slide
│   ├── [NHÓM 7] BÁO CÁO CUỐI KỲ DỰ ÁN BIG DATA.md
│   ├── [NHÓM 7] BÁO CÁO TIẾN ĐỘ DỰ ÁN BIG DATA.md & .docx
│   ├── [NHÓM 7] PROJECT BIG DATA.md
│   └── CHANGELOG_*.md, *_GUIDE.md            # Nhật ký kỹ thuật và hướng dẫn từng module
├── frontend/                                 # React + Vite Web Demo UI (5 màn hình)
├── hadoop/bin/                               # winutils.exe & hadoop.dll cho Windows
├── models/als_best_model/                    # Trọng số mô hình Spark ALS đã lưu
├── src/
│   ├── common/
│   │   ├── spark_session.py                  # Cấu hình SparkSession (10GB RAM, 24 partitions, AQE, Kryo)
│   │   └── schemas.py                        # StructType tường minh cho các bảng dữ liệu
│   ├── batch/
│   │   ├── 1_download_data.py                # Tải & giải nén MovieLens 25M
│   │   ├── 2_bronze_to_silver.py             # ETL làm sạch, tách năm/thể loại & lưu Silver Parquet
│   │   ├── 3_train_and_compare_models.py     # Huấn luyện ALS, đối sánh SVD & xuất Gold
│   │   ├── p1_optimized_gold_and_partitions.py # Tối ưu Gold (left_anti) & benchmark partitions
│   │   ├── p1_tuning_and_ranking_eval.py     # ParamGridBuilder + TrainValidationSplit + Ranking@10
│   │   └── scalability_benchmark.py          # Benchmark khả năng mở rộng 1M -> 25M
│   ├── benchmark/
│   │   ├── benchmark_csv_vs_parquet.py       # Đo hiệu năng lưu trữ & truy vấn cơ bản
│   │   └── benchmark_fair_csv_vs_parquet.py  # Đo công bằng 1-1 trên toàn bộ 25.000.095 dòng
│   ├── streaming/
│   │   ├── data_producer.py                  # Bộ phát sự kiện micro-batch CSV nguyên tử
│   │   └── trending_stream_job.py            # Spark Structured Streaming (Watermark + Sliding Window)
│   ├── web/
│   │   ├── api.py                            # FastAPI service cho Web Demo
│   │   ├── als_folding_in.py                 # ALS Folding-in (< 1 ms) & Item Cosine Similarity
│   │   ├── movie_details_service.py          # Nội dung chính (on-demand + SQLite cache) & Top tags Silver
│   │   ├── onboarding_and_streaming.py       # Chọn thể loại Onboarding & đọc snapshot Streaming
│   │   ├── parquet_loader.py                 # Nạp Parquet với fallback tự động sang Spark + cache
│   │   ├── poster_service.py                 # Tra cứu & cache poster IMDb theo nhu cầu
│   │   └── README.md
│   ├── dashboard/
│   │   ├── app_week4.py                      # Dashboard Streamlit báo cáo 6 tabs
│   │   └── app.py                            # Entrypoint Dashboard
│   └── utils/
│       ├── generate_report_charts.py         # Sinh 7 biểu đồ PNG từ kết quả thực nghiệm
│       └── export_report.py, docx_to_pdf.ps1
├── requirements.txt
├── requirements-web.txt
└── README.md
