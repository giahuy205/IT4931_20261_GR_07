# BÁO CÁO CUỐI KỲ ĐỒ ÁN MÔN HỌC
## LƯU TRỮ VÀ XỬ LÝ DỮ LIỆU LỚN (IT4931)

---

**TRƯỜNG CÔNG NGHỆ THÔNG TIN VÀ TRUYỀN THÔNG — ĐẠI HỌC BÁCH KHOA HÀ NỘI (HUST)**  
**ĐỀ TÀI:** XÂY DỰNG HỆ THỐNG GỢI Ý PHIM CÁ NHÂN HÓA QUY MÔ LỚN TRÊN NỀN TẢNG APACHE SPARK (*DISTRIBUTED MOVIE RECOMMENDATION SYSTEM — MOVIELENS 25M*)  
**NHÓM THỰC HIỆN:** NHÓM 7  

| STT | Họ và tên | Mã số sinh viên | Vai trò |
| :-: | :--- | :---: | :--- |
| 1 | **Dương Gia Huy** | 20236035 | Nhóm trưởng |
| 2 | **Nguyễn Nhật Linh** | 20236040 | Thành viên |
| 3 | **Nguyễn Chí Đức** | 20235042 | Thành viên |
| 4 | **Nguyễn Khoa Bằng** | 20230016 | Thành viên |

**Kho mã nguồn GitHub:** `https://github.com/giahuy205/IT4931_20261_GR_07`

---

## TÓM TẮT ĐIỀU HÀNH (EXECUTIVE SUMMARY)

Đồ án thiết kế, triển khai và đánh giá định lượng một **Hệ thống Gợi ý Phim Cá nhân hóa Quy mô lớn** trên bộ dữ liệu **MovieLens 25M** (hơn 25 triệu lượt đánh giá, 162.541 người dùng, 59.047 đầu phim) dựa trên nền tảng **Apache Spark**, kết hợp **Kiến trúc Hồ dữ liệu Phân tầng Medallion (Bronze – Silver – Gold)** và **Kiến trúc Xử lý Kép (Hybrid Batch + Speed Layer)**.

Các kết quả định lượng nổi bật đã được kiểm chứng thực nghiệm:
1. **Tối ưu Lưu trữ & Truy vấn (Công bằng 1-1 trên toàn bộ 25.000.095 dòng):** Định dạng **Parquet nén Snappy** phân vùng theo `rating_year` giúp **giảm 76,95% dung lượng** (từ `646,84 MB` xuống `149,12 MB`, tỷ lệ nén `4,34x`), tăng tốc truy vấn tổng hợp **3,34x** (Column Pruning), tăng tốc lọc điều kiện **12,63x** (Predicate Pushdown) và đạt tốc độ tăng lên tới **43,27x** nhờ **Partition Pruning thực sự** khi truy vấn theo năm (`rating_year = 2018`).
2. **Tối ưu Tầng Gold & Phân vùng Spark:** Tích hợp `left_anti` join, `F.broadcast()`, `cache()` và `sortWithinPartitions` giúp loại bỏ triệt để **100% phim đã xem bị rò rỉ** trong tầng Gold (từ `14,62%` ở bản đầu xuống `0,00%`, đảm bảo `5.000/5.000` người dùng đều có đủ Top-10 phim mới). Thực nghiệm **4 / 8 / 16 / 24 phân vùng** làm rõ hiện tượng *over-partitioning* trên tập nhỏ và vai trò của **Adaptive Query Execution (AQE)**.
3. **Tối ưu Siêu tham số & Đối sánh Mô hình:** Dò tìm lưới tham số bằng `ParamGridBuilder` + `TrainValidationSplit` trên 9 cấu hình (`rank ∈ {10, 20, 50} × λ ∈ {0.01, 0.1, 1.0}`) tìm ra cấu hình tối ưu **`rank = 50, λ = 0,1`**, đạt **`Test RMSE = 0,8067`** trên tập Test 20% hoàn toàn độc lập — vượt trội so với cả `TruncatedSVD` gốc (`2,6898`) lẫn `Mean-Centered TruncatedSVD` công bằng hơn (`0,8917`), đồng thời cải thiện hơn **20%** các chỉ số xếp hạng `Precision@10`, `Recall@10` và `NDCG@10` so với cấu hình ALS mặc định.
4. **Khả năng Mở rộng Quy mô (Scalability 1M → 25M):** Spark MLlib ALS hoàn thành huấn luyện trên toàn bộ **24.270.600 bản ghi** (sau lọc ngưỡng $\ge 150$) chỉ trong **182,14 giây (~3 phút)** với **5 GB Driver Heap** nhờ cơ chế `MEMORY_AND_DISK` (spill-to-disk) và `checkpointInterval = 2`, đạt thông lượng **106.598 dòng/giây** và `Test RMSE = 0,8087` (giảm từ `1,0949` ở mốc 1M).
5. **Xử lý Thời gian thực & Tương tác Người dùng mới:** Triển khai thành công **ALS Folding-in** giải nghiệm hồi quy Ridge có trọng số dưới **`1 ms`** (độ tương đồng cosin **0,9984** so với vector gốc của Spark), **Speed Layer Spark Structured Streaming** (Watermark 10 phút, Sliding Window 10p/2p, lọc sạch 100% bản ghi lỗi, độ trễ micro-batch **`1,97 giây`** < chu kỳ trigger `3 giây`) và **Ứng dụng Web Demo** tích hợp Onboarding chọn thể loại yêu thích/loại trừ.

---

## CHƯƠNG 1. TỔNG QUAN BÀI TOÁN & PHÂN TÍCH DỮ LIỆU MOVIELENS 25M

### 1.1. Bối cảnh Thực tế và Bài toán Kỹ thuật
Trên các nền tảng nội dung số quy mô lớn như Netflix, Disney+ hay VieON, lượng tương tác người dùng phát sinh liên tục ở quy mô hàng chục đến hàng trăm triệu bản ghi. Trước danh mục hàng chục nghìn bộ phim, người dùng dễ gặp tình trạng quá tải lựa chọn (*Choice Overload*), làm giảm trải nghiệm và tỷ lệ giữ chân.

Về mặt kỹ thuật dữ liệu lớn, bài toán đặt ra 4 thách thức cốt lõi:
- **Xử lý ma trận cực thưa quy mô lớn:** Ma trận tương tác User–Item của MovieLens 25M có kích thước xấp xỉ $162.541 \times 59.047$ với độ thưa lên tới **99,74%**, gây áp lực lớn về I/O, bộ nhớ RAM và chi phí tính toán trên máy đơn.
- **Đảm bảo chất lượng & tính tái lập dữ liệu:** Dữ liệu thô cần được chuẩn hóa lược đồ, làm sạch nhiễu thưa, khử trùng lặp và lưu trữ tối ưu để phục vụ nhiều tác vụ phân tích và học máy khác nhau.
- **Giải quyết bài toán Người dùng mới (Cold-Start):** Mô hình học máy theo lô (Batch) không thể huấn luyện lại toàn bộ 25 triệu dòng mỗi khi có người dùng mới đăng ký.
- **Cập nhật xu hướng tức thời (Real-time Velocity):** Cần bổ sung tầng xử lý luồng (Speed Layer) để nắm bắt các bộ phim đang thịnh hành trong cửa sổ thời gian gần nhất.

### 1.2. Nguồn dữ liệu & Đặc trưng Người dùng (Interaction Profile)
Đề tài sử dụng bộ dữ liệu chuẩn nghiên cứu **MovieLens 25M** do phòng thí nghiệm GroupLens (Đại học Minnesota) phát hành:

| Tệp dữ liệu gốc (Bronze) | Dung lượng | Quy mô bản ghi | Vai trò trong hệ thống |
| :--- | :---: | :---: | :--- |
| `ratings.csv` | 646,84 MB | 25.000.095 lượt | Ma trận tương tác chính (`userId`, `movieId`, `rating`, `timestamp`) |
| `movies.csv` | 2,90 MB | 62.423 phim | Danh mục phim, bóc tách năm phát hành và mảng 19 thể loại |
| `tags.csv` | 37,70 MB | 1.093.360 thẻ | Nhãn văn bản tự do do người dùng gán, làm sạch sang tầng Silver |
| `genome-scores.csv` / `genome-tags.csv` | ~420 MB | ~15,5 triệu | Định nghĩa sẵn Explicit Schema (`GENOME_SCORES_SCHEMA`) cho hướng mở rộng Hybrid |

**Làm rõ bản chất đặc trưng người dùng:** Khác với các tập MovieLens nhỏ (100K/1M), **MovieLens 25M hoàn toàn không chứa thông tin nhân khẩu học** (tuổi, giới tính, nghề nghiệp). Do đó, hệ thống xây dựng **Hồ sơ Tương tác & Hành vi (Interaction-based Behavioral Profile)** gồm: (1) Lịch sử đánh giá tường minh `(userId, movieId, rating, timestamp)`; (2) Vector đặc trưng tiềm ẩn $u_u \in \mathbb{R}^k$ học từ ALS; (3) Thiên hướng thể loại (thể loại yêu thích / loại trừ từ Onboarding và lịch sử); và (4) Độ lệch chấm điểm cá nhân (User Rating Bias).

### 1.3. Phân tích Đặc trưng Dữ liệu lớn (3V)
- **Volume (Khối lượng):** ~1,1 GB tệp CSV thô với hơn 25 triệu lượt đánh giá và 15 triệu điểm genome, đòi hỏi định dạng lưu trữ cột (Parquet) và xử lý phân tán qua Apache Spark.
- **Velocity (Tốc độ):** Mô phỏng luồng đánh giá phát sinh liên tục theo thời gian thực qua `data_producer.py` (chu kỳ 3 giây/lô), xử lý bằng **Spark Structured Streaming** với Watermarking và Sliding Window.
- **Variety (Đa dạng):** Kết hợp dữ liệu số thực (`rating`), định danh quan hệ (`userId`, `movieId`), chuỗi phân tách cấu trúc (`Action|Sci-Fi`), dấu thời gian Unix (`timestamp`) và văn bản tự do (`tags`).

---

## CHƯƠNG 2. KIẾN TRÚC HỆ THỐNG HYBRID (MEDALLION LAKEHOUSE & LAMBDA)

### 2.1. Kiến trúc Tổng thể
Hệ thống áp dụng **Kiến trúc Hồ dữ liệu Phân tầng Medallion (Bronze – Silver – Gold)** kết hợp mô hình **Lambda (Batch Layer + Speed Layer + Online Cold-Start Serving)**:

```mermaid
flowchart LR
    subgraph Ingestion["1. Thu thập & Nguồn dữ liệu"]
        ML["MovieLens 25M CSV\n(25M ratings, 62K movies)"]
        PROD["Stream Producer\n(data_producer.py)"]
    end

    subgraph Lakehouse["2. Medallion Lakehouse Storage"]
        BR["Bronze Zone\n(Raw Immutable CSV)"]
        SV["Silver Zone\n(Parquet Snappy\npartitionBy rating_year)"]
        GD["Gold Zone\n(Top-10 Unseen Parquet\n& ALS Model Factors)"]
        GS["Gold Streaming\n(trending_movies.parquet\n& trending_latest.json)"]
    end

    subgraph Processing["3. Xử lý Phân tán (Apache Spark)"]
        ETL["Batch ETL\n(Clean, Dedup, Filter)"]
        ALS["Spark MLlib ALS\n(ParamGrid + Checkpoint)"]
        STR["Spark Structured Streaming\n(Watermark 10m, Window 10m/2m)"]
    end

    subgraph Serving["4. Phục vụ & Trực quan hóa"]
        FOLD["Online ALS Folding-in\n(Weighted Ridge < 1 ms)"]
        API["FastAPI Backend\n(+ SQLite Onboarding/Ratings)"]
        UI["Web Demo React/Vite\n& Streamlit Dashboard"]
    end

    ML --> BR --> ETL --> SV --> ALS --> GD
    PROD --> STR --> GS
    GD --> API
    GD --> FOLD --> API
    GS --> API
    API --> UI
```

### 2.2. Vai trò các Tầng Kiến trúc và Công nghệ
- **Tầng Bronze (`data/bronze/`):** Lưu nguyên bản CSV bất biến làm nguồn sự thật duy nhất (*Single Source of Truth*) phục vụ tái lập toàn bộ pipeline.
- **Tầng Silver (`data/silver/`):** Dữ liệu sạch dạng cột **Parquet nén Snappy**, phân vùng vật lý theo `rating_year`, bảo toàn kiểu dữ liệu gốc (`Integer`, `Float`, `Array<String>`, `Timestamp`).
- **Tầng Gold (`data/gold/`, `data/gold_p1/`, `models/`):** Lưu trữ danh sách Top-10 phim gợi ý đã loại trừ phim đã xem, bảng tổng hợp và trọng số mô hình Spark ALS (`userFactors`, `itemFactors`).
- **Tầng Speed Layer (`src/streaming/`, `data/gold_streaming/`):** Xử lý vi phân lô (*micro-batch*) với Checkpoint chịu lỗi để cập nhật danh sách phim thịnh hành theo thời gian thực.
- **Tầng Phục vụ (`src/web/`, `frontend/`, `src/dashboard/`):** Tách biệt giao dịch người dùng thử nghiệm trên SQLite cục bộ (`data/user_app.sqlite3`) nhằm bảo vệ tuyệt đối sự toàn vẹn của các tầng Lakehouse.

| Thành phần | Công nghệ sử dụng | Mục đích chính |
| :--- | :--- | :--- |
| Xử lý phân tán & SQL | Python (PySpark), Apache Spark 4.3, Spark SQL, AQE | ETL 25M dòng, truy vấn phân tích, tối ưu phân vùng |
| Học máy phân tán | Apache Spark MLlib (`ALS`, `ParamGridBuilder`, `TrainValidationSplit`) | Huấn luyện lọc cộng tác phân tán, chống `StackOverflowError` bằng Checkpoint |
| Xử lý luồng | Spark Structured Streaming (Watermarking, Sliding Window) | Phát hiện phim thịnh hành thời gian thực theo micro-batch 3 giây |
| Đối chứng đơn máy & Suy luận nhanh | Scikit-learn (`TruncatedSVD`), SciPy (`csr_matrix`), NumPy BLAS | Baseline đơn máy đối chứng & giải nghiệm trực tuyến ALS Folding-in |
| Lưu trữ cột | Apache Parquet (Snappy Compression + Partitioning) | Giảm dung lượng đĩa, hỗ trợ Column Pruning, Predicate & Partition Pushdown |
| Giao diện & Trực quan | FastAPI, React + Vite, Streamlit, Matplotlib | Web Demo tương tác hội đồng, Dashboard báo cáo & xuất biểu đồ 300 DPI |

---

## CHƯƠNG 3. TIỀN XỬ LÝ DỮ LIỆU & BENCHMARK LƯU TRỮ (25 TRIỆU DÒNG)

### 3.1. Quy trình Làm sạch và Chọn lọc Dữ liệu (Bronze → Silver)
Pipeline ETL ([2_bronze_to_silver.py](file:///e:/IT4931_20261_GR_07/src/batch/2_bronze_to_silver.py)) tuân thủ nghiêm ngặt các yêu cầu chất lượng dữ liệu:
1. **Định nghĩa Explicit Schema (`StructType`):** Khai báo tường minh tại [schemas.py](file:///e:/IT4931_20261_GR_07/src/common/schemas.py) giúp tránh quét 2 lượt tốn kém của `inferSchema=True` trên 25 triệu dòng CSV.
2. **Kiểm tra miền giá trị & Không điền khuyết (No Imputation):** Trong hệ thống gợi ý, việc điền khuyết điểm đánh giá bằng trung bình sẽ làm sai lệch tín hiệu sở thích thật. Hệ thống lọc bỏ triệt để bản ghi `null` hoặc ngoài miền `userId > 0`, `movieId > 0`, `0.5 ≤ rating ≤ 5.0`.
3. **Khử trùng lặp theo thời gian (Deduplication):** Dùng `Window.partitionBy("userId", "movieId").orderBy(col("timestamp").desc())` kết hợp `row_number() == 1` để giữ lại đánh giá mới nhất khi một người dùng chấm cùng một phim nhiều lần.
4. **Trích xuất đặc trưng phim & Toàn vẹn tham chiếu:** Dùng Regex `\((\d{4})\)$` bóc tách cột `year`, tách chuỗi `genres` theo ký tự `|` thành `Array<String>`, và dùng **`left_semi` join** đối chiếu `movieId` giữa `ratings` và `movies` để loại bỏ khóa ngoại mồ côi.
5. **Lọc ngưỡng phổ biến (Popularity Threshold Filtering):** Loại bỏ các phim quá thưa (chỉ 1–2 lượt chấm gây overfitting vector ẩn trong ALS) với ngưỡng $\ge 30$ lượt trên tập mẫu 1M và $\ge 150$ lượt trên tập toàn phần 25M.

### 3.2. Thống kê Thực tế sau Lọc Ngưỡng (Quy mô 1M và Toàn phần 25M)

| Quy mô thực nghiệm | Tập gốc (Bronze) | Tập sạch (Silver) | Tỷ lệ đánh giá giữ lại | Tỷ lệ phim nhiễu loại bỏ |
| :--- | :--- | :--- | :---: | :---: |
| **Mẫu thử nghiệm 1M** ($\ge 30$ lượt/phim) | 1.000.000 lượt / 20.430 phim / 6.746 users | **911.285 lượt / 4.448 phim / 6.746 users** | **91,13%** | **78,23%** |
| **Toàn phần 25M** ($\ge 150$ lượt/phim) | 25.000.095 lượt / 59.047 phim / 162.541 users | **24.270.600 lượt / 8.916 phim / 162.540 users** | **97,08%** | **84,90%** |

### 3.3. Benchmark Công bằng 1-1: CSV vs Parquet Snappy trên 25.000.095 Dòng
Để khắc phục sai lệch phương pháp đo ở giai đoạn giữa kỳ (khi từng so sánh 25M dòng CSV với 0,91M dòng Silver mẫu), nhóm đã xây dựng kịch bản đo **Apples-to-Apples** tại [benchmark_fair_csv_vs_parquet.py](file:///e:/IT4931_20261_GR_07/src/benchmark/benchmark_fair_csv_vs_parquet.py):
- Đảm bảo **khớp 100% số dòng (`25.000.095`) và đúng 4 cột gốc** ở cả hai định dạng (kiểm chứng tự động bằng `assert`).
- Chạy **1 lượt Warm-up** JVM/Catalyst trước khi đo, lặp **3 lần** mỗi truy vấn và lấy **Trung vị (Median)**.
- Bổ sung **Query 4** lọc theo đúng cột phân vùng `rating_year == 2018` để kiểm chứng **Partition Pruning thực sự**.

| Tiêu chí đo (25.000.095 dòng khớp 100%) | CSV gốc (Row) | Parquet Snappy (`rating_year`) | Mức tối ưu | Cơ chế kỹ thuật |
| :--- | :---: | :---: | :---: | :--- |
| **Dung lượng lưu trữ** | 646,84 MB | **149,12 MB** *(150,29 MB gồm metadata)* | **Tiết kiệm 76,95% (nén 4,34x)** | Nén Snappy + mã hóa cột (Dictionary/RLE) |
| **Q1. Full Scan & Count** (`25.000.095` dòng) | 2,756 s | **0,852 s** | **Nhanh hơn 3,23x** | Đọc thống kê số dòng từ Parquet Footer |
| **Q2. GroupBy Aggregation** (`movieId`) | 7,311 s | **2,192 s** | **Nhanh hơn 3,34x** | **Column Pruning** (chỉ đọc 2/4 cột) |
| **Q3. Filter `rating >= 4.5`** (`5.813.013` dòng) | 5,281 s | **0,418 s** | **Nhanh hơn 12,63x** | **Predicate Pushdown** + Vectorized Reader |
| **Q4. Filter `rating_year == 2018`** (`1.310.810` dòng) | 9,433 s | **0,218 s** | **Nhanh hơn 43,27x** | **Partition Pruning** (chỉ quét 1/25 thư mục) |

![Thực nghiệm công bằng CSV vs Parquet Snappy trên 25 triệu dòng](charts/01_storage_and_query_benchmark_25m.png)

---

## CHƯƠNG 4. TỐI ƯU APACHE SPARK: PHÂN VÙNG & CHẤT LƯỢNG TẦNG GOLD

### 4.1. Thực nghiệm Cấu hình Phân vùng (4, 8, 16, 24 Partitions)
Thực hiện đúng yêu cầu Mục 9.5 của Đề xuất đề tài trên tập Silver (`911.285` dòng) tại [p1_optimized_gold_and_partitions.py](file:///e:/IT4931_20261_GR_07/src/batch/p1_optimized_gold_and_partitions.py). Trong quá trình đo, nhóm tạm tắt `adaptive.coalescePartitions` để đánh giá chính xác tác động của từng mức phân vùng $p \in \{4, 8, 16, 24\}$ lên truy vấn SQL GroupBy (Median 3 lần) và huấn luyện Spark ALS (`rank=20, maxIter=10, λ=0.1`):

| Số phân vùng (`partitions`) | Truy vấn GroupBy (Median) | Thời gian Train ALS | Thời gian Eval | Test RMSE | Đánh giá chuyên môn |
| :---: | :---: | :---: | :---: | :---: | :--- |
| **4 partitions** | **0,167 s** | **10,18 s** | **1,507 s** | 0,8126 | **Tối ưu nhất ở quy mô 1M** (ít chi phí shuffle nhất) |
| **8 partitions** | 1,775 s | 28,13 s | 6,275 s | 0,8136 | Bắt đầu phát sinh chi phí quản lý block & GC |
| **16 partitions** | 0,302 s | 18,70 s | 1,799 s | 0,8140 | Tốt cho truy vấn SQL song song & tập trung bình |
| **24 partitions** | 0,876 s | 80,67 s | 2,719 s | 0,8154 | **Over-partitioning** trên 1M (chậm gấp 7,9x) |

**Phân tích hiện tượng Over-partitioning & vai trò AQE:** Trên tập mẫu 1M dòng (~14 MB Parquet), việc chia nhỏ thành 24 phân vùng khiến mỗi phân vùng chỉ còn ~1,2 MB. Trong ALS, số lượng cặp block trao đổi dữ liệu qua shuffle tăng theo bình phương $p \times p$ (từ $4 \times 4 = 16$ cặp lên $24 \times 24 = 576$ cặp — gấp **36 lần**), khiến chi phí lập lịch task và ghi tệp shuffle áp đảo thời gian tính toán thực. Ngược lại, mức **16–24 partitions** chỉ phát huy hiệu quả ở quy mô **10M–25M dòng**. Điều này chứng minh tầm quan trọng của việc bật **Adaptive Query Execution (`spark.sql.adaptive.coalescePartitions.enabled = true`)** trong cấu hình Spark của hệ thống.

![Thực nghiệm cấu hình phân vùng Spark 4, 8, 16, 24](charts/02_partition_tuning_4_8_16_24.png)

### 4.2. Kiểm toán và Tối ưu Xuất Tầng Gold Top-10 (0% Phim đã xem)
Hàm `als_model.recommendForAllUsers(10)` của Spark MLlib không tự loại trừ phim người dùng đã đánh giá. Kiểm toán định lượng trên tầng Gold bản đầu (`5.000` users × 10 = `50.000` gợi ý) cho thấy có tới **7.312 dòng (`14,62%`)** bị trùng phim người dùng đã xem.

Ở phiên bản tối ưu (`data/gold_p1/user_recommendations_top10_unseen.parquet`), nhóm áp dụng đồng bộ 4 kỹ thuật Spark:
1. Sinh dư `candidate_pool = 100` ứng viên rồi thực hiện **`left_anti` join** với bảng lịch sử đánh giá để loại sạch phim đã xem, sau đó dùng `Window.row_number()` lấy chính xác Top-10 phim mới.
2. Áp dụng **`DataFrame.cache()` & `unpersist()`** tránh tái tính toán DAG qua nhiều action.
3. Sử dụng **Broadcast Hash Join (`F.broadcast(movies_df)`)** khi ghép bảng danh mục phim nhỏ (~62K dòng) để loại bỏ Sort-Merge Join.
4. Thay `orderBy` toàn cục bằng `.repartition(4, "userId").sortWithinPartitions("userId", "rank_order")` giảm shuffle và tránh vấn đề Small Files.

| Tiêu chí kiểm toán (5.000 users × Top-10) | Gold cũ (`data/gold/`) | Gold P1 tối ưu (`data/gold_p1/`) |
| :--- | :---: | :---: |
| Số lượt gợi ý trùng phim đã xem | **7.312 / 50.000 (14,62%)** | **0 / 50.000 (0,00%)** |
| Số người dùng có đủ trọn 10 phim mới | < 5.000 (bị thiếu khi lọc) | **5.000 / 5.000 (100%)** |
| Thời gian sinh & ghi Gold P1 | — | **11,67 giây** |

![Kiểm toán chất lượng tầng Gold cũ vs Gold P1](charts/03_gold_audit_seen_leakage.png)

---

## CHƯƠNG 5. HUẤN LUYỆN MÔ HÌNH, TỐI ƯU SIÊU THAM SỐ & ĐỐI SÁNH TOÀN DIỆN

### 5.1. Cơ sở Toán học Mô hình
- **Apache Spark MLlib ALS (Hệ phân tán):** Học hai ma trận đặc trưng tiềm ẩn $U \in \mathbb{R}^{|U| \times k}$ và $V \in \mathbb{R}^{|I| \times k}$ bằng cách tối ưu hàm mục tiêu với **Weighted-$\lambda$-Regularization** (Zhou et al., 2008) **chỉ trên tập các ô đã quan sát ($R_{\text{obs}}$)**:
  $$\min_{U, V} \sum_{(u,i) \in R_{\text{obs}}} \left(r_{u,i} - u_u^T v_i\right)^2 + \lambda \left( \sum_u n_u \|u_u\|_2^2 + \sum_i n_i \|v_i\|_2^2 \right)$$
  Nhờ cơ chế tối ưu luân phiên (cố định $V$ giải song song cho từng $u_u$, rồi cố định $U$ giải song song cho từng $v_i$), bài toán tách rời hoàn toàn theo từng khối dữ liệu (BlockMatrix) trên cụm Spark. Cấu hình `-Xss8m` và `checkpointInterval = 2` cắt tỉa RDD DAG Lineage định kỳ, loại bỏ 100% lỗi `StackOverflowError`.
- **Scikit-learn `TruncatedSVD` (Baseline đơn máy):** Phân rã ma trận thưa $R \approx U \Sigma V^T$ trên CPU một máy. Để đánh giá khách quan và công bằng hơn về mặt toán học, ngoài bản **Zero-imputed SVD** gốc (coi ô trống là `0`), nhóm triển khai thêm **Mean-Centered TruncatedSVD** (trừ điểm trung bình cá nhân của từng người dùng trên các ô đã quan sát trước khi phân rã, rồi cộng lại khi dự đoán).

### 5.2. Tối ưu Siêu tham số bằng `ParamGridBuilder` (Không rò rỉ tập Test)
Tuân thủ chặt chẽ nguyên tắc Đề xuất Mục 9.2–9.3 ([p1_tuning_and_ranking_eval.py](file:///e:/IT4931_20261_GR_07/src/batch/p1_tuning_and_ranking_eval.py)): dữ liệu Silver (`911.285` dòng) được chia cố định `seed=42` thành **Train 80% (`728.892` dòng)** và **Test 20% (`182.393` dòng)** hoàn toàn độc lập. Việc dò 9 cấu hình siêu tham số được thực hiện bằng `ParamGridBuilder` + `TrainValidationSplit(trainRatio=0.8)` **chỉ trong phạm vi tập Train** (tổng thời gian dò: `241,98 giây`):

| Hạng | `rank` | `regParam` ($\lambda$) | `maxIter` | Validation RMSE | Trạng thái học |
| :---: | :---: | :---: | :---: | :---: | :--- |
| **1 (Tối ưu)** | **50** | **0,1** | 15 | **0,8141** | **Cân bằng tối ưu (Best Model)** |
| 2 | 20 | 0,1 | 15 | 0,8156 | Rất tốt, chi phí tính toán nhẹ hơn |
| 3 | 10 | 0,1 | 15 | 0,8192 | Hơi thiếu chiều đặc trưng |
| 4–6 | 10 / 20 / 50 | 0,01 | 15 | 0,8642 / 0,9034 / 0,9372 | **Overfitting** (tăng `rank` làm sai số xấu dần) |
| 7–9 | 10 / 20 / 50 | 1,0 | 15 | 1,3178 / 1,3178 / 1,3178 | **Underfitting nặng** (phạt $L_2$ quá mạnh) |

![Heatmap kết quả dò tìm siêu tham số ParamGridBuilder](charts/04_paramgrid_heatmap_als.png)

### 5.3. Đối sánh Toàn diện 4 Mô hình trên Tập Test Độc lập (`RMSE` & `Top-10 Ranking`)
Đánh giá trên cùng **6.583 người dùng** có ít nhất 1 phim phù hợp (`rating ≥ 4,0★`) trong tập Test 20%, loại bỏ toàn bộ phim đã xem trong Train trước khi xếp hạng Top-10:

| Mô hình | Kiến trúc | Test RMSE ↓ | Precision@10 ↑ | Recall@10 ↑ | NDCG@10 ↑ | Thời gian Train | Thời gian sinh Top-10 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Scikit-learn TruncatedSVD** *(Zero-imputed)* | Đơn máy | 2,6898 | **0,2331** | **0,2293** | **0,3197** | 0,26 s | 0,46 s |
| **2. Scikit-learn Mean-Centered SVD** *(User-bias)* | Đơn máy | 0,8917 | 0,1621 | 0,1409 | 0,2178 | 0,22 s | 0,56 s |
| **3. Spark MLlib ALS (Mặc định `rank=20, λ=0.1`)** | Phân tán | 0,8091 | 0,0309 | 0,0317 | 0,0335 | 15,23 s | 0,54 s |
| **4. Spark MLlib ALS (Tối ưu `rank=50, λ=0.1`)** | Phân tán | **0,8067** | 0,0372 *(+20,4%)* | 0,0381 *(+20,2%)* | 0,0412 *(+23,0%)* | *(Grid: 241,98 s)* | 0,92 s |

![Đối sánh 4 mô hình trên RMSE và Top-10 Ranking](charts/05_model_comparison_rmse_and_ranking.png)

**Phân tích khoa học các phát hiện chính:**
1. **Ưu thế độ chính xác dự đoán điểm số của Spark ALS:** Ngay cả khi đã điều chỉnh công bằng cho đơn máy bằng Mean-Centered SVD (`RMSE` giảm mạnh từ `2,6898` xuống `0,8917`), **Spark ALS tối ưu (`0,8067`) vẫn giảm thêm 9,5% sai số RMSE**.
2. **Hiệu quả của `ParamGridBuilder`:** Chuyển từ `rank=20` sang cấu hình tối ưu `rank=50` không chỉ hạ `Test RMSE` (`0,8091 → 0,8067`) mà còn **tăng đồng loạt > 20% cả ba chỉ số xếp hạng**: `Precision@10 (+20,4%)`, `Recall@10 (+20,2%)`, và `NDCG@10 (+23,0%)`.
3. **Lý giải sự đánh đổi giữa RMSE và Top-N Ranking (*Cremonesi et al., ACM RecSys 2010*):** Mô hình `Explicit Spark ALS (implicitPrefs=False)` tối ưu thuần túy sai số dự đoán sao trên các ô quan sát, nên thường ưu tiên các phim ngách được giới chuyên môn chấm rất cao (`4,8–5,0★`) nhưng có độ phủ đại chúng thấp hơn. Trong khi đó, `Zero-imputed TruncatedSVD` gán `0` cho mọi ô trống nên vô tình hành xử như mô hình *Implicit Feedback thiên về độ phổ biến* — dễ trùng với các phim bom tấn nhiều người xem trong tập Test hơn dù dự đoán số sao sai lệch nặng (`RMSE = 2,6898`). Đây là cơ sở khoa học rõ ràng cho hướng mở rộng kết hợp **Implicit ALS (`implicitPrefs=True`)** trong thực tế sản xuất.

---

## CHƯƠNG 6. ĐÁNH GIÁ KHẢ NĂNG MỞ RỘNG QUY MÔ (SCALABILITY 1M → 25M)

Để kiểm chứng thực tế khả năng xử lý toàn bộ bộ dữ liệu MovieLens 25M (Báo cáo tiến độ Mục 5.2), nhóm chạy thực nghiệm [scalability_benchmark.py](file:///e:/IT4931_20261_GR_07/src/batch/scalability_benchmark.py) qua 4 mốc quy mô tăng dần (`1M → 5M → 10M → Toàn bộ 24,27M` sau lọc $\ge 150$, lấy mẫu ngẫu nhiên đồng đều `seed=42`, `rank=20, maxIter=10, λ=0.1`):

| Quy mô dữ liệu | Spark ALS Train (`5 GB` heap, `MEMORY_AND_DISK`) | Thông lượng Spark (rows/s) | Spark ALS Test RMSE ↓ | Đơn máy Mean-Centered SVD Peak RAM | Đơn máy SVD Tổng thời gian | Đơn máy SVD Test RMSE ↓ |
| :--- | :---: | ---: | :---: | ---: | :---: | :---: |
| **1M** (`1.000.000`) | 24,62 s | 32.509 | 1,0949 | 112,5 MB | 2,96 s | 1,0374 |
| **5M** (`5.000.000`) | 68,99 s | 57.991 | 0,8650 | 364,0 MB | 4,14 s | 0,9633 |
| **10M** (`10.000.000`) | 77,43 s | 103.319 | 0,8238 | 670,1 MB | 6,01 s | 0,9381 |
| **Full 25M** (`24.270.600`) | **182,14 s (~3,0 phút)** | **106.598** | **0,8087** | **1.157,1 MB (~1,16 GB)** | 9,43 s | 0,8954 |

![Đường cong khả năng mở rộng Scalability 1M đến 25M](charts/06_scalability_curve_1m_to_25m.png)

**Nhận xét định lượng:**
- **Mở rộng dưới tuyến tính (Sub-linear Scaling):** Quy mô dữ liệu tăng gấp **24,3 lần**, nhưng thời gian huấn luyện Spark ALS chỉ tăng **7,4 lần** (`24,62 s → 182,14 s`), còn thông lượng tăng hơn **3,28 lần** lên đỉnh **106.598 lượt đánh giá/giây**.
- **Hiệu quả của Big Data đối với độ chính xác:** Khi tăng dữ liệu từ 1M lên toàn bộ 24,27M, `Test RMSE` của Spark ALS cải thiện mạnh từ **`1,0949` xuống `0,8087`**, tiếp tục vượt trội **9,7%** so với Mean-Centered SVD (`0,8954`) trên cùng quy mô toàn phần.
- **Khả năng kiểm soát RAM & Phân tích trung thực giới hạn đơn máy:** Nhờ `StorageLevel.MEMORY_AND_DISK` (spill-to-disk) và `checkpointInterval = 2`, Spark ALS xử lý trọn vẹn 24,27 triệu dòng ổn định trong giới hạn chỉ **5 GB RAM**. Bên đơn máy, nhờ tối ưu ma trận thưa `csr_matrix(float32)` sau khi đã lọc còn 8.916 phim, SVD hoàn thành trên máy 32 GB RAM, nhưng **Peak Python RAM tăng tuyến tính 10,3 lần** (`112,5 MB → 1.157,1 MB` chỉ riêng bước SVD, chưa kể DataFrame gốc) và bị ràng buộc cứng vào RAM vật lý của 1 máy duy nhất (không có spill-to-disk hay chia tải cụm).

---

## CHƯƠNG 7. XỬ LÝ COLD-START TRỰC TUYẾN & SPEED LAYER STREAMING

### 7.1. Giải pháp Người dùng mới: ALS Folding-in (< 1 ms)
Thay vì huấn luyện lại mô hình Spark ALS khi có người dùng mới, module [als_folding_in.py](file:///e:/IT4931_20261_GR_07/src/web/als_folding_in.py) nạp ma trận đặc trưng phim $V \in \mathbb{R}^{4.448 \times 20}$ từ `models/als_best_model/itemFactors` và giải trực tiếp nghiệm đóng hồi quy Ridge có trọng số khớp hoàn toàn bộ giải của Spark MLlib:

$$u_{\text{new}} = \left( V_{\text{sub}}^T V_{\text{sub}} + (\lambda \cdot n_u) I \right)^{-1} V_{\text{sub}}^T r_{\text{new}}$$

Sau đó tính điểm dự đoán cho toàn bộ danh mục phim chưa xem bằng một phép nhân ma trận BLAS: $\hat{r} = \text{clip}(V \cdot u_{\text{new}}, 0.5, 5.0)$ và chọn Top-K bằng `np.argpartition` độ phức tạp $O(M)$.
- **Kiểm chứng toán học:** So sánh $u_{\text{new}}$ tính bởi Folding-in với `userFactors` gốc do Spark ALS huấn luyện trên cùng người dùng đạt độ tương đồng cosin **0,9984** (`RMSE = 0,0291`).
- **Kiểm chứng độ trễ:** Thời gian giải nghiệm Ridge chỉ khoảng **`0,11 – 0,50 ms`** trên CPU (dưới **0,001 giây**), đáp ứng phản hồi tức thì ngay khi người dùng chấm 1–3 phim.

### 7.2. Speed Layer: Apache Spark Structured Streaming (Trending Movies)
Triển khai trọn vẹn Mục 8.5 Đề xuất đề tài với 2 thành phần độc lập tại `src/streaming/`:
- **Bộ phát luồng (`data_producer.py`):** Chia dữ liệu đánh giá thành các tệp CSV micro-batch (ghi nguyên tử `.tmp → .csv`) vào `data/streaming_inputs/`, gắn `event_time` thời gian thực có độ trễ ngẫu nhiên `0–90 giây` (kiểm chứng Watermark) và chèn `2%` bản ghi lỗi (`userId = -1`, `rating = 9.5`) để kiểm chứng Stream Validation.
- **Bộ xử lý luồng (`trending_stream_job.py`):** Đọc `spark.readStream` với Schema tường minh (`maxFilesPerTrigger = 2`), áp dụng **Stream Validation**, **Watermarking `10 minutes`**, **Sliding Window `10 minutes` trượt mỗi `2 minutes`**, ghép danh mục phim bằng `F.broadcast()`, lưu Checkpoint tại `data/streaming_checkpoint/trending_movies/` và ghi đồng thời `data/gold_streaming/trending_movies.parquet` cùng snapshot [trending_latest.json](file:///e:/IT4931_20261_GR_07/data/gold_streaming/trending_latest.json).

| Micro-batch | Sự kiện đầu vào | Bản ghi lỗi bị loại | Sự kiện hợp lệ tích lũy | Số phim hoạt động | Thời gian xử lý | Phim thịnh hành #1 |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **Batch #0** *(cold)* | 600 dòng | 12 dòng | 588 lượt | 342 phim | 5.137 ms | *Forrest Gump* (32 lượt, 4,02★) |
| **Batch #1** *(warm)* | 600 dòng | 12 dòng | 1.176 lượt | 606 phim | 2.210 ms | *Forrest Gump* (45 lượt, 4,06★) |
| **Batch #2** *(warm)* | 600 dòng | **12 dòng (Tổng 36/36)** | **1.764 lượt** | **831 phim** | **1.968 ms** | *Star Wars: Episode V* (56 lượt, 4,07★) |

Sau lô khởi động đầu tiên, tốc độ xử lý đạt **1,97 – 2,21 giây/lô**, thấp hơn chu kỳ kích hoạt `trigger = 3 seconds`, đảm bảo luồng chạy ổn định không dồn ứ.

![Kết quả Speed Layer Spark Structured Streaming](charts/07_streaming_trending_movies.png)

---

## CHƯƠNG 8. ỨNG DỤNG TRÌNH DIỄN (WEB DEMO & DASHBOARD BÁO CÁO)

Hệ thống cung cấp 2 giao diện phục vụ đồng thời mục tiêu báo cáo học thuật và trải nghiệm người dùng cuối:

1. **Ứng dụng Web Demo Tương tác (`FastAPI` + `React/Vite` + `SQLite`):**
   - **Tổng quan & Gợi ý:** Hiển thị minh bạch thanh trạng thái thuật toán đang hoạt động (**`Spark MLlib ALS (Batch Gold)`** / **`ALS Folding-in (Online Ridge)`** kèm độ trễ `solve_ms`, `total_ms`, `rank`, `λ` / **`Bayesian Average`**) và bộ lọc thể loại loại trừ.
   - **Khởi tạo Cold-Start (Interactive Onboarding):** Cho phép người dùng mới chọn **Thể loại yêu thích** và **Thể loại muốn loại trừ** trong 19 thể loại, hệ thống lập tức đề xuất 8 bộ phim tiêu biểu nằm trong ma trận `itemFactors` với nút đánh giá nhanh 1-click (`5★`, `4★`, `1.5★`) để kích hoạt ngay **ALS Folding-in**.
   - **Xu hướng Luồng (Streaming Monitor):** Kết nối trực tiếp `/api/streaming/trending` với chế độ **tự động làm mới mỗi 3 giây**, hiển thị 4 thẻ KPI (Batch ID, Sự kiện hợp lệ, Sliding Window 10p/2p, Watermark 10p), biểu đồ Top phim thịnh hành và nhật ký micro-batch.
   - **Danh mục & Đánh giá** và **Lịch sử đánh giá:** Cho phép tra cứu toàn bộ danh mục phim tầng Silver, chấm điểm thang `0,5 – 5,0` sao và lưu riêng trên `data/user_app.sqlite3`.
2. **Dashboard Báo cáo Trực quan hóa (`Streamlit` — `src/dashboard/app_week4.py`):** 6 tab trực quan hóa bối cảnh, tiền xử lý, benchmark lưu trữ, đối sánh mô hình và bảng đối chiếu song song Lịch sử vs Gợi ý (Explainable UI).

---

## CHƯƠNG 9. KẾT LUẬN, HẠN CHẾ VÀ HƯỚNG PHÁT TRIỂN

### 9.1. Tổng kết Kết quả Đạt được
Đồ án đã hoàn thành **100% các mục tiêu kỹ thuật và thực nghiệm** cam kết trong Đề xuất đề tài và Báo cáo tiến độ: xây dựng thành công Medallion Lakehouse 3 tầng, chứng minh định lượng ưu thế Parquet Snappy trên 25 triệu dòng (`-76,95%` dung lượng, tăng tốc tới `43,27x`), tối ưu phân vùng và tầng Gold (`0%` phim đã xem), tối ưu siêu tham số `ParamGridBuilder` (`Test RMSE = 0,8067`), đánh giá đầy đủ `RMSE / Precision@10 / Recall@10 / NDCG@10`, đo đường cong Scalability lên toàn bộ `24,27M` dòng (`~3 phút` với `5 GB` RAM), triển khai thành công **ALS Folding-in (`< 1 ms`)**, **Speed Layer Spark Structured Streaming** và **Web Demo tương tác chuẩn hội đồng**.

### 9.2. Đánh giá Trung thực các Hạn chế Hiện tại
- **Môi trường thực thi cục bộ (`local[*]`):** Các thực nghiệm được chạy đa luồng trên 1 máy trạm Windows do giới hạn tài nguyên môn học (chưa bao gồm chi phí truyền tải mạng giữa nhiều máy vật lý trên cụm YARN/Kubernetes). Tuy nhiên, toàn bộ mã nguồn PySpark đã viết chuẩn phân tán và có thể triển khai nguyên vẹn lên cụm nhiều nút mà không cần sửa đổi logic.
- **Thuật toán Explicit ALS & Top-N Ranking:** Mô hình hiện ưu tiên tối ưu dự đoán điểm sao (`RMSE`), chưa kết hợp nhánh Implicit Feedback cho bài toán tối đa hóa `Precision@10 / NDCG@10`.
- **Tầng lưu trữ và phục vụ:** Tầng Silver/Gold sử dụng Parquet thuần (chưa tích hợp định dạng bảng Lakehouse như Delta Lake/Apache Iceberg hỗ trợ giao dịch ACID/Time Travel); API FastAPI hiện nạp dữ liệu mẫu bằng Pandas trong RAM (phù hợp quy mô demo 1M nhưng cần chuyển sang Serving Store có chỉ mục khi triển khai 25M thực tế).

### 9.3. Hướng Phát triển
1. **Triển khai phân tán đa nút:** Đóng gói cụm Spark Master + Workers bằng Docker Compose / Kubernetes để đo thêm độ trễ Network Shuffle thực tế.
2. **Nâng cấp lên Lakehouse chuẩn ACID & Serving Store:** Chuyển Parquet thuần sang **Delta Lake** và đồng bộ tầng Gold/Feature Store lên **Redis / DuckDB / PostgreSQL** cho độ trễ phục vụ ổn định ở quy mô hàng chục triệu người dùng.
3. **Mô hình Lai (Hybrid Recommender) & Implicit ALS:** Kết hợp `ALS(implicitPrefs=True)` với đặc trưng văn bản từ `tags_cleaned.parquet` và `genome-scores.csv` nhằm nâng cao đồng thời `NDCG@10`, tính đa dạng và khả năng giải thích.
4. **Tự động hóa vận hành (Orchestration):** Tích hợp Apache Airflow để định kỳ gom đánh giá mới từ tầng Serving đưa ngược về Bronze/Silver và tái huấn luyện mô hình theo lịch.

---

## PHỤ LỤC: HƯỚNG DẪN TÁI LẬP TOÀN BỘ KẾT QUẢ

```powershell
# 1. Tải dữ liệu & Chạy ETL Bronze -> Silver (mẫu 1M / toàn phần 25M)
python src/batch/1_download_data.py
python src/batch/2_bronze_to_silver.py --sample --min-ratings 30

# 2. Chạy Benchmark công bằng CSV vs Parquet trên 25.000.095 dòng
python -u src/benchmark/benchmark_fair_csv_vs_parquet.py --mode full25m --runs 3

# 3. Chạy Tối ưu Gold (0% phim đã xem) & Thực nghiệm phân vùng 4/8/16/24
python -u src/batch/p1_optimized_gold_and_partitions.py

# 4. Chạy Dò siêu tham số ParamGridBuilder & Đánh giá RMSE / Precision@10 / Recall@10 / NDCG@10
python -u src/batch/p1_tuning_and_ranking_eval.py --ranks 10 20 50 --regs 0.01 0.1 1.0 --max-iter 15

# 5. Chạy Đường cong Scalability 1M -> 5M -> 10M -> Full 25M
python -u src/batch/scalability_benchmark.py --driver-memory 5g

# 6. Chạy Speed Layer (Spark Structured Streaming)
python -u src/streaming/data_producer.py --batches 6 --batch-size 300 --interval 0.5 --clean-first
python -u src/streaming/trending_stream_job.py --available-now --reset-checkpoint

# 7. Xuất toàn bộ 7 biểu đồ 300 DPI vào docs/charts/
python src/utils/generate_report_charts.py

# 8. Khởi chạy Web Demo (2 cửa sổ PowerShell)
python -m uvicorn src.web.api:app --host 127.0.0.1 --port 8000
npm.cmd --prefix frontend run dev -- --host 127.0.0.1 --port 5173
```
