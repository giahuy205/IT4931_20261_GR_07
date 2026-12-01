# Hướng dẫn & Kết quả Thực nghiệm: Benchmark Công bằng CSV vs Parquet (25 Triệu Dòng)

> **Đối tượng đọc:** Toàn bộ thành viên Nhóm 7 (đặc biệt dành cho thành viên cập nhật số liệu vào **Báo cáo Word & Slide thuyết trình**).  
> **Tệp script mới:** `src/benchmark/benchmark_fair_csv_vs_parquet.py` *(không chỉnh sửa script cũ `benchmark_csv_vs_parquet.py`)*.  
> **Tệp kết quả JSON mới:** `data/benchmark_fair_results.json` *(không ghi đè `data/benchmark_results.json` cũ)*.

---

## 1. Vì sao cần làm lại Benchmark này? (Giải thích dễ hiểu)

Ở phiên bản benchmark cũ (`data/benchmark_results.json`), phép đo có một sai lệch rất dễ bị hội đồng phản biện bác bỏ:
- **Bên CSV (tầng Bronze):** chứa toàn bộ **25.000.095 dòng** (`646.84 MB`).
- **Bên Parquet (tầng Silver):** lúc chạy đang ở chế độ mẫu `--sample` nên chỉ có **911.285 dòng** (`13.97 MB`) — ít hơn tới **27,4 lần** số bản ghi!

Do đó, con số cũ *"Parquet tiết kiệm 97,83% dung lượng"* là **không công bằng (so sánh táo với cam)** vì phần lớn dung lượng giảm đến từ việc bỏ đi 24 triệu dòng, không phải nhờ định dạng Parquet.

### Cách khắc phục ở phiên bản Benchmark mới (`benchmark_fair_csv_vs_parquet.py`)
1. **Cùng 100% dữ liệu (Apples-to-Apples):** Chuyển đổi đúng **25.000.095 dòng** của `data/bronze/ratings.csv` sang Parquet nén Snappy phân vùng theo `rating_year` (giữ nguyên đúng 4 cột dữ liệu gốc `userId, movieId, rating, timestamp`).
2. **Kiểm chứng chéo tự động (`assert`):** Mọi truy vấn đếm dòng đều bắt buộc kết quả của CSV và Parquet **khớp nhau 100%** tới từng bản ghi.
3. **Loại bỏ sai số khởi động (Warm-up + Đo lặp):** Chạy 1 lượt làm nóng (warm-up) trước khi bấm giờ, sau đó chạy lặp **3 lần** và lấy **Trung vị (Median)** để tránh nhiễu hệ điều hành.
4. **Bổ sung Query 4 kiểm chứng Partition Pruning thực sự:** Truy vấn lọc theo đúng cột phân vùng `rating_year == 2018` để thể hiện sức mạnh của kiến trúc phân vùng thư mục.

---

## 2. Bảng Kết quả Thực nghiệm Chuẩn (Sẵn sàng đưa vào Báo cáo & Slide)

- **Tập dữ liệu kiểm chứng:** MovieLens 25M — **25.000.095 bản ghi** (giống hệt nhau ở cả CSV và Parquet).
- **Cấu hình thực thi:** Apache Spark (`local[*]`, 10 GB Driver Memory, AQE bật, nén Snappy, phân vùng theo `rating_year`).
- **Thời gian chuyển đổi toàn bộ 25M dòng CSV → Parquet Snappy:** `37,40 giây`.

### 2.1. Hiệu năng Lưu trữ (Storage Footprint — 25.000.095 dòng)

| Định dạng lưu trữ | Số dòng | Dung lượng dữ liệu | Tỷ lệ nén | Mức tiết kiệm |
| :--- | ---: | ---: | ---: | ---: |
| **CSV gốc (Row-oriented)** | 25.000.095 | **646,84 MB** | 1,00x | — |
| **Parquet Snappy (Columnar)** | 25.000.095 | **149,12 MB** *(150,29 MB gồm metadata)* | **4,34x** | **Giảm 76,95%** |

### 2.2. Hiệu năng Truy vấn (Median của 3 lần chạy sau Warm-up)

| Truy vấn thực nghiệm | Số bản ghi khớp (CSV = Parquet) | CSV (Median) | Parquet Snappy (Median) | Tốc độ tăng (Speedup) | Cơ chế tối ưu chính |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **Q1. Full Scan & Count** (`count()`) | 25.000.095 | 2,756 s | **0,852 s** | **3,23x** | Đọc metadata footer Parquet |
| **Q2. Column Pruning** (`groupBy("movieId").agg(avg, count)`) | 25.000.095 | 7,311 s | **2,192 s** | **3,34x** | Chỉ đọc 2/4 cột (`movieId`, `rating`) |
| **Q3. Predicate Pushdown & Vectorized Read** (`rating >= 4.5`) | 5.813.013 | 5,281 s | **0,418 s** | **12,63x** | Chỉ đọc 1 cột `rating` + nén Dictionary/RLE |
| **Q4. Partition Pruning thực sự** (`rating_year == 2018`) | 1.310.810 | 9,433 s | **0,218 s** | **43,27x** | Chỉ quét đúng 1/25 thư mục phân vùng (`rating_year=2018`) |

> **Gợi ý câu kết luận cho Slide/Báo cáo:**  
> *"Trên cùng tập dữ liệu 25.000.095 bản ghi MovieLens 25M (kiểm chứng khớp 100% số dòng, đo lặp 3 lần sau warm-up), việc lưu trữ bằng Parquet nén Snappy kết hợp phân vùng theo `rating_year` giúp **tiết kiệm 76,95% dung lượng ổ đĩa (từ 646,84 MB xuống 149,12 MB)**, tăng tốc truy vấn tổng hợp **3,34x**, tăng tốc lọc cột điều kiện **12,63x** và đạt mức tăng tốc lên tới **43,27x** nhờ cơ chế Partition Pruning khi truy vấn theo năm."*

---

## 3. So sánh nhanh: Số liệu Cũ vs Số liệu Mới (Để nhóm cập nhật Báo cáo)

| Hạng mục | Số liệu cũ (Lệch 25M vs 0,91M) | Số liệu mới chuẩn (25M vs 25M) | Khuyến nghị |
| :--- | :--- | :--- | :--- |
| Tiết kiệm dung lượng | 97,83% (646,84 MB → 14,03 MB) | **76,95% (646,84 MB → 149,12 MB)** | **Thay thế trong báo cáo/slide** |
| Scan & Count | 7,10x | **3,23x (2,756 s → 0,852 s)** | **Thay thế trong báo cáo/slide** |
| GroupBy (Column Pruning) | 4,72x | **3,34x (7,311 s → 2,192 s)** | **Thay thế trong báo cáo/slide** |
| Filter `rating >= 4.5` | 5,79x | **12,63x (5,281 s → 0,418 s)** | **Thay thế trong báo cáo/slide** |
| Partition Pruning (`year=2018`) | *(Chưa có)* | **43,27x (9,433 s → 0,218 s)** | **Bổ sung mới — điểm nhấn rất mạnh!** |

---

## 4. Hướng dẫn chạy lại Benchmark (Dành cho thành viên kỹ thuật)

Mở PowerShell tại thư mục gốc dự án:

```powershell
# Chế độ chuẩn: So sánh công bằng trên toàn bộ 25 triệu dòng (chạy mất ~2 phút, tự dọn file tạm)
python -u src/benchmark/benchmark_fair_csv_vs_parquet.py --mode full25m --runs 3

# (Tùy chọn) Chế độ nhanh: So sánh công bằng 1-1 trên tập Silver hiện tại (~911 nghìn dòng)
python -u src/benchmark/benchmark_fair_csv_vs_parquet.py --mode silver --runs 3
```

Sau khi chạy xong, toàn bộ chi tiết 3 lần đo (`runs_sec`), trung vị (`median_sec`), trung bình (`mean_sec`) và số dòng xác thực sẽ được lưu tại `data/benchmark_fair_results.json`.
