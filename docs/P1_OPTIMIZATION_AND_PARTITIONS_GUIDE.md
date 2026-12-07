# Hướng dẫn & Kết quả Thực nghiệm P1 #1: Tối ưu Tầng Gold & Thử nghiệm Phân vùng Spark

> **Đối tượng đọc:** Toàn bộ thành viên Nhóm 7 (cả thành viên kỹ thuật lẫn thành viên viết báo cáo / làm slide).  
> **Bám sát tài liệu:** Đề xuất đề tài (Mục 8.4, Mục 9.5, Tuần 7–8) & Báo cáo tiến độ (Mục 5.1, Mục 5.2).  
> **Nguyên tắc an toàn:** Hoàn toàn độc lập, **không chỉnh sửa** các file cũ (`2_bronze_to_silver.py`, `3_train_and_compare_models.py`, `data/gold/`).  
> **Tệp script mới:** `src/batch/p1_optimized_gold_and_partitions.py`  
> **Tệp đầu ra mới:**  
> - Tầng Gold tối ưu (0% phim đã xem): `data/gold_p1/user_recommendations_top10_unseen.parquet`  
> - Số liệu thực nghiệm phân vùng: `data/p1_partition_benchmark.json`

---

## 1. Kiểm toán & Tối ưu hóa Tầng Gold (Loại bỏ 100% Phim đã xem)

### 1.1. Vấn đề phát hiện trên tầng Gold cũ
Theo Đề xuất đề tài (Mục 9.5): *"Tạo danh sách Top-10 phim có điểm dự đoán cao nhất cho từng người dùng, **loại bỏ các phim người dùng đã đánh giá**."*

Tuy nhiên, hàm `als_model.recommendForAllUsers(10)` của Spark MLlib **không tự động loại phim đã xem**. Khi chạy kiểm toán định lượng trên file `data/gold/user_recommendations_top10.parquet` cũ (5.000 users × 10 phim = 50.000 dòng gợi ý), script phát hiện:
- Có tới **7.312 / 50.000 gợi ý (`14,62%`)** bị trùng với các bộ phim người dùng **đã đánh giá trong quá khứ**!
- Nếu tầng giao diện lọc bỏ các phim này sau khi đọc Gold, nhiều người dùng chỉ còn 5–7 phim thay vì đủ Top-10.

### 1.2. Bốn kỹ thuật tối ưu Spark áp dụng trong Gold P1
1. **`left_anti` Join loại phim đã xem + Sinh dư ứng viên (`candidate_pool = 100`):** Sinh trước Top-100 ứng viên cho mỗi user, dùng `left_anti` join với lịch sử `ratings_cleaned.parquet` để loại sạch phim đã xem, sau đó dùng `Window` lấy đúng Top-10 phim hoàn toàn mới mẻ.
2. **`DataFrame.cache()` & `unpersist()`:** Lưu tạm trong RAM trước các lệnh đếm/ghi nhiều lần, loại bỏ hoàn toàn hiện tượng Spark phải chạy lại DAG nhiều lượt.
3. **Broadcast Hash Join (`F.broadcast(movies_df)`):** Bảng `movies_cleaned` chỉ có ~62.000 dòng (~2 MB) nên được broadcast tới toàn bộ phân vùng thay vì thực hiện Sort-Merge Join gây shuffle nặng.
4. **Tránh Global Sort tốn kém:** Thay `.orderBy("userId", "rank_order")` (gây full shuffle toàn cục) bằng `.repartition(4, "userId").sortWithinPartitions("userId", "rank_order")`, vừa tránh tạo quá nhiều file nhỏ (Small Files Problem) vừa giữ đúng thứ tự trong từng phân vùng Parquet.

### 1.3. Bảng Đối chiếu Kết quả (Sẵn sàng chép vào Báo cáo / Slide)

| Tiêu chí kiểm toán (5.000 users × Top-10) | Gold cũ (`data/gold/`) | Gold P1 tối ưu (`data/gold_p1/`) | Mức cải thiện |
| :--- | ---: | ---: | :--- |
| Tổng số dòng gợi ý | 50.000 | 50.000 | Giữ nguyên quy mô |
| Số user có đủ trọn 10 phim **chưa xem** | < 5.000 (bị hụt do trùng) | **5.000 / 5.000 (100%)** | Đảm bảo đủ Top-10 |
| Số lượt gợi ý trùng phim **đã xem** | **7.312 dòng (14,62%)** | **0 dòng (0,00%)** | **Loại bỏ 100% trùng lặp** |
| Thời gian sinh & ghi Gold P1 (5.000 users) | — | **11,67 giây** *(tổng pipeline: 24,93s)* | Nhanh, ổn định |

---

## 2. Thực nghiệm Cấu hình Phân vùng Apache Spark (4, 8, 16, 24 Partitions)

Đáp ứng trực tiếp yêu cầu **Mục 9.5 & Tuần 8 trong Đề xuất đề tài**: *"Thay đổi số lượng phân vùng dữ liệu (ví dụ 4, 8 và 16 phân vùng) để đo thời gian huấn luyện và truy vấn trong cùng môi trường."*

### 2.1. Thiết lập thực nghiệm
- **Tập dữ liệu:** 911.285 bản ghi Silver sạch (`ratings_cleaned.parquet`).
- **Biến kiểm soát:** Tắt tạm `adaptive.coalescePartitions` trong lúc đo để đánh giá đúng hiệu ứng thật của từng mức phân vùng `p ∈ {4, 8, 16, 24}` (đặt đồng bộ `repartition(p, "userId")`, `spark.sql.shuffle.partitions = p`, `numUserBlocks = p`, `numItemBlocks = p`).
- **Tác vụ đo:** (1) Truy vấn Spark SQL `groupBy("movieId").agg(avg, count)` lặp 3 lần lấy **Trung vị (Median)** sau warm-up; (2) Huấn luyện Spark ALS (`rank=20`, `maxIter=10`, `regParam=0.1`) và đánh giá Test RMSE.

### 2.2. Bảng Kết quả Thực nghiệm Phân vùng (Sẵn sàng đưa vào Báo cáo / Slide)

| Số phân vùng (`partitions`) | Truy vấn GroupBy (Median 3 lần) | Thời gian Train ALS (`iter=10`) | Thời gian Eval | Test RMSE | Nhận xét hiệu năng |
| :---: | :---: | :---: | :---: | :---: | :--- |
| **4 partitions** | **0,167 s** | **10,18 s** | **1,507 s** | 0,8126 | **Nhanh nhất ở quy mô 1M dòng** (ít overhead shuffle nhất) |
| **8 partitions** | 1,775 s *(có GC pause ở run 2)* | 28,13 s | 6,275 s | 0,8136 | Bắt đầu phát sinh chi phí quản lý block & GC |
| **16 partitions** | 0,302 s | 18,70 s | 1,799 s | 0,8140 | Cân bằng tốt cho truy vấn SQL song song |
| **24 partitions** | 0,876 s | 80,67 s | 2,719 s | 0,8154 | **Over-partitioning** trên 1M dòng (chậm gấp 7,9x so với 4 partitions) |

### 2.3. Phân tích Chuyên môn (Điểm cộng lớn khi trả lời Hội đồng)
1. **Hiện tượng Over-partitioning trên tập mẫu 1M dòng:**
   - Tập 911.285 dòng chỉ nặng ~14 MB trên đĩa (~30 MB trong RAM). Khi chia thành **24 partitions**, mỗi phân vùng chỉ còn ~1,2 MB.
   - Với thuật toán ALS, số lượng cặp block trao đổi dữ liệu giữa các vòng lặp tăng theo bình phương $p \times p$: từ $4 \times 4 = 16$ cặp (ở 4 partitions) tăng lên $24 \times 24 = 576$ cặp (ở 24 partitions — gấp **36 lần**). Chi phí lập lịch Task, tạo file shuffle và dọn rác JVM (GC) áp đảo hoàn toàn thời gian tính toán thực!
2. **Ý nghĩa thiết kế cho quy mô 25M dòng & vai trò của AQE:**
   - Công thức chia phân vùng chuẩn trong Big Data là giữ kích thước mỗi phân vùng khoảng **32 – 128 MB** trên bộ nhớ. Do đó: **4–8 partitions** tối ưu cho tập mẫu 1M dòng, còn **16–24 partitions** phù hợp khi chạy toàn bộ **25 triệu dòng**.
   - Đây cũng là minh chứng thực nghiệm rõ ràng giải thích vì sao hệ thống cần bật **Adaptive Query Execution (`spark.sql.adaptive.coalescePartitions.enabled = true`)** trong `spark_session.py` để Spark tự động gộp các phân vùng nhỏ khi dữ liệu chưa đủ lớn.
3. **Tính nhất quán độ chính xác:** Dù thay đổi số phân vùng từ 4 đến 24, sai số `Test RMSE` gần như giữ nguyên ổn định (~`0,8126 – 0,8154`), khẳng định tính đúng đắn của thuật toán phân tán.

---

## 3. Hướng dẫn chạy lại Script P1 #1

```powershell
# Chạy với cấu hình mặc định (5.000 users Gold P1 + benchmark 4, 8, 16, 24 partitions)
python -u src/batch/p1_optimized_gold_and_partitions.py

# Hoặc tùy biến số phân vùng cần đo:
python -u src/batch/p1_optimized_gold_and_partitions.py --partitions 4 8 16 24 --max-users 5000
```
