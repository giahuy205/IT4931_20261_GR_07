# Hướng dẫn & Kết quả Thực nghiệm: Speed Layer — Apache Spark Structured Streaming

> **Đối tượng đọc:** Toàn bộ thành viên Nhóm 7 (cả thành viên kỹ thuật lẫn thành viên phụ trách viết báo cáo / làm slide / thuyết trình).  
> **Bám sát tài liệu:** Đề xuất đề tài (Mục 8.5 — *Thiết kế bài toán xử lý luồng*) & Báo cáo tiến độ (Mục 1.2 — *Speed Layer*).  
> **Nguyên tắc an toàn:** Tách mới hoàn toàn trong thư mục `src/streaming/`, **0 dòng code cũ bị chỉnh sửa**.

---

## 1. Speed Layer giải quyết bài toán gì? (Giải thích dễ hiểu)

- **Batch Layer (Apache Spark MLlib ALS)** huấn luyện mô hình lọc cộng tác trên hàng triệu dòng dữ liệu để cá nhân hóa dài hạn, nhưng không cập nhật tức thời theo từng giây.
- **Speed Layer (Apache Spark Structured Streaming)** bổ sung khả năng **theo dõi luồng đánh giá phát sinh liên tục theo thời gian thực** để trả lời câu hỏi nghiệp vụ: *"Trong 10 phút vừa qua, những bộ phim nào đang được cộng đồng quan tâm và đánh giá nhiều nhất (Real-time Trending Movies)?"*

### Luồng dữ liệu đầu-cuối (End-to-End Speed Layer)
```text
[1] data_producer.py (Mô phỏng người dùng chấm phim liên tục, ghi file CSV nguyên tử)
        │
        ▼
[2] data/streaming_inputs/  (Thư mục giám sát luồng đến)
        │
        ▼
[3] trending_stream_job.py  (Spark Structured Streaming)
    • Đọc luồng bằng Schema tường minh (StructType)
    • Stream Validation: lọc bỏ userId <= 0, movieId <= 0, rating ngoài [0.5, 5.0], null
    • Watermarking (10 minutes): chấp nhận sự kiện đến muộn trong vòng 10 phút
    • Sliding Window (10 minutes, slide 2 minutes): tổng hợp lượt chấm & điểm trung bình
    • Broadcast Join danh mục phim tầng Silver + Trigger micro-batch 3 giây
    • Checkpoint chịu lỗi tại: data/streaming_checkpoint/trending_movies/
        │
        ▼
[4] Sink đầu ra:
    • data/gold_streaming/trending_movies.parquet (Bảng Gold Streaming chuẩn Parquet Snappy)
    • data/gold_streaming/trending_latest.json    (Snapshot siêu nhẹ cho Web API đọc < 1 ms)
        │
        ▼
[5] Web Demo (Tab "Xu hướng Luồng" — tự động làm mới mỗi 3 giây)
```

---

## 2. Kết quả Kiểm chứng Thực tế (Sẵn sàng đưa vào Báo cáo & Slide)

Nhóm đã thực nghiệm phát **6 micro-batch liên tiếp** (`300` dòng/lô = **1.800 dòng**, cố tình chèn `2%` bản ghi lỗi = **36 dòng lỗi** như `userId = -1` hoặc `rating = 9.5`, kèm độ trễ ngẫu nhiên `0–90 giây` để kiểm chứng Watermarking):

| Micro-batch | Số file xử lý | Sự kiện hợp lệ tích lũy trong cửa sổ | Bản ghi lỗi đã bị loại (Stream Validation) | Số phim hoạt động | Thời gian xử lý | Phim thịnh hành #1 |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **Batch #0** *(cold)* | 2 file (600 dòng) | **588 lượt** | 12 dòng lỗi | 342 phim | 5.137 ms | *Forrest Gump* (32 lượt, 4,02★) |
| **Batch #1** *(warm)* | 2 file (600 dòng) | **1.176 lượt** | 24 dòng lỗi | 606 phim | 2.210 ms | *Forrest Gump* (45 lượt, 4,06★) |
| **Batch #2** *(warm)* | 2 file (600 dòng) | **1.764 lượt** | **36 dòng lỗi (100% lọc sạch)** | **831 phim** | **1.968 ms** | *Star Wars: Episode V* (56 lượt, 4,07★) |

> **Nhận xét kỹ thuật nổi bật cho Slide/Báo cáo:**
> 1. **Stream Validation chính xác 100%:** Toàn bộ `36 / 36` bản ghi sai định dạng/ngoài miền bị lọc bỏ ngay đầu luồng, giữ lại đúng `1.764` sự kiện hợp lệ.
> 2. **Đáp ứng tiêu chí thời gian thực:** Sau batch khởi động đầu tiên, mỗi micro-batch chỉ mất **1,97 – 2,21 giây**, nhỏ hơn chu kỳ kích hoạt `trigger = 3 seconds`, không bị dồn ứ (backpressure).
> 3. **Cơ chế chịu lỗi (Fault Tolerance):** Toàn bộ tiến độ đọc file và trạng thái cửa sổ được lưu tại `data/streaming_checkpoint/trending_movies/`.

---

## 3. Hướng dẫn Chạy Speed Layer (2 Chế độ)

### Chế độ A — Kiểm thử nhanh (Phát 6 lô rồi xử lý 1 lượt và tự dừng)
```powershell
# Bước 1: Sinh 6 lô sự kiện mẫu vào data/streaming_inputs/
python -u src/streaming/data_producer.py --batches 6 --batch-size 300 --interval 0.5 --clean-first

# Bước 2: Chạy Spark Structured Streaming xử lý toàn bộ lô hiện có
python -u src/streaming/trending_stream_job.py --available-now --reset-checkpoint
```

### Chế độ B — Demo trực tiếp thời gian thực trước Hội đồng (Mở song song với Web Demo)
- **Cửa sổ 1 (Spark Structured Streaming — lắng nghe mỗi 3 giây):**
  ```powershell
  python -u src/streaming/trending_stream_job.py --trigger-seconds 3
  ```
- **Cửa sổ 2 (Producer — phát 250 lượt đánh giá mới mỗi 3 giây):**
  ```powershell
  python -u src/streaming/data_producer.py --batches 0 --batch-size 250 --interval 3
  ```
- Trên trình duyệt Web Demo (`http://localhost:5173`), mở mục **Xu hướng Luồng** (bật sẵn *Tự động làm mới 3s*) — giảng viên sẽ nhìn thấy `Batch ID`, biểu đồ **Top phim thịnh hành** và **Nhật ký micro-batch** nhảy số liên tục theo thời gian thực!

---

## 4. Câu hỏi Q&A Hội đồng hay hỏi về Streaming

- **Hỏi:** *Tại sao không dùng Streaming để huấn luyện lại ALS theo từng bản ghi?*  
  **Đáp:** Spark MLlib ALS là thuật toán phân rã ma trận lặp (Batch), không hỗ trợ cập nhật trọng số đơn lẻ. Do đó nhóm áp dụng **Kiến trúc Lambda (Hybrid Batch + Speed)**: Batch Layer huấn luyện ALS định kỳ, **ALS Folding-in** xử lý cá nhân hóa tức thời (< 1 ms) cho user mới, còn **Speed Layer (Structured Streaming)** tập trung thống kê xu hướng thịnh hành (Trending Movies) theo cửa sổ trượt thời gian thực.

- **Hỏi:** *Watermarking `10 minutes` có tác dụng gì trong bài toán này?*  
  **Đáp:** Trong mạng thực tế, sự kiện từ ứng dụng di động/web có thể đến chậm vài phút. Watermark 10 phút giúp Spark vẫn cộng gộp đúng các đánh giá đến muộn vào đúng cửa sổ thời gian của nó, đồng thời tự động dọn dẹp trạng thái (State Store) của các cửa sổ quá cũ để tránh tràn RAM khi chạy dài ngày.
