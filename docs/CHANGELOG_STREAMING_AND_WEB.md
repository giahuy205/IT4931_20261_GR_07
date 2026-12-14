# Nhật ký Thay đổi & Kịch bản Demo Tổng thể (Spark Structured Streaming + Web Demo Hoàn chỉnh)

> **Nguyên tắc thực hiện:**  
> - **0 tệp code Batch/Spark/Benchmark/Dashboard cũ bị chỉnh sửa** (`src/batch/*`, `src/common/*`, `src/benchmark/benchmark_csv_vs_parquet.py`, `src/dashboard/*`, `data/bronze/*`, `data/silver/*`, `data/gold/*`).  
> - Toàn bộ Speed Layer (`src/streaming/`) và logic Onboarding/Streaming (`src/web/onboarding_and_streaming.py`) được **tách thành module mới hoàn toàn**.  
> - Mọi điểm chỉnh sửa bắt buộc trên Web Demo (`src/web/api.py`, `frontend/src/App.jsx`, `frontend/src/styles.css`) đều được ghi nhận rõ từng mục dưới đây.

---

## 1. Các tệp tạo mới hoàn toàn

| Tệp mới | Vai trò |
| :--- | :--- |
| `src/streaming/data_producer.py` | Script mô phỏng luồng đánh giá phim liên tục (ghi CSV nguyên tử vào `data/streaming_inputs/`, có độ trễ kiểm chứng Watermark & mẫu lỗi kiểm chứng Stream Validation). |
| `src/streaming/trending_stream_job.py` | Job Apache Spark Structured Streaming (Schema tường minh, Stream Validation, Watermark 10 phút, Sliding Window 10 phút trượt 2 phút, Checkpoint, xuất Gold Parquet + JSON snapshot). |
| `data/gold_streaming/trending_movies.parquet` | Bảng Gold Streaming chuẩn Parquet Snappy lưu kết quả Top phim thịnh hành của cửa sổ mới nhất. |
| `data/gold_streaming/trending_latest.json` | Snapshot JSON nhẹ (< 5 KB) chứa Top-12 phim thịnh hành và lịch sử 20 micro-batch gần nhất cho API đọc `< 1 ms`. |
| `src/web/onboarding_and_streaming.py` | Module backend độc lập xử lý: danh sách 19 thể loại, lưu/đọc tùy chọn thể loại yêu thích & loại trừ trên SQLite (`user_preferences`), chọn 8 phim tiêu biểu trong `itemFactors`, và đọc snapshot Streaming. |
| `docs/STREAMING_SPEED_LAYER_GUIDE.md` | Tài liệu giải thích Speed Layer, bảng kết quả kiểm chứng thật và hướng dẫn chạy 2 chế độ. |
| `docs/CHANGELOG_STREAMING_AND_WEB.md` | Tệp đối soát tổng hợp và kịch bản demo 3 phút trước hội đồng này. |

---

## 2. Các chỉnh sửa bắt buộc trên Web Demo (Để kết nối Onboarding & Streaming)

### 2.1. `src/web/api.py`
- **Import mới (dòng 16–23):** Nạp các hàm tiện ích từ `src/web/onboarding_and_streaming.py`.
- **Model đầu vào mới (dòng 47–50):** Thêm `OnboardingBody(liked_genres, excluded_genres, limit)`.
- **Cập nhật `/api/users/{user_id}/recommendations` (dòng 180–244):** Đọc thêm `excluded_genres` từ SQLite `user_preferences` để lọc loại trừ các thể loại người dùng không muốn xem ngay trên cả 3 chế độ (`als_folding_in`, `spark_als`, `popular`), và trả về danh sách `excluded_genres` trong `meta`.
- **Thêm 4 endpoint mới (dòng 277–322):**
  - `GET /api/genres`: Trả về danh sách 19 thể loại phim có trong ma trận mô hình.
  - `GET /api/users/{user_id}/preferences`: Đọc tùy chọn thể loại đã lưu của hồ sơ.
  - `POST /api/users/{user_id}/onboarding/movies`: Lưu thể loại yêu thích/loại trừ và trả về 8 phim tiêu biểu (100% nằm trong `itemFactors` để đảm bảo kích hoạt ngay ALS Folding-in).
  - `GET /api/streaming/trending`: Trả về bảng xếp hạng Top phim thịnh hành thời gian thực từ `data/gold_streaming/trending_latest.json`.

### 2.2. `frontend/src/App.jsx` & `frontend/src/styles.css`
- **Mở rộng điều hướng từ 3 mục lên 5 mục chuẩn học thuật:**
  1. `Tổng quan & Gợi ý` — Hiển thị trạng thái thuật toán (`Spark MLlib ALS` / `ALS Folding-in` / `Bayesian Average`), độ trễ `ms`, bộ lọc thể loại loại trừ và Top gợi ý.
  2. `Khởi tạo Cold-Start` — Luồng Onboarding 2 bước: Bước 1 chọn **Thể loại yêu thích** & **Thể loại loại trừ**; Bước 2 đánh giá nhanh 1-click (**Rất thích 5★ / Khá hay 4★ / Không hợp 1.5★**) trên 8 phim tiêu biểu thuộc `itemFactors` để kích hoạt tức thì **ALS Folding-in**.
  3. `Xu hướng Luồng` — Màn hình giám sát **Speed Layer (Spark Structured Streaming)** với nút tự động làm mới mỗi 3 giây, 4 thẻ KPI (Batch ID, Sự kiện hợp lệ, Sliding Window 10p/2p, Watermark 10p), biểu đồ thanh ngang Top phim thịnh hành và nhật ký micro-batch gần nhất.
  4. `Danh mục & Đánh giá` — Tra cứu & chấm điểm thang 0.5–5.0 sao.
  5. `Lịch sử đánh giá` — Tổng hợp điểm đánh giá Silver + SQLite.
- **Kiểm chứng:** Đã build sạch `npm.cmd --prefix frontend run build` (177 ms) và test end-to-end toàn bộ 4 luồng API (Genres, Onboarding + lọc loại trừ, ALS Folding-in, Streaming Trending).

---

## 3. Kịch bản Trình diễn Trọn vẹn 3 Phút trước Hội đồng Giảng viên

### Chuẩn bị trước giờ thuyết trình (Mở 2 terminal nền, tùy chọn thêm 2 terminal Streaming):
1. **Terminal 1 (FastAPI Backend):** `python -m uvicorn src.web.api:app --reload --port 8000`
2. **Terminal 2 (React Frontend):** `cd frontend; npm.cmd run dev` → mở `http://localhost:5173`
3. *(Tùy chọn để trình diễn luồng nhảy số sống)* **Terminal 3:** `python -u src/streaming/trending_stream_job.py --trigger-seconds 3` và **Terminal 4:** `python -u src/streaming/data_producer.py --batches 0 --batch-size 250 --interval 3`

### Ba màn trình diễn thuyết phục hội đồng:
1. **Phút 1 — Batch Layer (Spark MLlib ALS → Tầng Gold):**
   - Đăng nhập bằng `User ID = 1` → trình bày giao diện hiển thị trạng thái **`Spark MLlib ALS (Batch Gold)`**, `rank = 20, λ = 0.1`, đối chiếu danh sách gợi ý với Lịch sử đánh giá.
2. **Phút 2 — Interactive Cold-Start Onboarding & Online ALS Folding-in (< 1 ms):**
   - Đăng xuất → **Khởi tạo hồ sơ mới** (tự động đưa thẳng vào màn hình **Khởi tạo Cold-Start**).
   - Chọn 2 thể loại yêu thích (ví dụ: *Sci-Fi*, *Animation*) + 1 thể loại loại trừ (ví dụ: *Horror*) → bấm **Cập nhật danh sách 8 phim mẫu**.
   - Bấm nhanh `Rất thích (5★)` cho 2–3 phim → chuyển về **Tổng quan & Gợi ý**:
     - Chỉ rõ thanh thông số kỹ thuật đã chuyển sang **`ALS Folding-in (Online Ridge)`**, độ trễ giải nghiệm `< 1 ms`, bộ lọc **Đã loại: Horror** đang hoạt động, và danh sách gợi ý đổi ngay theo gu vừa chọn!
3. **Phút 3 — Speed Layer (Apache Spark Structured Streaming):**
   - Mở mục **Xu hướng Luồng** → chỉ rõ thông số `Watermark 10 phút`, `Sliding Window 10 phút / trượt 2 phút`, biểu đồ **Top phim thịnh hành** và **Nhật ký micro-batch** cập nhật liên tục mỗi 3 giây.

---

## 4. Nâng cấp Giao diện Netflix, Chi tiết Phim & Tối ưu Tìm kiếm

### 4.1. Backend (`src/web/`)
- **`src/web/als_folding_in.py`:** Chuẩn hóa L2 `item_norm_matrix` và bổ sung `similar_items()` tính Top phim tương đồng theo **ALS Item Cosine Similarity** (`< 2 ms`).
- **`src/web/movie_details_service.py` (tạo mới):** Tra cứu tóm tắt nội dung chính, thời lượng, đạo diễn, diễn viên, điểm IMDb theo `imdbId` (`data/bronze/links.csv`) với cơ chế cache SQLite (`movie_details` trong `data/user_app.sqlite3`), kết hợp Top tag cộng đồng từ `data/silver/tags_cleaned.parquet`.
- **`src/web/api.py`:**
  - Thêm `GET /api/users/{user_id}/home-rows` (hàng *"Vì bạn đã thích..."* từ phim user chấm cao + 3 hàng thể loại có lọc loại trừ).
  - Thêm `GET /api/movies/{movie_id}/similar` (lưới *"Phim tương tự bạn có thể thích"* từ `itemFactors`, fallback theo thể loại).
  - Thêm `GET /api/movies/{movie_id}/details` (nội dung chính + credits + tag cộng đồng).
  - Tối ưu `GET /api/movies` bằng `search_index` dựng sẵn trong RAM (dừng sớm theo `limit`, không block chờ mạng) kèm `GET /api/posters` nạp bù poster nền.
  - Bổ sung `exclude_movie_ids` cho `POST /api/users/{user_id}/onboarding/movies` để bỏ qua phim thật sự khi Onboarding.

### 4.2. Frontend (`frontend/src/App.jsx` & `frontend/src/styles.css`)
- **Top Navbar chuẩn Netflix & Responsive:** Thay sidebar cố định bằng thanh header ngang (trong suốt trên Hero ở đầu trang, chuyển đen mờ `rgba(18, 18, 18, 0.97)` khi cuộn), kính lúp tìm kiếm mở rộng, Avatar Dropdown đổi hồ sơ dùng được cả trên desktop và mobile (`.mobile-bottom-nav`).
- **Full-Bleed Billboard Hero:** Banner tràn toàn chiều rộng (`min-height: 465px`) kèm đoạn mô tả ngắn tự sinh theo ngữ cảnh thuật toán (`Spark ALS` / `ALS Folding-in` / `Phổ biến`).
- **Hàng phim chủ đề & Carousel (`MovieRail`):** Thêm nút cuộn Trái/Phải (`‹` / `›`) khi hover, hàng *"Vì bạn đã thích..."*, 3 hàng thể loại nổi bật, badge phân biệt `● LIVE` vs `Snapshot cuối` cho Streaming.
- **Modal chi tiết (`MovieDetailModal`):** Hỗ trợ phím `Esc`, khóa cuộn nền, pill thể loại, tóm tắt nội dung chính + đạo diễn/diễn viên + `#tag cộng đồng`, và lưới 6 *"Phim tương tự"* bấm chuyển tiếp trực tiếp.
- **Onboarding 1–5★ & Tìm kiếm tức thì:** Cho phép tự chấm `1–5★` trực tiếp trên thẻ, nút `Bỏ qua` không ghi đánh giá giả, căn đều poster `2:3`, và tìm kiếm kèm `AbortController` + nạp poster nền.
