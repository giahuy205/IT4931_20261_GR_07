# Nhật ký Thay đổi & Đối soát Code (Gói nâng cấp P0)

> **Nguyên tắc thực hiện:**  
> 1. **Tuyệt đối không chỉnh sửa code cốt lõi cũ** (`src/batch/*`, `src/common/*`, `src/benchmark/benchmark_csv_vs_parquet.py`, `src/dashboard/*`, `data/benchmark_results.json`).  
> 2. **Tách mới hoàn toàn** các tính năng P0 sang module/script độc lập.  
> 3. **Ghi nhận chi tiết từng điểm chỉnh sửa bắt buộc** (chỉ giới hạn ở tầng Web Demo để tích hợp ALS Folding-in và chuẩn hóa văn phong trình diễn trước hội đồng) để mọi thành viên trong nhóm có thể rà soát hoặc đối chiếu dễ dàng.

---

## 1. Các tệp tạo mới hoàn toàn (Không ảnh hưởng code cũ)

| Tệp mới | Nhiệm vụ P0 | Mô tả ngắn gọn (Dễ hiểu) |
| :--- | :--- | :--- |
| `src/benchmark/benchmark_fair_csv_vs_parquet.py` | **P0 #1** | Script đo benchmark công bằng 1-1 giữa CSV và Parquet Snappy trên **cùng 25.000.095 dòng**, có warm-up, chạy lặp 3 lần lấy trung vị, và kiểm chứng Partition Pruning thực sự trên `rating_year`. |
| `data/benchmark_fair_results.json` | **P0 #1** | Tệp kết quả số liệu thực nghiệm công bằng (tách riêng, không ghi đè `data/benchmark_results.json` cũ). |
| `src/web/als_folding_in.py` | **P0 #2** | Module độc lập đọc `models/als_best_model/itemFactors` và giải nghiệm hồi quy Ridge có trọng số để gợi ý tức thì (< 1 ms) cho người dùng mới (Cold-Start). |
| `docs/P0_BENCHMARK_FAIR_GUIDE.md` | **Docs P0 #1** | Giải thích lý do benchmark cũ bị lệch, bảng số liệu chuẩn sẵn sàng đưa vào báo cáo/slide, hướng dẫn chạy lại. |
| `docs/P0_ALS_FOLDING_IN_GUIDE.md` | **Docs P0 #2** | Giải thích cơ chế ALS Folding-in, công thức toán học, kịch bản demo 2 phút trước giảng viên và bộ Q&A hội đồng. |
| `docs/CHANGELOG_P0_MODIFICATIONS.md` | **Docs Quản trị** | Tệp này — bảng đối soát toàn bộ file mới và các dòng bắt buộc chỉnh sửa trên file cũ. |

---

## 2. Các tệp có sẵn bắt buộc phải chỉnh sửa tối thiểu (Chỉ thuộc Web Demo)

> Toàn bộ pipeline Spark (`src/batch/`, `src/common/`), benchmark cũ (`src/benchmark/benchmark_csv_vs_parquet.py`) và Dashboard Streamlit (`src/dashboard/`) **KHÔNG BỊ CHỈNH SỬA BẤT KỲ DÒNG NÀO**.

### 2.1. `src/web/api.py` (Backend FastAPI của Web Demo)
- **Mục đích chỉnh sửa:** Nối module mới `src/web/als_folding_in.py` vào endpoint gợi ý phim, sửa 1 lỗi ẩn khi tài khoản mới đăng nhập, và bổ sung trường `meta` (thuật toán, độ trễ `ms`, `rank`, `λ`) để giao diện hiển thị minh bạch khi demo trước giảng viên.
- **Chi tiết các vùng đã sửa:**
  1. **Dòng 15:** Thêm `from src.web.als_folding_in import get_folding_in_engine`.
  2. **Dòng 92–103 (`profile_for` & hàm mới `local_ratings_map`):**
     - Đổi tên mặc định của user cũ từ `"Movie fan #{user_id}"` → `"Người dùng #{user_id}"` cho chuẩn mực văn phong báo cáo.
     - Thêm hàm `local_ratings_map(user_id)` đọc danh sách phim người dùng vừa chấm trên SQLite cục bộ.
  3. **Dòng 164–205 (`GET /api/users/{user_id}/recommendations`):**
     - **Trước đây:** User cũ chỉ đọc Gold (và thiếu cột `mean`/`count` nên hiển thị `0 lượt chấm`); user mới chỉ trả về danh sách phim phổ biến, **chưa có ALS Folding-in**; ngoài ra dòng `d["catalog"].count >= 30` bị lỗi Python vì `.count` là phương thức của Pandas DataFrame chứ không phải cột `"count"`.
     - **Sau khi sửa:**
       - Nếu là **user mới đã chấm $\ge 1$ phim** (hoặc user cũ vừa chấm thêm phim mới trong buổi demo) → tự động gọi `get_folding_in_engine().recommend(...)` trả về `source: "als_folding_in"` kèm `meta` (`solve_ms`, `total_ms`, `rank`, `reg_param`, `matched_ratings`).
       - Nếu là **user cũ chưa chấm thêm phim** → đọc tầng Gold, ghép thêm `mean`, `count` từ `catalog` để hiển thị đủ số lượt đánh giá, trả về `source: "spark_als"` kèm `meta`.
       - Nếu là **user mới có 0 đánh giá** → sửa `d["catalog"].count` thành `d["catalog"]["count"]`, trả về `source: "popular"` (Bayesian Average) kèm `meta`.
- **Cách kiểm tra nhanh:**
  ```powershell
  python -c "from src.web import api; print(api.recommendations(next(iter(api.data()['gold_users'])), limit=3)['source'])"
  ```

### 2.2. `frontend/src/App.jsx` (Giao diện Web Demo React)
- **Mục đích chỉnh sửa:**
  1. Chuẩn hóa toàn bộ câu chữ hiển thị theo **văn phong học thuật / trình diễn trước hội đồng giảng viên** (thay các câu chữ giải trí như *"Reelmate"*, *"Cinema Club"*, *"Movie fan"*, *"Tìm phim hay"* bằng *"Hệ thống Gợi ý Phim Cá nhân hóa — IT4931 Nhóm 7"*, *"Đăng nhập thực nghiệm"*, *"Khởi tạo hồ sơ Cold-Start"*, *"Danh mục & Đánh giá phim"*, v.v.).
  2. Bổ sung **thanh trạng thái suy luận kỹ thuật (`.engine-bar`)** ngay trên danh sách gợi ý để giảng viên nhìn thấy trực quan:
     - Thuật toán đang chạy (`Spark MLlib ALS (Batch Gold)` / `ALS Folding-in (Online Ridge)` / `Bayesian Average`).
     - Độ trễ giải nghiệm Ridge tính theo `ms` (`solve_ms`, `total_ms`) và siêu tham số `rank = 20`, `λ = 0.1`, số phim đầu vào `n`.
  3. Hiển thị thông báo phản hồi ngay sau khi người dùng chấm điểm phim để chứng minh hệ thống vừa cập nhật gợi ý trực tuyến bằng **ALS Folding-in** trong vài phần nghìn giây.
  4. Tự động gọi `refresh(user)` khi quay về tab **Tổng quan & Gợi ý** sau khi chấm điểm ở tab **Danh mục & Đánh giá**.

### 2.3. `frontend/src/styles.css` & `frontend/index.html`
- **`frontend/index.html` (dòng 2):** Đổi tiêu đề tab trình duyệt từ `Reelmate — Phim dành cho bạn` → `Hệ thống Gợi ý Phim Cá nhân hóa — IT4931 Nhóm 7`.
- **`frontend/src/styles.css` (dòng 2):**
  - Đổi ký tự nền trên poster phim từ `'R'` → `'M'` (khớp biểu tượng `M MovieRecs`).
  - Thêm bộ style nhỏ `.engine-bar` cho thanh thông số kỹ thuật hiển thị trạng thái thuật toán & độ trễ `ms`.
- **Đã build kiểm chứng:** Chạy `npm.cmd --prefix frontend run build` thành công không lỗi (tạo bản bundle sạch tại `frontend/dist/`).

---

## 3. Hướng dẫn kiểm tra dành cho thành viên trong nhóm

1. **Kiểm tra xem code cũ có bị đụng không:** Chạy `git status` — toàn bộ thư mục `src/batch/`, `src/common/`, `src/dashboard/` và `src/benchmark/benchmark_csv_vs_parquet.py` hoàn toàn nguyên vẹn.
2. **Dành cho thành viên làm Báo cáo / Slide:**
   - Mở `docs/P0_BENCHMARK_FAIR_GUIDE.md` để lấy bảng số liệu Benchmark 25M dòng chuẩn khoa học.
   - Mở `docs/P0_ALS_FOLDING_IN_GUIDE.md` để lấy công thức ALS Folding-in, kịch bản demo 2 phút và bộ câu trả lời Q&A.
3. **Dành cho thành viên chạy Demo kỹ thuật:**
   - Khởi động API + Frontend theo hướng dẫn ở Mục 4 trong `docs/P0_ALS_FOLDING_IN_GUIDE.md`.
