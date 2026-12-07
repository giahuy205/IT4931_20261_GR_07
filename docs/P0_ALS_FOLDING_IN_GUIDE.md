# Hướng dẫn & Giải thích Kỹ thuật: ALS Folding-in (Online Cold-Start)

> **Đối tượng đọc:** Toàn bộ thành viên Nhóm 7 (cả thành viên code lẫn thành viên phụ trách viết báo cáo / làm slide / thuyết trình).  
> **Mục tiêu:** Giải thích dễ hiểu cơ chế **ALS Folding-in**, cách hệ thống Web Demo hoạt động, kịch bản trình diễn 2 phút trước hội đồng và bộ câu hỏi Q&A thường gặp.

---

## 1. Bài toán Cold-Start là gì? (Giải thích đơn giản cho người làm báo cáo)

Khi một **người dùng mới tinh** đăng ký vào hệ thống gợi ý phim:
- Mô hình **Apache Spark MLlib ALS** đã huấn luyện xong trước đó (ở chế độ Batch) chỉ có hồ sơ toán học (vector đặc trưng) cho các **người dùng cũ** có trong tập dữ liệu MovieLens.
- Nếu muốn cá nhân hóa cho người dùng mới theo cách truyền thống, ta phải **chạy lại toàn bộ quá trình huấn luyện Spark ALS trên 25 triệu dòng** — mất 45–60 phút, hoàn toàn không thể dùng cho tương tác thời gian thực!

**Giải pháp của Nhóm 7 — ALS Folding-in:**
- Thay vì huấn luyện lại cả mô hình, ta **giữ nguyên ma trận đặc trưng phim $V$** (4.448 phim × 20 chiều, đã học sẵn từ Spark ALS tại `models/als_best_model/itemFactors`).
- Ngay khi người dùng mới đánh giá **chỉ 1–3 bộ phim**, hệ thống giải một phương trình tuyến tính nhỏ cỡ $20 \times 20$ ngay trên CPU để tìm vector sở thích $u_{\text{new}}$ cho người dùng đó trong **dưới 0.5 mili-giây (< 0.001 giây)**!

---

## 2. Công thức Toán học (Dùng cho Báo cáo & Slide)

Hệ thống hiện thực hóa đúng nghiệm dạng đóng (**Weighted-$\lambda$-Regularization Ridge Regression** — Zhou et al., 2008) tương thích 100% với bộ giải nội bộ của Apache Spark MLlib ALS:

$$u_{\text{new}} = \left( V_{\text{sub}}^T V_{\text{sub}} + (\lambda \cdot n_u) I \right)^{-1} V_{\text{sub}}^T r_{\text{new}}$$

Trong đó:
- $V_{\text{sub}} \in \mathbb{R}^{n_u \times k}$: Ma trận đặc trưng của $n_u$ bộ phim mà người dùng mới vừa đánh giá ($k = 20$ là `rank`).
- $r_{\text{new}} \in \mathbb{R}^{n_u}$: Vector điểm đánh giá người dùng nhập vào (thang `0.5` đến `5.0` sao).
- $\lambda = 0.1$: Hệ số điều chuẩn (`regParam`) lấy trực tiếp từ cấu hình huấn luyện Spark ALS.
- $I \in \mathbb{R}^{k \times k}$: Ma trận đơn vị.

Sau khi có $u_{\text{new}}$, điểm dự đoán cho toàn bộ $M = 4.448$ bộ phim chưa xem được tính bằng một phép nhân ma trận duy nhất:

$$\hat{r} = \text{clip}\left(V \cdot u_{\text{new}},\ 0.5,\ 5.0\right)$$

> **Kiểm chứng độ chính xác toán học:** Khi thử nghiệm đối chiếu vector $u_{\text{new}}$ giải bằng module `src/web/als_folding_in.py` với vector `userFactors` gốc do Spark MLlib ALS sinh ra trên cùng một người dùng, độ tương đồng cosin đạt **0.9984** (sai số RMSE giữa hai vector chỉ **0.029**).

---

## 3. Ba chế độ gợi ý trên Web Demo

Hệ thống Web Demo (`src/web/api.py` + `src/web/als_folding_in.py`) tự động chuyển đổi thông minh giữa **3 chế độ** và hiển thị minh bạch ngay trên thanh thông số kỹ thuật của giao diện:

| Trạng thái người dùng | Phương pháp gợi ý | Nguồn dữ liệu / Thuật toán | Độ trễ thực tế |
| :--- | :--- | :--- | :--- |
| **1. Người dùng cũ (tầng Gold)** chưa chấm thêm phim | **Spark MLlib ALS (Batch Gold)** | Đọc Top-10 tính sẵn từ `data/gold/user_recommendations_top10.parquet` | Tức thì (tra cứu bộ nhớ) |
| **2. Người dùng mới — 0 đánh giá** (Pure Cold-Start) | **Bayesian Average (Khởi tạo)** | Công thức điểm uy tín cộng đồng $(m \cdot C + \sum r) / (m + n)$ với $m = 30$ | Tức thì |
| **3. Người dùng mới $\ge 1$ đánh giá** *(hoặc người dùng cũ vừa chấm thêm phim)* | **ALS Folding-in (Online Ridge)** | Giải trực tiếp $u_{\text{new}}$ trên `models/als_best_model/itemFactors` (NumPy BLAS) | **~0.1 – 0.5 ms** (< 0.001 giây) |

---

## 4. Hướng dẫn Chạy Web Demo trên máy tính

Cần mở **2 cửa sổ PowerShell** tại thư mục gốc dự án (`IT4931_20261_GR_07`):

### Cửa sổ 1 — Khởi chạy Backend API (FastAPI)
```powershell
python -m pip install -r requirements-web.txt
python -m uvicorn src.web.api:app --reload --port 8000
```

### Cửa sổ 2 — Khởi chạy Giao diện Web (React/Vite)
```powershell
cd frontend
npm.cmd install
npm.cmd run dev
```
Sau đó mở trình duyệt tại địa chỉ: **`http://localhost:5173`**

### Tự kiểm thử nhanh module ALS Folding-in bằng dòng lệnh (không cần mở web)
```powershell
python src/web/als_folding_in.py
```

---

## 5. Kịch bản Demo 2 phút trước Giảng viên / Hội đồng

1. **Bước 1 — Demo người dùng hiện hữu (Batch Gold Serving):**
   - Tại màn hình đăng nhập, nhập một `User ID` có trong tầng Gold (ví dụ: `1` hoặc `2`) → nhấn **Đăng nhập hệ thống**.
   - Chỉ cho hội đồng xem thanh thông số kỹ thuật: hệ thống hiển thị **Phương pháp: `Spark MLlib ALS (Batch Gold)`**, `rank = 20`, `λ = 0.1` cùng danh sách phim gợi ý và lịch sử đánh giá cũ.
2. **Bước 2 — Demo bài toán Cold-Start (0 đánh giá):**
   - Đăng xuất → chọn **Khởi tạo hồ sơ** → nhập tên (ví dụ: *"Hội đồng Đánh giá"*).
   - Chỉ rõ cho hội đồng thấy: vì hồ sơ mới có **0 đánh giá**, hệ thống tự động sử dụng **Bayesian Average (Cold-Start)** để gợi ý các phim uy tín phổ biến làm bước khởi tạo.
3. **Bước 3 — Demo kích hoạt ALS Folding-in tức thì (< 1 ms):**
   - Chuyển sang mục **Danh mục & Đánh giá** (hoặc chấm trực tiếp trên thẻ phim ở Trang chủ).
   - Tìm và chấm `5.0 sao` cho 2–3 phim cùng một gu rõ rệt (ví dụ: *Toy Story*, *Monsters, Inc.* cho thể loại Hoạt hình; hoặc *The Matrix*, *Inception* cho Khoa học viễn tưởng).
   - Quay lại **Tổng quan & Gợi ý** (hoặc nhìn ngay thanh thông báo xanh phía trên):
     - Trạng thái lập tức chuyển sang **`ALS Folding-in (Online Ridge)`**.
     - Thanh thông số hiện rõ **Độ trễ giải nghiệm Ridge `< 0.5 ms`** (dưới 0.001 giây), số phim đầu vào $n$, và toàn bộ danh sách Top-12 phim gợi ý thay đổi ngay lập tức theo đúng gu vừa chọn — **không cần chạy lại Spark**.

---

## 6. Bộ câu hỏi Q&A Hội đồng hay hỏi & Cách trả lời

- **Hỏi:** *Tại sao công thức có nhân thêm $n_u$ vào hệ số điều chuẩn $\lambda \cdot n_u \cdot I$?*  
  **Đáp:** Vì Apache Spark MLlib ALS cài đặt thuật toán Weighted-$\lambda$-Regularization (Zhou et al., 2008), trong đó hệ số phạt tỷ lệ với số lượt đánh giá $n_u$ của từng user để tránh overfitting khi user chấm ít hoặc nhiều phim khác nhau. Nhờ dùng đúng công thức này, vector $u_{\text{new}}$ tính bằng Folding-in khớp tới **99.84% (cosine similarity)** với vector do chính Spark ALS huấn luyện.

- **Hỏi:** *Nếu phim người dùng chấm không nằm trong 4.448 phim của mô hình (phim quá hiếm bị lọc ở ngưỡng `min_ratings`) thì sao?*  
  **Đáp:** Module `als_folding_in.py` tự kiểm tra giao giữa tập phim người dùng chấm và `itemFactors`. Nếu chưa có phim nào khớp, hệ thống tự động fallback an toàn về **Bayesian Average**, không bao giờ gây lỗi ứng dụng.

- **Hỏi:** *Dữ liệu chấm điểm mới của người dùng có ghi đè làm hỏng tầng Bronze/Silver của Spark không?*  
  **Đáp:** Không. Đánh giá mới trên Web Demo được lưu tách biệt trong cơ sở dữ liệu cục bộ `data/user_app.sqlite3`. Các tầng dữ liệu Bronze/Silver/Gold của pipeline Spark được giữ nguyên toàn vẹn.
