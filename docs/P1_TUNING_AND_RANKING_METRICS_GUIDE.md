# Hướng dẫn & Kết quả Thực nghiệm P1 #2: Tối ưu Siêu tham số (`ParamGridBuilder`) & Đánh giá Xếp hạng Top-10

> **Đối tượng đọc:** Toàn bộ thành viên Nhóm 7 (đặc biệt thành viên phụ trách **Chương Huấn luyện, Đánh giá mô hình & Thuyết trình**).  
> **Bám sát tài liệu:** Đề xuất đề tài (Mục 9.2, 9.3, 9.4, 9.5) & Báo cáo tiến độ (Mục 5.2 — *Tối ưu siêu tham số Spark bằng `ParamGridBuilder`*).  
> **Nguyên tắc an toàn:** Hoàn toàn độc lập, **không ghi đè** mô hình cũ (`models/als_best_model/`) hay JSON cũ (`data/model_comparison_results.json`).  
> **Tệp script mới:** `src/batch/p1_tuning_and_ranking_eval.py`  
> **Đầu ra mới:**  
> - Kết quả thực nghiệm đầy đủ: `data/p1_model_evaluation_results.json`  
> - Mô hình tốt nhất sau tuning: `models/als_p1_tuned_model/`

---

## 1. Quy trình Chia dữ liệu & Dò tìm Siêu tham số (Không rò rỉ tập Test)

Đúng theo nguyên tắc khoa học nêu tại **Mục 9.2 & 9.3 trong Đề xuất đề tài**:
- **Tổng dữ liệu tầng Silver:** `911.285` bản ghi (`6.746` users × `4.448` phim).
- **Chia độc lập (`seed=42`):**
  - **Tập Huấn luyện (`Train_Full` — 80%):** `728.892` bản ghi — dùng nội bộ cho `ParamGridBuilder` + `TrainValidationSplit(trainRatio=0.8)` (tách tiếp 80% sub-train / 20% validation để chọn siêu tham số).
  - **Tập Kiểm thử (`Test` — 20%):** `182.393` bản ghi (`6.583` users có phim phù hợp `rating >= 4.0`) — **TUYỆT ĐỐI không chạm tới khi chọn tham số**, chỉ dùng 1 lần duy nhất để báo cáo kết quả cuối cùng.

---

## 2. Kết quả Dò tìm Siêu tham số `ParamGridBuilder` (9 Tổ hợp)

Thử nghiệm đầy đủ lưới tham số theo Đề xuất đề tài: `rank ∈ {10, 20, 50}` × `regParam ∈ {0.01, 0.1, 1.0}`, `maxIter = 15`, `checkpointInterval = 2` (tổng thời gian dò 9 cấu hình: `241,98 giây`):

| Hạng | `rank` | `regParam` ($\lambda$) | `maxIter` | Validation RMSE | Nhận xét chuyên môn |
| :---: | :---: | :---: | :---: | :---: | :--- |
| **1 (Tối ưu)** | **50** | **0,1** | 15 | **0,8141** | **Cấu hình tốt nhất** — cân bằng tối ưu giữa năng lực biểu diễn và điều chuẩn |
| 2 | 20 | 0,1 | 15 | 0,8156 | Rất sát mức tối ưu, chi phí suy luận nhẹ hơn |
| 3 | 10 | 0,1 | 15 | 0,8192 | Hơi thiếu chiều đặc trưng tiềm ẩn |
| 4 | 10 | 0,01 | 15 | 0,8642 | Bắt đầu có dấu hiệu Overfitting |
| 5 | 20 | 0,01 | 15 | 0,9034 | Overfitting tăng khi tăng `rank` với $\lambda$ quá nhỏ |
| 6 | 50 | 0,01 | 15 | 0,9372 | Overfitting nặng (càng nhiều chiều càng khớp nhiễu) |
| 7 | 10 | 1,0 | 15 | 1,3178 | **Underfitting nặng** — phạt $L_2$ quá mạnh làm triệt tiêu vector ẩn |
| 8 | 20 | 1,0 | 15 | 1,3178 | Underfitting nặng |
| 9 | 50 | 1,0 | 15 | 1,3178 | Underfitting nặng |

> **Kết luận dễ hiểu cho báo cáo:** Hệ số điều chuẩn $\lambda = 0,1$ là vùng tối ưu rõ ràng. Khi $\lambda$ quá nhỏ (`0,01`), tăng `rank` làm mô hình bị Overfitting (`0,8642 → 0,9372`); khi $\lambda$ quá lớn (`1,0`), mô hình bị Underfitting (`1,3178`); còn tại $\lambda = 0,1$, tăng `rank` từ `10 → 20 → 50` giúp sai số giảm đều và đạt tốt nhất tại **`rank = 50, regParam = 0,1`**.

---

## 3. Bảng Đối sánh Toàn diện 4 Mô hình (RMSE + Top-10 Ranking trên Tập Test Độc lập)

Đánh giá trên cùng **6.583 users** của tập Test 20% (ngưỡng phim phù hợp `rating >= 4.0★`, loại trừ hoàn toàn các phim user đã xem trong tập Train trước khi xếp hạng Top-10):

| Mô hình | Kiến trúc | Test RMSE ↓ | Precision@10 ↑ | Recall@10 ↑ | NDCG@10 ↑ | Thời gian Train | Thời gian sinh Top-10 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Scikit-learn TruncatedSVD** *(Zero-imputed — gốc)* | Đơn máy | 2,6898 | **0,2331** | **0,2293** | **0,3197** | 0,26 s | 0,46 s |
| **2. Scikit-learn Mean-Centered SVD** *(User-bias — công bằng hơn)* | Đơn máy | 0,8917 | 0,1621 | 0,1409 | 0,2178 | 0,22 s | 0,56 s |
| **3. Spark MLlib ALS (Mặc định: `rank=20, λ=0.1`)** | Phân tán | 0,8091 | 0,0309 | 0,0317 | 0,0335 | 15,23 s | 0,54 s |
| **4. Spark MLlib ALS (Tối ưu ParamGrid: `rank=50, λ=0.1`)** | Phân tán | **0,8067** | 0,0372 *(+20,4%)* | 0,0381 *(+20,2%)* | 0,0412 *(+23,0%)* | *(Grid: 241,98 s)* | 0,92 s |

---

## 4. Giải thích Khoa học 3 Phát hiện Quan trọng (Rất ấn tượng khi bảo vệ!)

### Phát hiện 1: So sánh công bằng hơn với Mean-Centered SVD
- Ở báo cáo giữa kỳ, `TruncatedSVD` gốc có `Test RMSE = 2,6898` do coi toàn bộ ô chưa đánh giá là `0`.
- Khi điều chỉnh công bằng bằng **Mean-Centered SVD** (trừ điểm trung bình cá nhân của từng user trên các ô đã chấm trước khi phân rã, rồi cộng lại khi dự đoán), sai số giảm mạnh từ `2,6898` xuống **`0,8917`**.
- **Dù vậy, Apache Spark MLlib ALS tối ưu (`0,8067`) vẫn vượt trội rõ rệt (giảm thêm 9,5% sai số RMSE)** vì ALS chỉ tối ưu hàm mất mát trên các đánh giá thực tế ($R_{\text{obs}}$) thay vì bị nhiễu bởi hàng triệu ô trống — đồng thời có khả năng mở rộng lên 25M dòng mà máy đơn bị OOM.

### Phát hiện 2: Hiệu quả thực tế của `ParamGridBuilder` (`rank=50` vs `rank=20`)
- Không chỉ giảm `Test RMSE` từ `0,8091` → **`0,8067`**, việc tối ưu siêu tham số lên `rank=50` giúp **tăng đồng loạt hơn 20% mọi chỉ số xếp hạng Top-10**:
  - `Precision@10`: `0,0309` → **`0,0372`** (**+20,4%**)
  - `Recall@10`: `0,0317` → **`0,0381`** (**+20,2%**)
  - `NDCG@10`: `0,0335` → **`0,0412`** (**+23,0%**)

### Phát hiện 3: Vì sao Explicit ALS dẫn đầu tuyệt đối về `RMSE`, nhưng Zero-imputed SVD lại có `Precision@10 / NDCG@10` cao hơn?
Đây là hiện tượng kinh điển đã được chứng minh trong nghiên cứu hệ thống gợi ý (*Cremonesi et al., ACM RecSys 2010*):
- **Explicit Spark ALS (`implicitPrefs=False`)** tối ưu thuần túy độ chính xác dự đoán điểm số (`RMSE`). Khi chấm điểm trên toàn danh mục 4.448 phim, nó thường ưu tiên các phim ngách được giới phê bình chấm rất cao (`4.8–5.0★`) nhưng có ít người xem đại chúng → ít trùng với các phim đại chúng mà người dùng đã xem trong tập Test ngẫu nhiên.
- Ngược lại, **Zero-imputed TruncatedSVD** coi mọi ô chưa xem là `0`, nên vô tình hoạt động như mô hình **Implicit Feedback thiên về độ phổ biến (Popularity-biased)** — luôn đề xuất các phim bom tấn nhiều lượt xem nên dễ "trúng" tập Test hơn, dù dự đoán số sao sai lệch nặng (`RMSE = 2,6898`).
- **Hướng nâng cấp đề xuất (trả lời câu hỏi mở rộng của Hội đồng):** Để vừa dự đoán điểm chuẩn vừa tối ưu Top-10 Ranking, trong thực tế sản xuất có thể kết hợp **Implicit ALS (`ALS(implicitPrefs=True)`)** hoặc tầng **Re-ranking có trọng số độ phổ biến** phía sau Explicit ALS.

---

## 5. Hướng dẫn chạy lại Script P1 #2

```powershell
# Chạy đầy đủ lưới tham số theo Đề xuất đề tài (mất ~4 phút):
python -u src/batch/p1_tuning_and_ranking_eval.py --ranks 10 20 50 --regs 0.01 0.1 1.0 --max-iter 15
```
