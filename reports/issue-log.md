# Issue log – Checkpoint 6

Mức độ: P0 = chặn demo hoặc sai kết quả chính, P1 = lỗi lớn về tái lập/phục hồi/serving, P2 = lỗi phụ/tài liệu.
Hạn "Buổi 15" là trước buổi bảo vệ cuối kỳ. Người phụ trách là đề xuất, nhóm chốt lại trong buổi họp.

| ID | Mức | Mô tả / bằng chứng | Người phụ trách | Hạn | Test xác nhận | Trạng thái |
|---|---|---|---|---|---|---|
| I01 | P1 | Tầng Bronze chỉ được kiểm sha256 ở `storage.py`, sau khi `clean.py` đã ghi đè Silver: file gốc bị sửa vẫn sinh ra Silver mới. Đã sửa: `clean.py` gọi `require_bronze()` trước khi bật Spark, `run_pipeline.py` kiểm lại ở bước preflight. | Đậu Hà Văn | Buổi 14 | T05 (b), `tests/test_mini_fixture.py` | ĐÃ SỬA |
| I02 | P1 | Silver và Gold ghi đè thẳng vào thư mục đích: job chết giữa chừng hoặc quality gate FAIL thì bảng cũ đã bị thay bằng bảng sai. Đã sửa: ghi vào `<tên>.staging`, kiểm tra đạt mới đổi tên (`pipeline/publish.py`). | Đậu Hà Văn | Buổi 14 | T05 (d), `tests/test_publish.py` | ĐÃ SỬA |
| I03 | P1 | Chạy lại cùng snapshot thì 5 dòng của bảng câu 1 (vd HPG 02/2022, HUE 02/2025) và 7 dòng của bảng khí hậu tháng lệch 0,01 so với bản đã commit: trung bình tính bằng double phụ thuộc thứ tự cộng, rơi đúng ,xx5 thì làm tròn lúc lên lúc xuống. Đã sửa trong `analysis.py` bằng `exact_avg` (cộng decimal). | Đậu Hà Văn | Buổi 14 | F04 so hash bảng câu 1/câu 2, `test_exact_avg_same_result_in_any_order` | ĐÃ SỬA |
| I04 | P2 | `advanced.py` (phần mở rộng) còn dùng `F.round(F.avg(...))` trên double nên có thể lệch 0,01 giữa các lần chạy như I03. Không nằm trên đường chạy chính clean -> analysis -> storage. | Phan Duy Minh Thắng | Buổi 15 | thêm bảng a1, a5 vào phép so hash của F04 | MỞ |
| I05 | P2 | Gold kiểm số dòng bằng hằng số 34 x 120 nên không chạy được trên bộ dữ liệu nhỏ. Đã sửa: số dòng mong đợi = số file trong manifest x 12. | Đậu Hà Văn | Buổi 14 | T01, T03 | ĐÃ SỬA |
| I06 | P2 | Cột `latitude`, `longitude` của Silver bị Spark hiểu là `decimal(6,4)`/`decimal(7,4)` (tìm thấy khi review checkpoint 3). Đã ép về double. | Đậu Hà Văn | Buổi 14 | `test_location_dim_coordinates_are_double` | ĐÃ SỬA |
| I07 | P1 | Hướng dẫn và test mới chỉ chạy thử trên Linux (Ubuntu 22.04). Trên Windows mới có test đường dẫn, chưa chạy lại toàn bộ bước 2-6 của README. | Lê Trần Khánh Tùng | Buổi 15 | làm lại bước 2-6 trên Windows, T01-T06 6/6 PASS | MỞ |
| I08 | P2 | Code đồ án 4-6 ở nhánh `checkpoint-4/5/6`, nhánh `main` vẫn là bản đồ án 2. Ai clone mặc định sẽ không có hướng dẫn mới. | Lê Trần Khánh Tùng | Buổi 15 | `git clone` không có `-b` rồi làm theo README | MỞ |
| I09 | P2 | Benchmark đo trên server dùng chung (load 60-130 trên 80 lõi) nên thời gian dao động. Đã đo xen kẽ 3 cách trong cùng vòng và lấy trung vị, chưa đo trên máy riêng. | Lê Anh Quân | Buổi 15 | chạy lại `bench/serving_bench.py` trên laptop, so trung vị | MỞ |
| I10 | P2 | Tháng 12/2025 bị đánh dấu thiếu vì ngày 31/12/2025 thiếu giá trị mưa lúc 00:00 ngày 1/1/2026 (giới hạn của snapshot, không phải lỗi code). Gold có cột `is_complete_month` để người dùng biết. | Đậu Hà Văn | | `gold_sample.csv`, `/api/status` (incomplete_months) | CHẤP NHẬN |
