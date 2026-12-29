# Đóng góp của thành viên

Minh chứng trong file này lấy từ lịch sử git của repo (`git log --all --format='%h %an %s'`). Việc không để lại commit
(họp nhóm, tìm tài liệu, làm slide ngoài repo...) do từng thành viên tự trình bày khi bảo vệ.

## Tổng hợp

| Thành viên | MSSV | Commit | Phần chính |
|---|---|---|---|
| Đậu Hà Văn | 21T1020826 | 12 | code pipeline, đồ án 4, 5, 6, 7 |
| Lê Trần Khánh Tùng | 21T1020819 | 7 | tạo repo, checkpoint 3, chạy trên Windows |
| Phan Duy Minh Thắng | 21T1020694 | 0 | I04 sau tag `final` |
| Lê Anh Quân | 22T1020710 | 0 | I09 sau tag `final` |

## Đậu Hà Văn

Nhiệm vụ và minh chứng:

| Phần | Việc đã làm | Minh chứng |
|---|---|---|
| Pipeline ban đầu | ingest có manifest và sha256, làm sạch R1-R6, 3 câu hỏi, phần mở rộng A1-A9, kiểm chứng bằng pandas và dữ liệu ngày, web | commit `a2a4a59`; `pipeline/`, `web/` |
| Đồ án 4 | bộ đo `bench/clean_bench.py` đọc event log của Spark; thí nghiệm E01 (persist), 128,4 s xuống 81,2 s, output giống từng dòng | commit `d0507a0`, `2d75def`, `5701d22`, `cc74f10`, `31fadf8`; tag `cp4-baseline`, `cp4-optimized` |
| Đồ án 5 | tầng Gold, Spark SQL view, API top-rain, quality gate 9 kiểm tra, benchmark CSV/Parquet | commit `f50973f`, `b889f20`; tag `cp5` |
| Đồ án 6 | `run_pipeline.py` (kiểm môi trường, run_id, log, mã thoát), kiểm Bronze trước Spark, ghi qua `.staging`, `exact_avg`, bộ T01-T06 với oracle Python thuần, `/api/status` | commit `f1b002f`, `b61245f`; tag `cp6`; `tests/run_t01_t06.py`, `tests/mini_oracle.py` |
| Đồ án 7 | `demo.py`, chạy lại T01-T06 và F01-F04 ở commit cuối, báo cáo và slide cuối kỳ | commit `ae7d609` và tag `final` |

Một lỗi đã gặp: chạy lại pipeline trên cùng dữ liệu thì 5 dòng bảng câu 1 lệch 0,01. Nguyên nhân là trung bình cộng bằng
double phụ thuộc thứ tự cộng giữa các partition, giá trị rơi đúng ,xx5 khi làm tròn lên khi làm tròn xuống. Cách sửa:
cộng bằng decimal (`exact_avg` trong `pipeline/analysis.py`), thêm test `test_exact_avg_same_result_in_any_order` và
cho F04 so hash bảng câu 1, câu 2.

Giới hạn và hướng phát triển: benchmark mới đo trên server dùng chung, chưa đo trên cluster; pipeline chưa có lịch chạy
và cảnh báo tự động. Nếu làm lại, nhóm nên viết bộ T01-T06 ngay từ checkpoint 3 thay vì đợi đến checkpoint 6, vì lỗi
lệch 0,01 ở trên đã có từ đầu mà không ai phát hiện.

## Lê Trần Khánh Tùng

| Phần | Việc đã làm | Minh chứng |
|---|---|---|
| Repo | tạo repo, danh sách thành viên trong README | commit `0893761`, `00e8c35`, `335c283` |
| Checkpoint 3 | kiểm số dòng trước và sau join trong `clean.py` (lệch là dừng job), chạy Spark trên Windows bằng adapter Hadoop có kiểm sha256 thay cho `winutils.exe`, báo cáo checkpoint 3 | commit `2aa35ad`, `cb364e4`, `584c83d`, `f200de2`; `pipeline/spark_utils.py`, `tests/test_portability.py`, `reports/checkpoint3.md` |

Việc còn mở: I07 (làm lại bước 2-6 README trên Windows, T01-T06 6/6 PASS) và I08 (đưa code lên nhánh `main`).

## Phan Duy Minh Thắng

Trong repo chưa có commit. Việc nhận sau tag `final`: I04, dùng `exact_avg` cho các phép trung bình trong
`pipeline/advanced.py` để bảng a1, a5 chạy lại không lệch; test xác nhận là F04 so thêm hash 2 bảng này.

## Lê Anh Quân

Trong repo chưa có commit. Việc nhận sau tag `final`: I09, chạy lại `python run_pipeline.py --skip-ingest --only
serving_bench` trên máy riêng và so trung vị với `reports/cp6/benchmark.csv`.
