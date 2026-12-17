# Checkpoint 6

Nhóm: Phan Duy Minh Thắng (21T1020694), Lê Anh Quân (22T1020710), Lê Trần Khánh Tùng (21T1020819), Đậu Hà Văn (21T1020826)

Đề tài: phân tích nhiệt độ và lượng mưa theo giờ ở 34 tỉnh/thành Việt Nam (Open-Meteo ERA5, 2016-2025) bằng PySpark

Repo: https://github.com/Riahihi/Big-data, nhánh `checkpoint-6`, tag `cp6`. Bằng chứng trong `reports/cp6/` được chạy
ở commit `f1b002f` (code pipeline của tag `cp6` giống commit này, chỉ khác phần che đường dẫn trong file plan và báo cáo).

## Kiến trúc

```
Open-Meteo API (ERA5)
   | ingest.py: 340 file JSON.gz + manifest.jsonl (sha256, số dòng)
   v
Bronze  data/raw/<ID>/<ID>_<năm>.json.gz       snapshot 3d01598cff1f, 2.980.848 dòng, 32 MB
   | clean.py: kiểm sha256 trước, rồi R1-R6 (trùng, lưới giờ, ngưỡng, nội suy)
   v
Silver  data/clean/hourly (Parquet theo location_id) + data/clean/rejects
   | analysis.py -> data/results (câu 1-3)        storage.py -> Gold + 9 kiểm tra chất lượng
   v
Gold    data/gold/monthly_climate (tỉnh x tháng, 4.080 dòng)
   |
   v
Serving Spark SQL view gold_monthly_climate; FastAPI /api/gold/top-rain, /api/status, /api/health
```

Toàn bộ do `run_pipeline.py` điều khiển: kiểm môi trường và dữ liệu gốc, cấp run_id, chạy từng bước, ghi log.

Chọn batch: dữ liệu là lịch sử theo giờ, cập nhật theo năm, câu hỏi nghiệp vụ là thống kê theo tháng và năm. Không
có nhu cầu kết quả trong vài giây nên streaming chỉ thêm độ phức tạp.

Trade-off:

- Spark chạy `local[8]` trên 1 máy. Với 3 triệu dòng thì đủ (cả đường clean -> storage khoảng 3-4 phút), nhưng chưa
  thử trên cluster.
- Gold chỉ giữ tổng hợp theo tháng. Câu hỏi theo ngày hoặc theo giờ vẫn phải đọc Silver.
- Silver và Gold được ghi vào thư mục `.staging`, kiểm tra xong mới thay bảng cũ. Đổi lại cần gấp đôi dung lượng
  trong lúc ghi.
- Dữ liệu gốc nằm luôn trong git (32 MB) để ai clone về cũng chạy được mà không phải gọi API.

Giới hạn: dữ liệu mô hình ERA5 trên ô lưới khoảng 28 km, không phải số đo trạm. Tháng 12/2025 thiếu mưa giờ cuối
nên bị đánh dấu chưa đủ (I10). Cập nhật năm mới phải chạy `ingest` bằng tay.

## End-to-end

Lệnh:

```bash
python run_pipeline.py --check
python run_pipeline.py --skip-ingest --only clean analysis storage
```

| Mục | Giá trị |
|---|---|
| run_id | `20261217T065805Z-1ee766` |
| commit / cấu hình | `f1b002f`; `local[8]`, driver 8g, bước clean, analysis, storage |
| input snapshot | `3d01598cff1f`: 340 file, 2.980.848 dòng, sha256 khớp manifest |
| thời gian | 221,7 s (clean 121,9; analysis 49,2; storage 49,7) |
| số dòng | Silver 2.980.848 (0 reject, 0 giờ bù); ngày 124.202; Gold 4.080 |
| quality gate | 9/9 PASS |
| trạng thái | SUCCESS, mã thoát 0 |

Kết quả nghiệp vụ: top 5 tỉnh mưa nhiều nhất tháng 9/2024 (bão Yagi) đọc từ Gold là Ninh Bình 807,8 mm, Hưng Yên
782,4, Hà Nội 657,0, Quảng Ninh 635,5, Tuyên Quang 630,8. Tính lại thẳng từ Silver ra đúng kết quả này (kiểm tra SV1).

Bằng chứng: `reports/cp6/full/f01_run1.log`, `f01_run_record.json`, `f01_serving.json`, `f01_quality.json`.
Mỗi lần chạy còn ghi `data/logs/<run_id>/run.json` và 1 dòng trong `data/logs/runs.jsonl` (không commit vì sinh ra
khi chạy).

## Tests

File kết quả: `reports/cp6/test-results.csv` (T01-T06) và `reports/cp6/test-results-full.csv` (F01-F04).
Lệnh chạy lại: `python tests/run_t01_t06.py` và `python tests/run_t01_t06.py --full`.

T01-T06 chạy trên fixture `tests/fixtures/mini`: 3 file thật năm 2020 (Hà Nội, Huế, Đà Nẵng, 26.346 dòng) có chèn 8
lỗi (trùng dòng, mất 2 giờ, nhiệt 99 độ, mưa âm, khoảng trống 5 giờ, độ ẩm null, độ ẩm 120, mưa null). Kết quả mong
đợi tính bằng Python thuần trong `tests/mini_oracle.py`, không dùng Spark. Mỗi test chạy `run_pipeline.py` như người
dùng, trong thư mục tạm.

| Test | Kết quả | Ghi chú |
|---|---|---|
| T01 happy path | PASS | Gold 36 dòng, lệch oracle 0 ô; top tháng 10/2020: Huế 1.282,9, Đà Nẵng 1.115,3, Hà Nội 339,4 |
| T02 data quality | PASS | 1 dòng trùng vào rejects, 7 giờ thiếu được bù, 3 giá trị ngoài ngưỡng thành null, 5 dòng nội suy; Silver lệch oracle 0 ô |
| T03 reconciliation | PASS | 26.346 = 26.345 + 1; Σ mưa Silver = Gold = 86.427 (đơn vị 0,1 mm); Σ nhiệt bằng nhau |
| T04 rerun | PASS | 9/9 mục giống lần 1 (Silver, rejects, Gold, bảng câu 1/câu 2, serving) |
| T05 fault | PASS | thiếu input: mã 2; Bronze bị sửa: mã 1; năm không có trong snapshot: mã 1; Silver mất 1 tỉnh: quality gate FAIL. Cả 4 trường hợp bảng cũ giữ nguyên |
| T06 recovery | PASS | chép lại input, chạy lại: giống hệt lần 1, không còn thư mục `.staging` |
| F01-F04 | 4/4 PASS | dữ liệu thật: E2E, chất lượng, đối soát (Σ mưa 6.986.792 = 6.986.792), chạy lại 8/8 mục giống |

Không có test BLOCKED hay FAIL. Test lỗi (T05) chỉ làm trên bản sao trong thư mục tạm, không đụng `data/`.

Thêm `python -m pytest -q -m "not e2e"`: 28 passed, 1 skipped (test đường dẫn Windows, chỉ chạy trên Windows).

Phạm vi: tất cả chạy trên Linux (Ubuntu 22.04, Python 3.12.5, Java 17). Windows chưa chạy lại (I07).

## Benchmark & monitoring

Câu hỏi: top 5 tỉnh mưa nhiều nhất của 1 tháng. So 3 cách:

1. `silver_spark`: Spark tính lại từ Silver (2,98 triệu dòng, 44 MB).
2. `gold_spark`: Spark SQL trên Gold (4.080 dòng, 0,11 MB).
3. `gold_api`: hàm của `/api/gold/top-rain`, pandas đọc Gold có lọc theo năm/tháng.

Cách đo: snapshot `3d01598cff1f`, Spark 4.0.1 `local[8]`, 1 vòng warm-up bỏ đi rồi 5 vòng, mỗi vòng 1 tháng khác
(10/2020, 09/2024, 11/2017, 10/2022, 12/2016), 3 cách chạy xen kẽ, đổi thứ tự giữa các vòng, không cache DataFrame.
Server dùng chung 80 lõi, load 62,2 lúc bắt đầu và 60,4 lúc kết thúc.

| Cách | 5 lần (s) | Median | Speedup |
|---|---|---|---|
| silver_spark | 0,665; 0,931; 0,809; 0,682; 0,570 | 0,682 s | 1× |
| gold_spark | 0,212; 0,155; 0,120; 0,109; 0,135 | 0,135 s | 5,1× |
| gold_api | 0,012; 0,020; 0,012; 0,013; 0,011 | 0,012 s | 55× |

Correctness: cả 15 lần, 3 cách ra cùng danh sách tỉnh và cùng tổng mưa (cột `correctness` = VALID).
File: `reports/cp6/benchmark.csv` (từng lần, đúng cột của mẫu), `benchmark_summary.json`, `plans/` (physical plan).
Lệnh: `python run_pipeline.py --skip-ingest --only serving_bench` (run_id `20261217T070527Z-2257eb`).

Monitoring:

- Run log: mỗi lần chạy có `run.json` gồm run_id, thời điểm, commit, cấu hình, snapshot, số dòng vào/nhận/loại,
  thời gian và trạng thái từng bước, lỗi. Log đã thay thư mục home bằng `~` và tên user bằng `<user>`.
- `/api/status`: lần chạy gần nhất, Gold có bao nhiêu dòng, tháng mới nhất, đã bao lâu chưa cập nhật (freshness),
  số tháng chưa đủ dữ liệu, p50/p95 thời gian phản hồi và số lỗi 5xx của từng API.
- `/api/health`: 200 khi đã có Silver và Gold, 503 khi chưa.

## Readiness

Trạng thái: CONDITIONAL.

- Đạt: chạy bằng 1 lệnh, E2E trên dữ liệu thật thành công, T01-T06 và F01-F04 đều PASS, benchmark có đủ số liệu từng
  lần, README hướng dẫn từ cài đặt tới kiểm tra kết quả.
- Điều kiện còn lại: README mới chỉ được làm lại từ đầu trên Linux, chưa trên Windows (I07, P1).
- Không có lỗi P0. Đã sửa I01, I02, I03, I05, I06. Còn mở I04, I07, I08, I09; I10 chấp nhận (giới hạn của dữ liệu).

Chi tiết từng lỗi, người phụ trách, hạn và test xác nhận: `reports/issue-log.md`.

## P7

| Việc | Người | Hạn | Test xác nhận |
|---|---|---|---|
| I07: làm lại bước 2-6 README trên Windows | Lê Trần Khánh Tùng | trước Buổi 15 | T01-T06 6/6 PASS trên Windows |
| I08: merge `checkpoint-6` vào `main` | Lê Trần Khánh Tùng | trước Buổi 15 | `git clone` không có `-b` rồi làm theo README |
| I04: dùng `exact_avg` cho `advanced.py` | Phan Duy Minh Thắng | Buổi 15 | F04 so thêm hash bảng a1, a5 |
| I09: chạy lại serving benchmark trên máy riêng | Lê Anh Quân | Buổi 15 | so median với `reports/cp6/benchmark.csv` |

Kịch bản bảo vệ (khoảng 5 phút):

1. Bài toán và kiến trúc (slide 1).
2. Chạy `python run_pipeline.py --check`, rồi `python tests/run_t01_t06.py` (khoảng 5 phút, có thể chạy trước buổi).
3. Mở web, gọi `/api/gold/top-rain?year=2024&month=9&n=5` và `/api/status`.
4. Kết quả test, benchmark, issue log và giới hạn (slide 3-6).

Dự phòng: nếu máy demo không chạy được Spark thì dùng log và JSON đã lưu trong `reports/cp6/` cùng slide này. Nếu không
có mạng thì vẫn chạy được vì dữ liệu gốc đã nằm trong repo.
