# Checkpoint 5 – Storage & Serving

Nhóm: Phan Duy Minh Thắng, Lê Anh Quân, Lê Trần Khánh Tùng, Đậu Hà Văn  
Đề tài: pipeline Big Data phân tích nhiệt độ và lượng mưa Việt Nam bằng PySpark (Open-Meteo, ERA5)  
Commit: `f50973f` (tag `cp5`, nhánh `checkpoint-5`, tiếp nối `cp4-optimized`)  
Snapshot: `3d01598cff1f` (sha256 của 340 file gốc trong manifest, rút gọn 12 ký tự)

## Architecture & storage decision

```
BRONZE                        SILVER                           GOLD                            SERVING
data/raw/<ID>/<ID>_<năm>      data/clean/hourly                data/gold/monthly_climate       Spark SQL view
.json.gz (340 file, 32 MB)    Parquet snappy, partition        Parquet, 1 file, 4.080 dòng     gold_monthly_climate
+ data/manifest.jsonl    -->  location_id (34 file, 44 MB) --> 1 tỉnh x 1 tháng           -->  + API /api/gold/top-rain
(sha256, n_records, url)      + data/clean/rejects             KPI mưa, nhiệt độ, ngày mưa
bất biến                      overwrite theo snapshot          overwrite theo snapshot
```

- **Workload:** báo cáo khí hậu theo tỉnh và tháng; truy vấn phục vụ lọc theo tỉnh/tháng; phân tích quét toàn bộ.
- **Công nghệ:** Parquet (đọc theo cột, nén snappy, giữ schema) thay CSV: nhỏ hơn 89–93%, truy vấn nhanh hơn 4–7,6 lần trên máy này.
  Serving bằng Spark SQL trên bảng Gold; thêm API FastAPI đọc thẳng Gold cho web demo.
  Không dùng MongoDB/SQL DB: chưa có ứng dụng cần tra cứu từng document hay giao dịch, Gold chỉ 4.080 dòng nên Spark SQL/pandas là đủ.
- **Partition key:** Silver theo `location_id`. Trước đây là `location_id/year` (340 thư mục, ~137 KB/file); benchmark cho thấy layout cũ chậm nhất
  trong các phương án Parquet vì nhiều file nhỏ, nên bỏ cấp năm (34 file, ~1,3 MB/file). Gold không partition (1 file 107 KB).

## Silver / Gold

| Bảng | Path | Grain / khóa | Rows | Files | Dung lượng |
| --- | --- | --- | ---: | ---: | ---: |
| Bronze | `data/raw` + `data/manifest.jsonl` | 1 file = 1 tỉnh x 1 năm | 2.980.848 (manifest) | 340 | 32,3 MB |
| Silver | `data/clean/hourly` | 1 tỉnh x 1 giờ, khóa `(location_id, ts)` | 2.980.848 | 34 | 44,0 MB |
| Rejects | `data/clean/rejects` | dòng bị loại + `reject_reason` | 0 | 1 | 2 KB |
| Gold | `data/gold/monthly_climate` | 1 tỉnh x 1 tháng, khóa `(location_id, year, month)` | 4.080 | 1 | 107 KB |

Silver: 28 cột (khóa, tọa độ, `ts`/`date`/`precip_date`, 10 biến thời tiết, cờ `is_missing_row`, `temp_imputed`), quy tắc làm sạch R1–R6
(xem README). Null policy: khóa không được null; giá trị ngoài ngưỡng gán null; thiếu ≤ 3 giờ thì nội suy nhiệt độ, không nội suy mưa.

KPI Gold:

| Cột | Công thức |
| --- | --- |
| `avg_temp_c` | `temp_sum_tenths / n_hours / 10` (nhiệt độ cộng dạng số nguyên 0,1 °C) |
| `total_precip_mm` | `precip_tenths / 10`; mưa ngày D = giá trị 01:00 ngày D … 00:00 ngày D+1 |
| `rain_days` | số ngày mưa ≥ 1 mm |
| `max_daily_precip_mm` | mưa ngày lớn nhất trong tháng |
| `hot_days` | số ngày Tmax ≥ 35 °C |
| `is_complete_month` | mọi ngày đủ 24 giờ nhiệt độ và 24 giờ mưa |

Mẫu (`reports/cp5/gold_sample.csv`): Huế 10/2020: 1.282,9 mm, 27 ngày mưa, mưa ngày lớn nhất 119,9 mm.

## Serving

Người dùng: cán bộ phòng chống thiên tai / phóng viên cần biết tháng X năm Y tỉnh nào mưa nhiều nhất.

```sql
SELECT location_id, location_name, region, total_precip_mm, rain_days, max_daily_precip_mm, is_complete_month
FROM gold_monthly_climate
WHERE year = 2024 AND month = 9
ORDER BY total_precip_mm DESC, location_id
LIMIT 5
```

API: `GET /api/gold/top-rain?year=2024&month=9&n=5` (cho cùng kết quả).

| Tỉnh | Tổng mưa 9/2024 (mm) | Ngày mưa | Mưa ngày lớn nhất (mm) |
| --- | ---: | ---: | ---: |
| Ninh Bình | 807,8 | 23 | 206,2 |
| Hưng Yên | 782,4 | 24 | 230,6 |
| Hà Nội | 657,0 | 24 | 208,6 |
| Quảng Ninh | 635,5 | 28 | 133,3 |
| Tuyên Quang | 630,8 | 23 | 98,5 |

Tháng 9/2024 là tháng bão Yagi; 4/5 tỉnh đứng đầu ở Đồng bằng sông Hồng và Đông Bắc. Snapshot `3d01598cff1f`. Plan: `reports/cp5/plan_serving.txt`.

## Benchmark

Môi trường: Spark 4.0.1 `local[8]`, driver 8g, `shuffle.partitions=32`, Python 3.12.5, server 80 luồng dùng chung (load average 76–81 lúc đo).
Cùng Silver 2.980.848 dòng, cùng schema, cùng truy vấn. CSV không nén, Parquet snappy. 1 warm-up mỗi (phương án, truy vấn), 5 vòng xoay thứ tự,
`clearCache` trước mỗi lần đo, thời gian = đọc + truy vấn + `collect`. Kết quả 4 phương án được so bằng nhau trước khi đo.

| Phương án | MB | Files | Point: 1 tỉnh x 1 năm (median) | Scan: vùng x năm (median) |
| --- | ---: | ---: | ---: | ---: |
| CSV | 606,8 | 8 | 3,032 s | 3,404 s |
| Parquet | 65,7 (−89,2%) | 8 | 0,483 s (6,28×) | 0,447 s (7,62×) |
| Parquet tỉnh/năm (layout cũ) | 47,8 (−92,1%) | 340 | 0,717 s (4,23×) | 0,988 s (3,45×) |
| **Parquet tỉnh (Silver mới)** | 44,0 (−92,8%) | 34 | 0,603 s (5,03×) | 0,841 s (4,05×) |

Từng lần chạy: `reports/cp5/benchmark.csv`; tổng hợp: `reports/cp5/benchmark_summary.json`; plan: `reports/cp5/plans/`.
Lần đo trước khi đổi layout (cùng cách đo) cho cùng thứ tự: point 2,107 / 0,419 / 0,553 / 0,517 s; scan 3,350 / 0,502 / 0,920 / 0,689 s.

Giải thích:
- Plan truy vấn point trên Silver mới có `PartitionFilters: [location_id = HUE]` và `PushedFilters: [EqualTo(year,2020)]`: chỉ đọc 1/34 file.
  Layout tỉnh/năm lọc được cả 2 cột nhưng phải liệt kê 340 file nhỏ nên chậm hơn.
- Parquet phẳng nhanh nhất ở quy mô này: 8 file lớn, ít overhead; nhưng nó luôn mở cả 8 file (66 MB) cho truy vấn 1 tỉnh.
- CSV chậm vì phải đọc và parse 607 MB văn bản. Định dạng và codec khác nhau cùng lúc (CSV không nén, Parquet snappy) nên đây là so sánh
  cấu hình thực tế, không tách riêng ảnh hưởng của định dạng.
- Giới hạn: local mode 1 máy, OS cache không xóa được, server dùng chung tải cao; không suy rộng cho cluster.

## Correctness & rerun

Quality gate (`reports/cp5/quality.json`), 9/9 PASS:

| Kiểm tra | Kết quả |
| --- | --- |
| B1 Bronze còn nguyên sha256 (340 file) | PASS |
| S1 input 2.980.848 = accepted 2.980.848 + rejected 0 (= số dòng trong manifest) | PASS |
| S2 Silver = accepted + giờ thiếu được điền (0) | PASS |
| S3 khóa `(location_id, ts)` duy nhất, 0 khóa null | PASS |
| G1 Gold 4.080 dòng = 4.080 khóa `(location_id, year, month)` = 34 x 120 | PASS |
| G2 Σ giờ, Σ nhiệt độ (761.822.456), Σ mưa (6.986.792, đơn vị 0,1) của Gold = Silver | PASS |
| G3 Gold khớp bảng câu 1, câu 2 của checkpoint 3 trên 4.080 khóa (lệch ≤ 0,005 °C, 0,0 mm) | PASS |
| SV1 kết quả serving = tính lại trực tiếp từ Silver (`exceptAll` 2 chiều) | PASS |
| R1 build Gold 2 lần vào cùng thư mục: 4.080 = 4.080 dòng, giống từng giá trị | PASS |

Rerun (`reports/cp5/rerun.json`): chạy lại `clean.py` + `storage.py` trên cùng snapshot (129,5 s). Silver 2.980.848 → 2.980.848 dòng,
34 → 34 file, tổng mưa/nhiệt độ từng tỉnh giống nhau; rejects 0 → 0; Gold 4.080 dòng giống từng giá trị; Bronze sha256 không đổi.
Chế độ ghi là overwrite thư mục output của nhóm, không append, nên chạy lại không nhân đôi.

Test: `tests/test_storage.py` (Gold KPI trên dữ liệu giả, rejects giữ lý do, phép so sánh phát hiện dòng bị nhân đôi) + test cũ: 16 passed, 1 skipped.

## Decision & next action

- **Giữ:** Parquet snappy cho Silver/Gold; Silver partition theo `location_id`; Gold 1 file; serving bằng Spark SQL + API.
- **Đánh đổi:** ở 3 triệu dòng, Parquet phẳng nhanh hơn Silver mới ~0,1 s; nhóm vẫn partition theo tỉnh vì truy vấn phục vụ luôn lọc theo tỉnh,
  chỉ đọc 1/34 dữ liệu, và khi dữ liệu tăng thì lợi ích này lớn dần còn bản phẳng phải đọc hết.
- **Rủi ro:** overwrite không phải giao dịch nguyên tử (lỗi giữa chừng có thể để thư mục dở dang); nếu dữ liệu tăng 100 lần (~4,4 GB Parquet)
  thì mỗi tỉnh ~130 MB, nên chia thêm theo năm hoặc dùng Delta/Iceberg; nếu cập nhật theo ngày thì dễ sinh file nhỏ, cần compaction.
- **Buổi 13:** nguồn event dự kiến là dữ liệu thời tiết theo giờ mới (API Open-Meteo forecast/trạm), độ trễ chấp nhận ~1 giờ,
  ghi vào Bronze theo ngày rồi cập nhật Silver/Gold theo micro-batch, giữ nguyên output contract của Gold.

## Cách chạy

```bash
python pipeline/clean.py            # Silver + rejects
python pipeline/storage.py          # Bronze check, Gold, serving, quality gate
python bench/storage_bench.py       # benchmark CSV/Parquet
python bench/rerun_check.py         # chạy lại cùng snapshot
python -m pytest tests -q
python web/app.py                   # API /api/gold/top-rain?year=2024&month=9&n=5
```
