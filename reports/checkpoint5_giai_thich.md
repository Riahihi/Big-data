# Đồ án 5 – Storage & Serving: giải thích chi tiết

<p class="byline">Nhóm: Phan Duy Minh Thắng, Lê Anh Quân, Lê Trần Khánh Tùng, Đậu Hà Văn · Commit f50973f (tag cp5, nhánh checkpoint-5) · Snapshot 3d01598cff1f</p>

Tài liệu này giải thích nhóm đã làm gì ở đồ án 5, vì sao làm như vậy, số liệu nằm ở đâu và cách trả lời khi thầy hỏi.
Mọi con số trong đây đều lấy từ file kết quả thật trong `reports/cp5/`, không có số minh họa.

## 1. Đồ án 5 yêu cầu gì

Đề yêu cầu hoàn thiện tầng lưu trữ cho pipeline đã có và phục vụ ít nhất một truy vấn nghiệp vụ, kèm bằng chứng:

| Hạng mục | Đề yêu cầu | Điểm |
| --- | --- | ---: |
| Kiến trúc | Sơ đồ Bronze – Silver – Gold – Serving, lý do chọn công nghệ và partition key | 2 |
| Silver / Gold / Serving | Silver Parquet có schema, grain; Gold có KPI rõ; một truy vấn chạy thật | 4 |
| Benchmark | CSV và Parquet trên cùng dữ liệu, ≥ 3 lần mỗi phương án, median, bytes, số file, plan | 2 |
| Correctness / rerun | input = accepted + rejected, khóa duy nhất, KPI khớp, chạy lại không nhân đôi | 1 |
| Demo / tái lập | README, commit, lệnh chạy | 1 |

## 2. Kết quả tóm tắt

| Mục | Kết quả |
| --- | --- |
| Bronze | 340 file JSON gốc, 32,3 MB, kiểm sha256 mỗi lần chạy, không bị sửa |
| Silver | 2.980.848 dòng (1 tỉnh × 1 giờ), Parquet theo tỉnh: 34 file, 44,0 MB; rejects 0 dòng |
| Gold | `monthly_climate`: 4.080 dòng (1 tỉnh × 1 tháng), 1 file 107 KB |
| Serving | Top tỉnh mưa nhiều nhất tháng 9/2024: Ninh Bình 807,8 mm, Hưng Yên 782,4 mm, Hà Nội 657,0 mm |
| Benchmark | Parquet nhỏ hơn CSV 89–93%, truy vấn nhanh hơn 4–7,6 lần (trên máy này) |
| Quality gate | 9/9 kiểm tra đạt |
| Rerun | Chạy lại cùng snapshot: số dòng không đổi, Gold giống từng giá trị |
| Test | 16 passed, 1 skipped (test chỉ dành cho Windows) |

## 3. Kiến trúc

<div class="arch">
  <div class="layer b"><b>BRONZE</b><span>data/raw/&lt;ID&gt;/&lt;ID&gt;_&lt;năm&gt;.json.gz</span><span>+ manifest.jsonl (sha256)</span><span>340 file · 32 MB · bất biến</span></div>
  <div class="arrow">→</div>
  <div class="layer s"><b>SILVER</b><span>data/clean/hourly</span><span>Parquet, partition location_id</span><span>2.980.848 dòng · 34 file</span></div>
  <div class="arrow">→</div>
  <div class="layer b"><b>GOLD</b><span>data/gold/monthly_climate</span><span>1 tỉnh × 1 tháng</span><span>4.080 dòng · 1 file</span></div>
  <div class="arrow">→</div>
  <div class="layer s"><b>SERVING</b><span>Spark SQL view</span><span>API /api/gold/top-rain</span><span>top tỉnh mưa theo tháng</span></div>
</div>

Mỗi tầng có đầu vào, đầu ra và quy tắc cập nhật riêng:

| Tầng | Đầu vào | Đầu ra | Quy tắc cập nhật | Code |
| --- | --- | --- | --- | --- |
| Bronze | Open-Meteo API | JSON.gz nguyên bản + manifest | Chỉ thêm file mới; file đã có thì bỏ qua (so sha256), không bao giờ sửa | `pipeline/ingest.py` |
| Silver | Bronze | `data/clean/hourly`, `data/clean/rejects` | Ghi overwrite toàn bộ theo snapshot | `pipeline/clean.py` |
| Gold | Silver | `data/gold/monthly_climate` | Ghi overwrite theo snapshot | `pipeline/storage.py` |
| Serving | Gold | Kết quả truy vấn + `serving.json` | Đọc, không ghi | `pipeline/storage.py`, `web/app.py` |

Đây là kiến trúc logic, cả 4 tầng đều là thư mục trên cùng một máy, không phải 4 hệ thống riêng.

**Vì sao chọn Parquet:** Parquet lưu theo cột, có nén (snappy) và giữ kiểu dữ liệu. Truy vấn chỉ cần vài cột thì Spark chỉ đọc các cột đó.
Benchmark ở mục 8 cho thấy Parquet nhỏ hơn CSV 89–93% và nhanh hơn 4–7,6 lần trên cùng dữ liệu.

**Vì sao không dùng MongoDB hay SQL database:** bài toán là báo cáo theo tỉnh và tháng, đọc nhiều, gần như không ghi lẻ từng bản ghi.
Bảng Gold chỉ có 4.080 dòng nên Spark SQL (hoặc pandas trong API) đọc thẳng file Parquet là đủ. MongoDB hợp khi có ứng dụng cần tra cứu
từng document theo khóa với độ trễ thấp; SQL database hợp khi cần giao dịch, ràng buộc. Nhóm chưa có nhu cầu đó, nên thêm database chỉ làm
hệ thống phức tạp hơn. Đề cũng nói MongoDB/API không bắt buộc.

## 4. Bronze: giữ nguyên dữ liệu gốc

- 340 file `data/raw/<ID>/<ID>_<năm>.json.gz`, mỗi file là đúng nội dung API trả về, nén gzip.
- `data/manifest.jsonl`: mỗi dòng ghi 1 lần tải: url, tham số, số bản ghi, kích thước, sha256, thời điểm tải.
- `storage.py` mở đầu bằng `verify_bronze()`: tính lại sha256 của cả 340 file và so với manifest. Lệch 1 file là pipeline dừng.
- **snapshot_id** = sha256 của danh sách sha256 các file (sắp xếp), lấy 12 ký tự đầu: `3d01598cff1f`. Bronze đổi dù 1 byte thì snapshot_id đổi,
  nên mỗi bảng Gold ghi kèm snapshot_id để biết nó được tính từ dữ liệu nào.

## 5. Silver: dữ liệu sạch

| Thuộc tính | Giá trị |
| --- | --- |
| Path | `data/clean/hourly` |
| Grain | 1 dòng = 1 tỉnh × 1 giờ |
| Khóa | `(location_id, ts)`, duy nhất, không null |
| Số dòng | 2.980.848 = 34 tỉnh × 87.672 giờ (10 năm, 3 năm nhuận) |
| Schema | 28 cột: khóa, tên tỉnh/vùng, tọa độ, `ts` (timestamp giờ VN), `date`, `precip_date`, `year`, `month`, `hour`, 10 biến thời tiết (double), cờ `is_missing_row`, `temp_imputed` |
| Partition | `location_id`: 34 thư mục, mỗi thư mục 1 file, tổng 44,0 MB (~1,3 MB/file) |
| Rejects | `data/clean/rejects`: dòng trùng khóa, cột `reject_reason = duplicate_key`; lần này 0 dòng |

Quy tắc làm sạch R1–R6 giữ nguyên từ checkpoint 3 (kiểu dữ liệu, bỏ trùng, lưới đủ 24 giờ, giá trị ngoài ngưỡng gán null,
nội suy nhiệt độ khi thiếu ≤ 3 giờ, không nội suy mưa, mưa lúc H thuộc ngày của H − 1 giờ).

**Hai thay đổi ở đồ án 5:**

1. **Lưu dòng bị loại.** Trước đây dòng trùng khóa bị bỏ luôn, không đối soát được. Giờ `clean.py` ghi chúng vào `data/clean/rejects` kèm lý do,
   để chứng minh input = accepted + rejected. Dòng nằm ngoài lưới giờ thì pipeline dừng hẳn (fail-fast), vì đó là dấu hiệu dữ liệu nguồn sai.
2. **Đổi partition key từ `location_id/year` sang `location_id`.** Layout cũ có 340 thư mục, mỗi file chỉ ~137 KB. Benchmark cho thấy
   layout này chậm nhất trong các phương án Parquet ở cả 2 truy vấn, vì Spark mất thời gian liệt kê và mở nhiều file nhỏ (small-file problem).
   Bỏ cấp năm còn 34 file ~1,3 MB, vẫn lọc được theo tỉnh, còn năm thì lọc bằng PushedFilters bên trong file.

## 6. Gold: bảng monthly_climate

**Grain:** 1 dòng = 1 tỉnh × 1 tháng; khóa `(location_id, year, month)`; 4.080 dòng = 34 tỉnh × 120 tháng.
**Người dùng:** người làm báo cáo khí hậu, cán bộ phòng chống thiên tai cần số liệu theo tỉnh và tháng.

| Cột | Ý nghĩa | Công thức |
| --- | --- | --- |
| `n_hours` | số giờ có nhiệt độ | đếm |
| `temp_sum_tenths` | tổng nhiệt độ, đơn vị 0,1 °C | Σ round(nhiệt độ × 10) |
| `avg_temp_c` | nhiệt độ trung bình tháng (°C) | temp_sum_tenths / n_hours / 10 |
| `min_temp_c`, `max_temp_c` | thấp nhất, cao nhất trong tháng | min, max |
| `precip_tenths` | tổng mưa, đơn vị 0,1 mm | Σ round(mưa × 10), theo `precip_date` |
| `total_precip_mm` | tổng mưa tháng (mm) | precip_tenths / 10 |
| `rain_days` | số ngày mưa ≥ 1 mm | đếm ngày |
| `max_daily_precip_mm` | mưa ngày lớn nhất | max |
| `hot_days` | số ngày nắng nóng, Tmax ≥ 35 °C (QĐ 18/2021) | đếm ngày |
| `n_days`, `n_complete_days`, `is_complete_month` | tháng có đủ dữ liệu không | ngày đủ 24 giờ nhiệt độ và 24 giờ mưa |
| `snapshot_id` | Bronze dùng để tính | từ `verify_bronze()` |

**Vì sao cộng bằng số nguyên:** Open-Meteo trả mưa và nhiệt độ với 1 chữ số thập phân. Cộng số thực hàng triệu lần thì sai số làm tròn
tích lũy, đối soát sẽ lệch vài phần nghìn. Đổi sang số nguyên (đơn vị 0,1) thì tổng là số nguyên, so sánh Gold với Silver bằng dấu `==` được.
Cách này giống ví dụ đơn hàng của thầy dùng `amount_cents`.

**Quy ước ngày mưa:** giá trị mưa lúc H là mưa của 1 giờ trước, nên mưa ngày D = các giá trị 01:00 ngày D đến 00:00 ngày D+1.
Giá trị 00:00 ngày 1/1/2016 thuộc ngày 31/12/2015 nên không nằm trong Gold. Đây là lý do đối soát mưa so với Silver chỉ tính từ ngày 1/1/2016.

**Không partition Gold:** bảng chỉ 107 KB. Chia theo năm/tháng sẽ ra 120 file vài KB, đúng kiểu small file. Một file đọc nhanh hơn.

Mẫu (`reports/cp5/gold_sample.csv`, Huế năm 2020):

| Tháng | Nhiệt độ TB (°C) | Tổng mưa (mm) | Ngày mưa | Mưa ngày lớn nhất (mm) | Ngày nắng nóng |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 30,02 | 138,1 | 10 | 38,3 | 6 |
| 8 | 29,46 | 291,0 | 22 | 29,7 | 2 |
| 10 | 26,28 | 1.282,9 | 27 | 119,9 | 0 |
| 11 | 24,95 | 783,5 | 26 | 157,5 | 0 |

Tháng 10/2020 là đợt lũ lịch sử miền Trung, Gold cho thấy rõ.

## 7. Serving

**Câu hỏi:** tháng X năm Y, tỉnh nào mưa nhiều nhất? Ví dụ tháng 9/2024 (bão Yagi).

```sql
SELECT location_id, location_name, region, total_precip_mm, rain_days, max_daily_precip_mm, is_complete_month
FROM gold_monthly_climate
WHERE year = 2024 AND month = 9
ORDER BY total_precip_mm DESC, location_id
LIMIT 5
```

| Tỉnh | Vùng | Tổng mưa (mm) | Ngày mưa | Mưa ngày lớn nhất (mm) |
| --- | --- | ---: | ---: | ---: |
| Ninh Bình | Đồng bằng sông Hồng | 807,8 | 23 | 206,2 |
| Hưng Yên | Đồng bằng sông Hồng | 782,4 | 24 | 230,6 |
| Hà Nội | Đồng bằng sông Hồng | 657,0 | 24 | 208,6 |
| Quảng Ninh | Đông Bắc | 635,5 | 28 | 133,3 |
| Tuyên Quang | Đông Bắc | 630,8 | 23 | 98,5 |

- Đơn vị mm, snapshot `3d01598cff1f`, lưu ở `reports/cp5/serving.json` kèm thời điểm chạy.
- Plan (`reports/cp5/plan_serving.txt`) có `PushedFilters: [EqualTo(year,2024), EqualTo(month,9)]`: điều kiện lọc được đẩy xuống lúc đọc Parquet.
- **API:** `GET /api/gold/top-rain?year=2024&month=9&n=5` trong `web/app.py` đọc thẳng bảng Gold bằng pandas và trả cùng 5 tỉnh, cùng số mm.
- **Kiểm chứng:** `storage.py` tính lại cùng câu hỏi trực tiếp từ Silver (cộng mưa theo `precip_date`, không qua Gold) rồi so bằng `exceptAll`
  hai chiều. Hai kết quả giống nhau, nên Gold không làm sai số liệu.

## 8. Benchmark

**Protocol:** cùng Silver 2.980.848 dòng, cùng schema, cùng truy vấn, cùng Spark (4.0.1, `local[8]`, driver 8g, 32 shuffle partition).
4 phương án lưu, mỗi phương án:

- 1 lần warm-up không tính;
- 5 vòng đo, mỗi vòng xoay thứ tự các phương án;
- `clearCache()` trước mỗi lần đo; thời gian tính cả đọc, truy vấn và `collect()` (không đo riêng `spark.read` vì Spark lazy);
- trước khi đo, kiểm kết quả của 4 phương án giống hệt nhau.

Hai truy vấn: **point** = mưa và nhiệt độ theo tháng của Huế năm 2020 (giống truy vấn phục vụ), **scan** = nhiệt độ và mưa theo vùng × năm (quét hết).

<img class="fig" src="cp5/figures/benchmark.png" alt="Biểu đồ benchmark">

| Phương án | MB | Files | MB / file | Point median (s) | Scan median (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV không nén | 606,8 | 8 | 75,9 | 3,032 | 3,404 |
| Parquet snappy, phẳng | 65,7 (−89,2%) | 8 | 8,2 | 0,483 (6,28×) | 0,447 (7,62×) |
| Parquet tỉnh/năm (layout cũ) | 47,8 (−92,1%) | 340 | 0,14 | 0,717 (4,23×) | 0,988 (3,45×) |
| Parquet theo tỉnh (Silver mới) | 44,0 (−92,8%) | 34 | 1,29 | 0,603 (5,03×) | 0,841 (4,05×) |

Storage saving = (bytes CSV − bytes Parquet) / bytes CSV; speedup = median CSV / median phương án. Từng lần chạy: `reports/cp5/benchmark.csv`.
Lần đo trước khi đổi layout (cùng cách đo, máy tải thấp hơn) cho cùng thứ tự: point 2,107 / 0,419 / 0,553 / 0,517 s; scan 3,350 / 0,502 / 0,920 / 0,689 s.

**Đọc plan** (`reports/cp5/plans/`):

- Silver mới: `PartitionFilters: [location_id = HUE]` → Spark chỉ mở thư mục của Huế (1/34 file), còn `year = 2020` nằm trong `PushedFilters`.
- Layout cũ: `PartitionFilters` có cả `location_id` và `year` → chỉ đọc 1/340 file, nhưng vẫn chậm hơn vì phải liệt kê 340 file nhỏ lúc lập kế hoạch.
- CSV và Parquet phẳng: chỉ có `PushedFilters`, phải mở đủ 8 file.

**Giải thích:**

- CSV chậm vì phải đọc 607 MB văn bản rồi đổi từng chuỗi sang số. Lưu ý so sánh này thay đổi cả định dạng lẫn codec (CSV không nén,
  Parquet snappy), nên là so sánh hai cấu hình thực tế, không tách riêng ảnh hưởng của định dạng.
- Parquet phẳng nhanh nhất ở quy mô 3 triệu dòng: chỉ 8 file lớn, ít chi phí quản lý file, và Parquet tự bỏ qua phần không cần nhờ thống kê bên trong file.
- Nhóm vẫn chọn partition theo tỉnh (chậm hơn bản phẳng ~0,1 s) vì truy vấn phục vụ luôn lọc theo tỉnh: bản theo tỉnh chỉ đọc 1/34 dữ liệu,
  còn bản phẳng luôn mở hết. Khi dữ liệu lớn lên, lợi thế này tăng theo, còn chi phí của bản phẳng tăng theo tổng dữ liệu.

**Giới hạn:** Spark local mode trên 1 máy; không xóa được OS page cache; server dùng chung với nhiều người, load average 76–81 lúc đo,
nên thời gian dao động (CSV point từ 2,87 đến 3,30 s). Kết quả chỉ dùng để so sánh tương đối trên máy này, không suy ra cho cluster.

## 9. Quality gate và chạy lại

`storage.py` chạy 9 kiểm tra, ghi vào `reports/cp5/quality.json`. Chỉ cần 1 kiểm tra không đạt là script báo lỗi.

| Mã | Kiểm tra | Số liệu | Kết quả |
| --- | --- | --- | --- |
| B1 | Bronze còn nguyên sha256 | 340/340 file | PASS |
| S1 | input = accepted + rejected | 2.980.848 = 2.980.848 + 0, bằng số dòng trong manifest | PASS |
| S2 | Silver = accepted + giờ thiếu được điền | 2.980.848 = 2.980.848 + 0 | PASS |
| S3 | khóa `(location_id, ts)` duy nhất, không null | 2.980.848 khóa khác nhau, 0 null | PASS |
| G1 | grain Gold duy nhất | 4.080 dòng = 4.080 khóa = 34 × 120 | PASS |
| G2 | KPI Gold = Silver | Σ giờ 2.980.848; Σ nhiệt độ 761.822.456; Σ mưa 6.986.792 (đơn vị 0,1) | PASS |
| G3 | Gold khớp bảng câu 1, câu 2 của checkpoint 3 | 4.080 khóa, lệch ≤ 0,005 °C và 0,0 mm | PASS |
| SV1 | Serving = tính lại từ Silver | `exceptAll` 2 chiều rỗng | PASS |
| R1 | build Gold 2 lần cùng thư mục | 4.080 = 4.080 dòng, giống từng giá trị | PASS |

G2 dùng dấu bằng tuyệt đối nhờ cộng số nguyên. G3 cho phép lệch 0,005 °C vì bảng câu 1 cũ đã làm tròn 2 chữ số. `exceptAll` khác `except`
ở chỗ giữ cả dòng trùng, nên nếu Gold bị nhân đôi 1 dòng thì phép so sánh sẽ phát hiện (có test riêng cho điều này).

**Chạy lại cùng snapshot** (`bench/rerun_check.py` → `reports/cp5/rerun.json`): chụp "dấu vân tay" của Silver, rejects, Gold rồi chạy lại
`clean.py` + `storage.py` (129,5 s) và chụp lần 2:

| | Lần 1 | Lần 2 |
| --- | ---: | ---: |
| Silver (dòng / khóa khác nhau / file) | 2.980.848 / 2.980.848 / 34 | 2.980.848 / 2.980.848 / 34 |
| Rejects | 0 | 0 |
| Gold | 4.080 | 4.080, giống từng giá trị |
| Tổng mưa, nhiệt độ từng tỉnh | giống nhau | |
| Bronze sha256 | không đổi | |

Dữ liệu không bị nhân đôi vì mọi tầng sau Bronze đều ghi `overwrite` vào thư mục của nhóm, không `append`.

## 10. Code: file nào làm gì

| File | Nội dung |
| --- | --- |
| `pipeline/storage.py` | `verify_bronze()` kiểm sha256 và tính snapshot_id; `build_gold()` dựng bảng tháng; `SERVING_SQL` truy vấn phục vụ; `serving_from_silver()` tính lại từ Silver; `same()` so sánh bằng `exceptAll`; `main()` chạy hết và ghi báo cáo |
| `pipeline/clean.py` | thêm `duplicate_rejects()` và ghi `data/clean/rejects`; đổi partition Silver sang `location_id` |
| `pipeline/config.py` | thêm `GOLD_DIR`, `CP5_REPORTS` |
| `bench/storage_bench.py` | benchmark 4 phương án × 2 truy vấn, ghi `benchmark.csv`, `benchmark_summary.json`, plan |
| `bench/rerun_check.py` | chạy lại cùng snapshot và so sánh |
| `web/app.py` | API `/api/gold/top-rain`; thêm view `gold_monthly_climate` cho trang truy vấn SQL |
| `tests/test_storage.py` | test Gold trên dữ liệu giả (49 giờ, tính tay kết quả), rejects giữ lý do, `same()` phát hiện dòng bị nhân đôi |
| `run_pipeline.py` | thêm bước `storage` và `storage_bench` |

## 11. Cách chạy và demo

```bash
pip install -r requirements.txt               # Python 3.12, Java 17
python pipeline/clean.py                      # Silver + rejects (~100 s)
python pipeline/storage.py                    # Bronze check, Gold, serving, quality gate (~30 s)
python pipeline/storage.py --year 2020 --month 10 --top 3   # đổi câu hỏi
python bench/storage_bench.py                 # benchmark (~6 phút)
python bench/rerun_check.py                   # chạy lại cùng snapshot (~2 phút)
python -m pytest tests -q
python web/app.py                             # mở /api/gold/top-rain?year=2024&month=9&n=5
```

Gợi ý demo 2 phút: chạy `python pipeline/storage.py` để thấy 9 dòng PASS và bảng top 5; đổi `--month 10 --year 2020` để thấy Hà Tĩnh (2.065,6 mm),
Quảng Trị, Huế đứng đầu; mở API trên trình duyệt; mở `reports/cp5/benchmark_summary.json` hoặc biểu đồ benchmark.

## 12. Câu hỏi phản biện và gợi ý trả lời

**Tại sao không lưu toàn bộ dữ liệu ở một database?**
Workload là đọc để phân tích theo cột (trung bình, tổng theo tỉnh/tháng), không có ghi lẻ hay giao dịch. Parquet + Spark hợp với kiểu này
và rẻ hơn. Database thêm một hệ thống phải vận hành mà chưa giải quyết vấn đề gì của nhóm.

**Vì sao partition theo tỉnh mà không theo năm, hay theo giờ?**
Truy vấn phục vụ luôn lọc theo tỉnh. Partition theo cột có quá nhiều giá trị (như giờ) sinh hàng chục nghìn thư mục rất nhỏ. Thêm cấp năm
(340 thư mục) đã bị benchmark chứng minh chậm hơn vì file nhỏ. 34 thư mục theo tỉnh là cân bằng.

**Nếu dữ liệu tăng 100 lần thì sao?**
Silver Parquet khoảng 4,4 GB, mỗi tỉnh ~130 MB. Lúc đó nên chia thêm theo năm (mỗi file vẫn đủ lớn, vài chục MB) và chạy trên cluster.
Nếu cập nhật thường xuyên thì nên dùng định dạng bảng có giao dịch như Delta Lake hoặc Iceberg để ghi nguyên tử và gộp file nhỏ.

**Làm sao biết Gold không bị double count?**
G1: khóa `(location_id, year, month)` duy nhất, đúng 4.080 = 34 × 120. G2: tổng giờ, tổng nhiệt độ, tổng mưa của Gold bằng đúng Silver
(số nguyên, dấu bằng tuyệt đối). Nếu join hay group sai làm nhân dòng thì các tổng này sẽ lớn hơn.

**Chạy lại hai lần có thay đổi kết quả không?**
Không. Mọi tầng ghi overwrite, không append. `rerun.json` cho thấy số dòng, tổng từng tỉnh và Gold giống hệt sau khi chạy lại.

**Kết quả truy vấn có khớp Gold không? Có khớp thực tế không?**
Kết quả Spark SQL, API và phép tính lại từ Silver giống nhau. Về thực tế, tháng 9/2024 các tỉnh Bắc Bộ đứng đầu đúng với bão Yagi,
tháng 10/2020 Huế mưa 1.282,9 mm đúng với đợt lũ lịch sử miền Trung.

**Vì sao Parquet phẳng nhanh nhất mà không chọn?**
Ở 3 triệu dòng, bản phẳng nhanh hơn ~0,1 s vì ít file. Nhưng nó luôn đọc hết dữ liệu, còn bản theo tỉnh chỉ đọc 1/34. Nhóm ưu tiên
layout có lợi khi dữ liệu tăng, và chấp nhận chênh lệch nhỏ hiện tại. Đây là đánh đổi có ghi rõ, không phải kết luận rằng partition luôn nhanh hơn.

## 13. Hạn chế và bước tiếp theo

- Ghi `overwrite` không phải giao dịch nguyên tử: nếu lỗi giữa chừng, thư mục output có thể dở dang. Sản phẩm thật cần ghi vào thư mục tạm rồi
  đổi tên, hoặc dùng Delta/Iceberg.
- Benchmark trên server dùng chung, tải cao; dữ liệu nhỏ so với cluster thật.
- Buổi 13–14: nguồn dữ liệu mới là thời tiết theo giờ (API forecast hoặc trạm), độ trễ chấp nhận khoảng 1 giờ, ghi vào Bronze theo ngày rồi cập nhật
  Silver/Gold theo micro-batch, giữ nguyên cấu trúc bảng Gold để API và báo cáo không phải sửa.
