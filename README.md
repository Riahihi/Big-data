# Nhóm Đồ Án BigData
Thành viên nhóm:
- Phan Duy Minh Thắng - Mã SV: 21T1020694
- Lê Anh Quân - Mã SV: 22T1020710
- Lê Trần Khánh Tùng - Mã SV: 21T1020819
- Đậu Hà Văn - Mã SV: 21T1020826

# Đồ án Big Data: phân tích nhiệt độ và lượng mưa ở Việt Nam bằng PySpark

Pipeline lấy dữ liệu thời tiết theo giờ từ Open-Meteo, làm sạch và phân tích bằng PySpark, lưu kết quả ra Parquet
theo các tầng Bronze / Silver / Gold, phục vụ truy vấn qua Spark SQL và web API.

Phạm vi theo đề là 10 địa điểm, 2019-2023. Nhóm lấy rộng hơn để làm thêm phần mở rộng:
34 tỉnh/thành (theo đơn vị hành chính mới từ 7/2025), 2016-2025, 10 biến (nhiệt độ, mưa, độ ẩm, điểm sương,
nhiệt độ cảm nhận, mây, gió, gió giật, mã thời tiết). Tổng cộng 2.980.848 bản ghi theo giờ.

Bản nộp cuối kỳ (đồ án 7) ở nhánh `checkpoint-7`, tag `final`. Báo cáo cuối kỳ: `reports/final_report.pdf`,
slide: `reports/final_slides.pptx`.

## Hướng dẫn chạy từ đầu

Repo đã có sẵn dữ liệu gốc (`data/raw`, 340 file, 32 MB) nên không cần gọi API, chỉ cần internet lúc cài thư viện.
Các lệnh dưới đây chạy từ thư mục gốc của repo. Thời gian ghi trong ngoặc là đo trên máy của nhóm.

### Bước 1. Cài phần mềm cần có

| Phần mềm | Phiên bản | Ghi chú |
|---|---|---|
| Git | bất kỳ | |
| Python | 3.12 | `numpy`, `scipy` trong `requirements.txt` cần Python >= 3.12 |
| Java (JDK) | 17 hoặc 21 | Spark 4 không chạy với Java 8 hay 11 |
| RAM / ổ đĩa | >= 8 GB / khoảng 2 GB trống | thư viện khoảng 1 GB, dữ liệu sinh ra khoảng 0,5 GB |

Cài Java 17:

- Ubuntu/Debian: `sudo apt install openjdk-17-jdk`
- macOS (Homebrew): `brew install openjdk@17` rồi làm theo hướng dẫn brew in ra để thêm vào PATH
- Windows: `winget install EclipseAdoptium.Temurin.17.JDK`, sau đó mở cửa sổ terminal mới

Kiểm tra: `java -version` phải in ra `version "17...` (hoặc 21).

### Bước 2. Clone repo và cài thư viện (khoảng 2-5 phút)

Linux / macOS:

```bash
git clone -b checkpoint-7 https://github.com/Riahihi/Big-data.git
cd Big-data
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Windows (PowerShell):

```powershell
git clone -b checkpoint-7 https://github.com/Riahihi/Big-data.git
cd Big-data
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Nếu PowerShell báo không cho chạy script khi kích hoạt `.venv`, chạy
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` một lần rồi kích hoạt lại.
Những lần mở terminal sau chỉ cần `cd Big-data` và kích hoạt `.venv` (lệnh `source` hoặc `Activate.ps1` ở trên).

### Bước 3. Kiểm tra môi trường (vài giây)

```bash
python run_pipeline.py --check
```

Kết quả đúng:

```
Thư mục dữ liệu: data   báo cáo: reports
  OK   Python   3.12.5
  OK   PySpark  4.0.1
  OK   Java     openjdk version "17.0.21.1" 2026-11-17
  OK   Bronze   manifest 340 file gốc, 2,980,848 dòng, snapshot 3d01598cff1f
Môi trường OK.
```

Dòng nào báo `LỖI` thì xem mục [Lỗi thường gặp](#lỗi-thường-gặp). Snapshot phải là `3d01598cff1f`,
khác tức là dữ liệu gốc trong `data/raw` đã bị sửa.

### Bước 4. Chạy test (khoảng 1 phút + 5 phút)

```bash
python -m pytest -q -m "not e2e"
python tests/run_t01_t06.py
```

Lệnh đầu chạy các test nhỏ, kết quả đúng là `28 passed, 1 skipped, 1 deselected`
(1 test chỉ chạy trên Windows, 1 test e2e được tách ra chạy bằng lệnh thứ hai).
Lệnh thứ hai chạy cả pipeline trên một bộ dữ liệu nhỏ có chèn lỗi, trong thư mục tạm, không đụng `data/`.
Kết quả đúng:

```
T01  PASS     exit 0, run_id ...; Gold 36 dòng, lệch 0 ô; serving = HUE 1282.9, DNG 1115.3, HNI 339.4
T02  PASS     1 reject (duplicate_key HUE 2020-03-01T10:00); 7 giờ thiếu; 3 ngoài ngưỡng; 5 dòng nội suy; ...
T03  PASS     input 26346 = 26345 + 1; Silver 26352 = 26345 + 7; Σmưa 86427 / 86427; ...
T04  PASS     exit 0, run_id ...; Silver 26352 dòng / 26352 khóa; giống run1: 9/9 mục ...
T05  PASS     a thiếu input: exit 2 PASS; b Bronze bị sửa: exit 1 PASS; c cấu hình sai năm: exit 1 PASS; ...
T06  PASS     exit 0, run_id ...; giống run1: True; thư mục tạm còn sót: không

6/6 PASS sau ...s, ghi reports/cp6/test-results.csv
```

Mỗi test có log làm bằng chứng trong `reports/cp6/e2e/`.

### Bước 5. Chạy pipeline trên dữ liệu thật (khoảng 3-5 phút)

```bash
python run_pipeline.py --skip-ingest --only clean analysis storage
```

Đây là đường chạy chính Bronze -> Silver -> Gold -> serving. Cuối output phải có:

```
B1_bronze_sha256: PASS
...
R1_gold_rerun_same: PASS
[{"location_id": "NBH", "location_name": "Ninh Bình", ... "total_precip_mm": 807.8, ...}, ...]
ALL PASSED
--> storage xong sau ...s

run_id 2026...: SUCCESS sau ...s, log ở data/logs/2026...
```

Kết quả nằm ở:

| Đường dẫn | Nội dung |
|---|---|
| `data/clean/hourly/` | Silver: 1 dòng = 1 tỉnh x 1 giờ, Parquet chia theo `location_id` |
| `data/clean/rejects/` | dòng bị loại kèm lý do |
| `data/gold/monthly_climate/` | Gold: 1 dòng = 1 tỉnh x 1 tháng (4.080 dòng) |
| `data/results/` | bảng kết quả 3 câu hỏi (Parquet + CSV) |
| `reports/cp5/quality.json`, `serving.json` | 9 kiểm tra chất lượng, kết quả truy vấn serving |
| `data/logs/runs.jsonl` | mỗi lần chạy 1 dòng: run_id, commit, snapshot, số dòng, thời gian, trạng thái |

Muốn chạy toàn bộ (thêm phân tích mở rộng, kiểm chứng, benchmark, biểu đồ, khoảng 15-20 phút):
`python run_pipeline.py --skip-ingest`.

### Bước 6. Mở web demo

```bash
python web/app.py
```

Mở trình duyệt vào http://127.0.0.1:7890. Một số API để thử:

- http://127.0.0.1:7890/api/gold/top-rain?year=2020&month=10&n=5 : top tỉnh mưa nhiều nhất tháng 10/2020, đọc từ Gold
- http://127.0.0.1:7890/api/status : lần chạy pipeline gần nhất, độ mới của Gold, thời gian phản hồi từng API
- http://127.0.0.1:7890/api/health : trả 200 nếu đã có Silver và Gold, 503 nếu chưa chạy pipeline

Tab "Kiểm tra kết quả" trên web có thêm phần "Trạng thái hệ thống" lấy từ `/api/status`.
Dừng server bằng Ctrl+C.

### Bước 7. Demo 3 phút (khoảng 70 giây)

```bash
python demo.py
```

Chạy cả pipeline trên bộ dữ liệu nhỏ (3 tỉnh năm 2020, có chèn lỗi) trong thư mục tạm, không đụng `data/`.
Script in lần lượt: input và lệnh chạy, log của pipeline, bảng Gold và top mưa tháng 10/2020 so với kết quả tính tay,
rồi kết quả kiểm thử và benchmark đã lưu. Cuối phải có `Khớp với Gold: CÓ`. Thêm `--keep` để giữ thư mục tạm,
script in sẵn lệnh mở web trên dữ liệu đó.

## Kiến trúc

```mermaid
flowchart LR
    A[Open-Meteo API<br>ERA5, theo giờ] -->|ingest.py| B[Bronze<br>data/raw/*.json.gz<br>manifest.jsonl + sha256]
    B -->|clean.py: kiểm sha256,<br>R1-R6| C[Silver<br>data/clean/hourly<br>+ rejects]
    C -->|analysis.py| D[Bảng kết quả<br>data/results]
    C -->|storage.py| E[Gold<br>data/gold/monthly_climate]
    D -.->|đối chiếu G3| E
    E -->|Spark SQL / pandas| F[Serving<br>web/app.py<br>/api/gold/top-rain]
    R[run_pipeline.py<br>run_id, log, mã thoát] -.-> B & C & D & E
```

Pipeline chạy theo lô (batch). Dữ liệu là lịch sử theo giờ, cập nhật theo năm, câu hỏi nghiệp vụ là thống kê
tháng/năm nên không cần streaming. Chạy lại cùng snapshot thì ra đúng kết quả cũ (xem test T04, F04).

Hợp đồng dữ liệu giữa các tầng:

| Tầng | Đường dẫn | Grain / khóa | Kiểm tra | Dữ liệu lỗi đi đâu |
|---|---|---|---|---|
| Bronze | `data/raw/<ID>/<ID>_<năm>.json.gz` | 1 file = 1 tỉnh x 1 năm | sha256 khớp manifest, không thiếu file, không có file lạ | dừng pipeline (mã 2), không ghi gì |
| Silver | `data/clean/hourly` | (location_id, ts), không trùng, không null | số dòng đọc = manifest; input = accepted + rejected; đọc lại đủ số giờ | dòng trùng vào `data/clean/rejects`; giá trị ngoài ngưỡng thành null |
| Gold | `data/gold/monthly_climate` | (location_id, year, month) | 9 kiểm tra trong `storage.py` (tổng mưa, tổng nhiệt Gold = Silver ...) | không đạt thì không thay Gold cũ |
| Serving | `/api/gold/top-rain`, Spark SQL | top N theo tháng | kết quả = tính lại từ Silver (SV1) | API trả 400/404 kèm lý do |

Silver, rejects và Gold được ghi vào thư mục `<tên>.staging`, kiểm tra xong mới đổi tên thành thư mục thật
(`pipeline/publish.py`), nên job lỗi giữa chừng không để lại bảng ghi dở.

## Tham số và cấu hình

```
python run_pipeline.py [--check] [--skip-ingest] [--only BƯỚC ...] [--data-dir D] [--reports-dir R]
                       [--year Y] [--month M] [--top N] [--threads N]
```

| Tham số / biến môi trường | Mặc định | Ý nghĩa |
|---|---|---|
| `--only` | tất cả | các bước: ingest, daily, clean, analysis, advanced, verify, benchmark, figures, report, storage, storage_bench, serving_bench |
| `--skip-ingest` | | bỏ 2 bước gọi API |
| `--data-dir`, `WEATHER_DATA_DIR` | `data` | thư mục dữ liệu, dùng khi muốn chạy thử ở chỗ khác |
| `--reports-dir`, `WEATHER_REPORTS_DIR` | `reports` | thư mục ghi báo cáo |
| `--year --month --top` | 2024, 9, 5 | câu hỏi serving của bước storage |
| `--threads`, `SPARK_THREADS` | 8 | Spark chạy `local[N]`; máy yếu thì để 4 |
| `SPARK_DRIVER_MEMORY` | 8g | máy ít RAM thì đặt 4g |

Mã thoát: `0` thành công, `2` môi trường/dữ liệu/tham số sai (chưa chạy bước nào), mã khác là mã lỗi của bước
bị hỏng. Mỗi lần chạy ghi `data/logs/<run_id>/run.json` và log từng bước; log đã thay thư mục home bằng `~`
và tên user bằng `<user>`. Project không dùng API key hay mật khẩu nào.

Ví dụ chạy thử trong thư mục khác mà không đụng `data/`:

```bash
python run_pipeline.py --skip-ingest --only clean analysis storage --data-dir /tmp/thu/data --reports-dir /tmp/thu/reports --year 2020 --month 10 --top 3
```

(thư mục `--data-dir` cần có `raw/` và `manifest.jsonl`, ví dụ chép từ `tests/fixtures/mini/`).

## Lỗi thường gặp

| Hiện tượng | Cách sửa |
|---|---|
| `--check` báo `LỖI Java ... không tìm thấy java` | cài JDK 17 (bước 1), mở terminal mới; hoặc đặt `JAVA_HOME` trỏ tới thư mục JDK |
| `UnsupportedClassVersionError` hoặc `--check` báo Java 8/11 | máy đang dùng Java cũ, cài Java 17 và đặt `JAVA_HOME` |
| `pip install` lỗi khi build numpy/pandas | đang dùng Python 3.13/3.14, tạo lại `.venv` bằng Python 3.12 |
| `--check` báo `LỖI Bronze ... sai sha256` | file trong `data/raw` bị sửa, chạy `git checkout -- data/raw data/manifest.jsonl` |
| Windows: lần chạy đầu bị treo hoặc báo lỗi tải jar | `pipeline/spark_utils.py` tải adapter Hadoop từ Maven Central ở lần đầu, cần internet; không cần `winutils.exe` |
| Spark báo hết bộ nhớ (`OutOfMemoryError`) | đặt `SPARK_DRIVER_MEMORY=4g` và chạy với `--threads 4` |
| Web báo "chưa có bảng Gold" hoặc `/api/health` trả 503 | chưa chạy bước 5 |
| `address already in use` khi mở web | cổng 7890 đang bận, chạy `python web/app.py --port 8000` |
| Muốn tải lại dữ liệu từ API | `python run_pipeline.py` (không có `--skip-ingest`), mất khoảng 1 giờ vì API miễn phí giới hạn số lần gọi |

Đặt biến môi trường: Linux/macOS `export SPARK_DRIVER_MEMORY=4g`, PowerShell `$env:SPARK_DRIVER_MEMORY="4g"`.

## Cấu trúc thư mục

```
run_pipeline.py       chạy cả pipeline bằng 1 lệnh, kiểm tra môi trường, ghi run log
demo.py               demo 3 phút trên bộ dữ liệu nhỏ
pipeline/
  config.py           địa điểm, thời gian, các biến, đường dẫn
  spark_utils.py      tạo SparkSession
  ingest.py           tải dữ liệu, lưu file gốc + manifest
  bronze.py           kiểm file gốc với manifest, snapshot_id
  clean.py            làm sạch, ghi Silver + rejects
  publish.py          ghi vào thư mục tạm rồi mới thay bảng cũ
  analysis.py         câu 1, 2, 3
  advanced.py         phần mở rộng
  verify.py           kiểm chứng độc lập
  storage.py          Gold, serving, 9 kiểm tra chất lượng
  benchmark.py        đo hiệu năng (mức B)
  figures.py          vẽ biểu đồ
bench/                benchmark đồ án 4, 5, 6 (clean_bench, storage_bench, serving_bench, ...)
tests/                pytest, fixture nhỏ (fixtures/mini), oracle tính tay, bộ T01-T06
web/                  web demo (FastAPI)
data/raw/             file json gốc (Bronze)
data/clean/           Silver (sinh ra khi chạy, không có trong git)
data/gold/            Gold
data/results/         bảng kết quả (parquet + csv)
data/logs/            run log (sinh ra khi chạy, không có trong git)
reports/              báo cáo, slide, bằng chứng các checkpoint (cp5/, cp6/, evidence/, figures/)
```

## Dữ liệu

- Nguồn: Open-Meteo Historical Weather API, chọn mô hình `era5` (dữ liệu tái phân tích của ECMWF, ô lưới khoảng 28 km,
  không phải số đo ở trạm). Nhóm cố định 1 mô hình để số liệu các năm đồng nhất với nhau.
- Múi giờ Asia/Ho_Chi_Minh.
- Mỗi lần tải được ghi vào `data/manifest.jsonl` (url, số bản ghi, sha256, thời gian tải).
- Snapshot dùng trong báo cáo: `3d01598cff1f` (340 file, 2.980.848 dòng), in ra ở `python run_pipeline.py --check`.
- Quyền sử dụng: dữ liệu Open-Meteo phát hành theo giấy phép CC BY 4.0 (ghi nguồn Open-Meteo.com), dữ liệu gốc
  ERA5 của Copernicus Climate Change Service. Repo chỉ dùng cho mục đích học tập, có ghi nguồn như trên.

## Làm sạch

- R1: đổi kiểu dữ liệu, parse thời gian
- R2: bỏ dòng trùng (location_id, ts)
- R3: tạo đủ 24 giờ mỗi ngày rồi join để tìm giờ bị thiếu
- R4: giá trị ngoài ngưỡng thì gán null
- R5: thiếu tối đa 3 giờ thì nội suy (chỉ với nhiệt độ, độ ẩm..., không nội suy mưa)
- R6: giá trị mưa lúc H là mưa của 1 giờ trước đó, nên mưa ngày D lấy từ 01:00 ngày D đến 00:00 ngày D+1

Dữ liệu tải về không bị thiếu hay trùng, nên các bước R2-R5 được kiểm tra bằng test với dữ liệu giả.

Về R6: lúc đầu nhóm cộng mưa từ 0h đến 23h, khi so với dữ liệu ngày của Open-Meteo thì chỉ khớp khoảng 79%.
Kiểm tra lại mới thấy giá trị lúc 00:00 là mưa của giờ cuối ngày hôm trước. Sửa lại thì khớp 100%.

## Ba câu hỏi

- Câu 1: nhiệt độ TB tháng = trung bình các giá trị theo giờ trong tháng (`q1_monthly_temp_core.csv`)
- Câu 2: mưa giờ cộng thành ngày, ngày cộng thành tháng (`q2_monthly_precip_core.csv`)
- Câu 3: top 5 ngày mưa lớn nhất mỗi nơi, chỉ tính ngày đủ 24h, dùng `rank()` nên nếu bằng nhau ở hạng 5 thì lấy
  cả (`q3_top5_rain_days_core.csv`)

File `_core` là theo đề (10 điểm, 2019-2023), file `_full` là 34 tỉnh, 2016-2025.

## Phần mở rộng

Chỉ số cực trị theo năm, các đợt nắng nóng, chuỗi ngày khô, số ngày theo cấp mưa, xu hướng nhiệt độ,
mưa và nhiệt độ theo giờ trong ngày, chu kỳ lặp lại của mưa lớn (Gumbel), các đợt mưa lớn 3 ngày,
và phân nhóm khí hậu các tỉnh bằng KMeans.

## Kiểm tra

- Tính lại 3 câu hỏi bằng pandas (đọc thẳng file json, không qua spark) rồi so sánh: khớp hết.
- So với dữ liệu ngày của Open-Meteo (18.260 ngày, 10 điểm): mưa khớp 100%, nhiệt độ TB khớp 100%.
- Cộng tay 24 giờ của ngày 12/09/2021 ở Đà Nẵng: 200,1 mm, giống kết quả Spark.
- Đọc lại parquet đủ 2.980.848 dòng.
- Test trong `tests/` và bộ T01-T06 của đồ án 6 đều chạy qua (xem phần Đồ án 6).

## Một số kết quả

- Ngày mưa lớn nhất (2019-2023): Đà Nẵng 12/09/2021 (200,1 mm), Nghệ An 18/10/2020 (162,6 mm),
  Huế 11/11/2020 (157,5 mm), Hà Nội 03/08/2019 (155,7 mm).
- Đợt mưa 3 ngày lớn nhất: Hà Tĩnh 17-19/10/2020 với 865 mm (đợt lũ miền Trung tháng 10/2020).
  Bão Yagi cũng thấy rõ: ngày 07/09/2024 Hưng Yên mưa 230,6 mm, Hà Nội 208,6 mm.
- Năm 2024 và 2019 nóng nhất trong 10 năm. Xu hướng tăng nhiệt chưa rõ, chỉ 4/34 điểm có ý nghĩa thống kê,
  10 năm là chưa đủ để kết luận.
- KMeans chia được 4 nhóm khá giống các vùng khí hậu: miền Bắc, duyên hải miền Trung, miền Nam và Đà Lạt.

Hiệu năng (đo trên server dùng chung nên chỉ để so sánh tương đối):

| | Kết quả |
|---|---|
| Dung lượng | CSV 611 MB, Parquet 37 MB |
| Đọc và tính câu 1 | CSV 2,47 s, Parquet 0,36 s |
| Phân vùng | đọc 0,14 MB thay vì 70,7 MB nhưng không nhanh hơn vì có nhiều file nhỏ |
| 1 luồng lên 8 luồng | nhanh hơn khoảng 2,5-3 lần |
| So với pandas | Spark nhanh hơn khoảng 1,7-2 lần |

## Hạn chế

- ERA5 là dữ liệu ô lưới nên mưa lớn và nhiệt độ cao nhất thường thấp hơn số đo ở trạm.
- 10 năm là ngắn để nói về xu hướng, và chu kỳ lặp lại trên 10 năm chỉ để tham khảo.
- Tháng 12/2025 bị đánh dấu thiếu vì ngày 31/12/2025 thiếu giá trị mưa lúc 00:00 ngày 1/1/2026.
- Benchmark đo trên máy dùng chung nên số liệu có thể dao động.
- Danh sách lỗi còn mở và người phụ trách: `reports/issue-log.md`.

## Đồ án 4: benchmark và tối ưu

Kết quả: `reports/checkpoint4.md` (báo cáo), `reports/checkpoint4_slides.pptx` (slide theo mẫu), `reports/checkpoint4_report.docx`.

- Baseline: tag `cp4-baseline` (2d75def). Bản tối ưu: tag `cp4-optimized` (5701d22).
- Thay đổi duy nhất (E01): persist DataFrame `clean` trong `pipeline/clean.py` vì nó được 3 action dùng lại.
- Median 5 lần: 128,4 s → 81,2 s (−36,8%), output giống baseline từng dòng.
- Bằng chứng: `reports/benchmark.csv`, `reports/benchmark_summary.json`, `reports/experiment-log.md`,
  `reports/explain-before.txt`, `reports/explain-after.txt`, `reports/correctness.json`.

Chạy lại phép đo:

```bash
git worktree add ../Big-data-cp4-base cp4-baseline
python bench/clean_bench.py --label baseline --repo ../Big-data-cp4-base --run 1
python bench/clean_bench.py --label after --repo . --run 1
python bench/summarize.py
python bench/compare_outputs.py --before ../Big-data-cp4-base --after .
```

## Đồ án 5: storage và serving

Bronze → Silver → Gold → Serving. Báo cáo: `reports/checkpoint5.md`, slide `reports/checkpoint5_slides.pptx`,
giải thích chi tiết `reports/checkpoint5_giai_thich.pdf`, bằng chứng trong `reports/cp5/`.

- Bronze: `data/raw` + `data/manifest.jsonl`, không sửa, kiểm sha256 mỗi lần chạy.
- Silver: `data/clean/hourly` (1 tỉnh × 1 giờ), Parquet partition theo `location_id`; dòng bị loại ở `data/clean/rejects`.
- Gold: `data/gold/monthly_climate` (1 tỉnh × 1 tháng, 4.080 dòng).
- Serving: Spark SQL trên Gold, API `/api/gold/top-rain?year=2024&month=9&n=5`.

```bash
python pipeline/clean.py          # Silver + rejects
python pipeline/storage.py        # kiểm Bronze, dựng Gold, truy vấn serving, quality gate 9 kiểm tra
python bench/storage_bench.py     # benchmark CSV / Parquet / Parquet partition
python bench/rerun_check.py       # chạy lại cùng snapshot, so kết quả
python bench/build_explainer_pdf.py   # tạo lại file PDF giải thích
```

## Đồ án 6: tích hợp và kiểm thử

Báo cáo `reports/checkpoint6.md`, slide `reports/checkpoint6_slides.pptx` (có bản PDF cùng tên), phần điền mẫu brief
`reports/checkpoint6_brief.docx` (có bản PDF), issue log `reports/issue-log.md`. Bằng chứng nằm trong `reports/cp6/`, chạy ở commit
`f1b002f`.

Thay đổi chính:

- `run_pipeline.py`: kiểm tra môi trường (`--check`), run_id và log từng bước, mã thoát rõ ràng, chạy được ở thư mục khác.
- `pipeline/bronze.py`: kiểm sha256 dữ liệu gốc trước khi bật Spark, sai thì dừng mà chưa ghi gì.
- `pipeline/publish.py`: Silver, rejects, Gold ghi vào thư mục `.staging`, kiểm tra đạt mới thay bảng cũ.
- `pipeline/analysis.py`: trung bình cộng bằng decimal, chạy lại không còn lệch 0,01 (issue I03).
- `web/app.py`: `/api/status`, `/api/health`, đo thời gian phản hồi từng API.

Kiểm thử trên fixture `tests/fixtures/mini` (3 file thật năm 2020 của Hà Nội, Huế, Đà Nẵng, chèn 8 lỗi có chủ đích,
xem `tests/make_mini_fixture.py`). Kết quả mong đợi tính bằng Python thuần trong `tests/mini_oracle.py`, không dùng
Spark và không gọi code của pipeline.

| Test | Nội dung | Kết quả |
|---|---|---|
| T01 | chạy fixture -> Silver -> Gold -> serving, so Gold với oracle từng ô | PASS, lệch 0 ô |
| T02 | 1 dòng trùng vào rejects, 7 giờ thiếu được bù, 3 giá trị ngoài ngưỡng, 5 dòng nội suy | PASS |
| T03 | input = accepted + rejected; Σ mưa, Σ nhiệt Silver = Gold; serving = Gold | PASS |
| T04 | chạy lại: Silver, rejects, Gold, bảng câu 1/câu 2 giống hệt (hash) | PASS |
| T05 | thiếu input, Bronze bị sửa, năm không có trong snapshot, Silver mất 1 tỉnh: mã thoát khác 0, bảng cũ giữ nguyên | PASS |
| T06 | chép lại input, chạy lại: giống hệt lần đầu | PASS |
| F01-F04 | chạy, chất lượng, đối soát, chạy lại trên dữ liệu thật 2.980.848 dòng | 4/4 PASS |

Benchmark tầng serving (`bench/serving_bench.py`): câu hỏi "top 5 tỉnh mưa nhiều nhất của 1 tháng", 5 tháng khác nhau,
1 vòng warm-up, 3 cách chạy xen kẽ trong mỗi vòng, cả 15 lần 3 cách cùng kết quả. Đo trên server dùng chung (load khoảng 60).

| Cách | Median | So với tính từ Silver |
|---|---|---|
| Spark cộng lại từ Silver (2,98 triệu dòng, 44 MB) | 0,682 s | 1× |
| Spark SQL trên Gold (4.080 dòng, 0,11 MB) | 0,135 s | 5,1× |
| API `/api/gold/top-rain` (pandas đọc Gold) | 12 ms | 55× |

Lệnh tạo lại bằng chứng:

```bash
python tests/run_t01_t06.py                               # T01-T06 -> reports/cp6/test-results.csv
python tests/run_t01_t06.py --full                        # F01-F04 trên data/ thật (khoảng 8 phút)
python run_pipeline.py --skip-ingest --only serving_bench # -> reports/cp6/benchmark.csv
python tests/make_mini_fixture.py                         # tạo lại fixture từ data/raw (fixture đã có sẵn)
```

Tạo lại slide và file Word (cần thêm `pip install python-pptx python-docx`, mẫu lấy từ tài liệu của thầy):

```bash
python bench/fill_slides_cp6.py BigData_DoAn6_Checkpoint6_Report_Template.pptx reports/checkpoint6_slides.pptx
python bench/fill_docx_cp6.py BigData_DoAn6_Brief_Checkpoint6_Template.docx reports/checkpoint6_brief.docx
```

Lỗi đã biết và việc còn lại: xem `reports/issue-log.md`.

## Đồ án 7: báo cáo và bảo vệ cuối kỳ

Bản nộp là tag `final` trên nhánh `checkpoint-7`.

| Sản phẩm | File |
|---|---|
| Báo cáo cuối kỳ | `reports/final_report.pdf`, bản Word `reports/final_report.docx`, nguồn `reports/final_report.md` |
| Slide 10 trang theo mẫu | `reports/final_slides.pptx`, `reports/final_slides.pdf` (có ghi chú thuyết trình từng slide) |
| Đóng góp thành viên | `reports/contribution.md` |
| Kết quả kiểm thử ở commit cuối | `reports/final/test-results.csv` (T01-T06), `reports/final/test-results-full.csv` (F01-F04), log trong `reports/final/e2e/`, `reports/final/full/` |
| Benchmark | trước/sau tối ưu: `reports/benchmark.csv`; lưu trữ: `reports/cp5/benchmark.csv`; serving: `reports/cp6/benchmark.csv` |
| Việc còn mở | `reports/issue-log.md` |

Demo 3 phút khi bảo vệ:

1. `python run_pipeline.py --check` (môi trường, dữ liệu gốc, snapshot).
2. `python demo.py` (input, log, Gold, so với kết quả tính tay, bằng chứng test và benchmark).
3. `python web/app.py`, mở `/api/gold/top-rain?year=2024&month=9&n=5` và `/api/status`.

Nếu máy demo không chạy được Spark thì dùng log và kết quả đã lưu trong `reports/final/` (mỗi file có run_id, commit,
thời điểm chạy).

Tạo lại bằng chứng và tài liệu:

```bash
python tests/run_t01_t06.py --out reports/final          # T01-T06
python tests/run_t01_t06.py --full --out reports/final   # F01-F04 trên data/ thật
pip install python-docx python-pptx
python bench/build_final_report.py                       # reports/final_report.docx
python bench/fill_slides_final.py BigData_DoAn7_Final_Report_Template.pptx reports/final_slides.pptx
```

Bản PDF chuyển từ file Word và PowerPoint bằng LibreOffice: `soffice --headless --convert-to pdf --outdir reports <file>`.
