# Báo cáo đồ án cuối kỳ: phân tích nhiệt độ và lượng mưa theo giờ ở Việt Nam bằng PySpark

Nhóm: Phan Duy Minh Thắng (21T1020694), Lê Anh Quân (22T1020710), Lê Trần Khánh Tùng (21T1020819), Đậu Hà Văn (21T1020826)

Repo: https://github.com/Riahihi/Big-data, nhánh `checkpoint-7`, tag `final`. Kết quả kiểm thử trong báo cáo chạy ở commit `ae7d609`, dữ liệu snapshot `3d01598cff1f`.

## 1. Giới thiệu

Open-Meteo cho tải miễn phí dữ liệu thời tiết theo giờ của bất kỳ tọa độ nào, nhưng mỗi lần chỉ được một điểm và một khoảng thời gian. Muốn trả lời câu hỏi đơn giản như "tháng 9/2024 tỉnh nào mưa nhiều nhất" cho cả nước thì phải tải hàng trăm file, gộp lại gần 3 triệu dòng rồi tự cộng. Làm bằng tay hay Excel vừa chậm vừa dễ sai: nhóm đã gặp đúng lỗi cộng lệch một giờ làm tổng mưa ngày chỉ khớp 79% với số liệu ngày của chính Open-Meteo (mục 5.2).

Sản phẩm của nhóm là một pipeline chạy theo lô bằng PySpark, gọi bằng một lệnh:

- tải dữ liệu theo giờ của 34 tỉnh/thành, 2016-2025, lưu nguyên bản kèm manifest có sha256 (Bronze);
- làm sạch theo 6 quy tắc, ghi Parquet theo tỉnh (Silver);
- tính 3 câu hỏi của đề và bảng tỉnh x tháng (Gold);
- phục vụ qua Spark SQL, API và một web 7 tab.

Người dùng là người cần số liệu mưa và nhiệt độ theo tỉnh, theo tháng: sinh viên làm báo cáo, người theo dõi thiên tai, người lập kế hoạch mùa vụ. Họ không cần biết Spark, chỉ cần mở web hoặc gọi `/api/gold/top-rain?year=2024&month=9`.

## 2. Bài toán và yêu cầu

Đề gốc yêu cầu 10 địa điểm, 2019-2023, trả lời 3 câu: nhiệt độ trung bình tháng, tổng lượng mưa tháng, 5 ngày mưa lớn nhất mỗi nơi. Nhóm giữ nguyên 3 câu này (file `_core`) và mở rộng lên 34 tỉnh, 10 năm, 10 biến để có đủ dữ liệu cho phần lưu trữ, serving và benchmark.

| Loại | Yêu cầu | Cách kiểm |
|---|---|---|
| Chức năng | Tải dữ liệu từ API, giữ nguyên file gốc, chạy lại không tải trùng | manifest, sha256, test T05 |
| Chức năng | Làm sạch, trả lời 3 câu hỏi của đề và phần mở rộng | so với pandas và dữ liệu ngày của Open-Meteo |
| Chức năng | Bảng Gold tỉnh x tháng, API top tỉnh mưa nhiều nhất, web | T01, SV1, `/api/status` |
| Phi chức năng | Một lệnh chạy hết Bronze -> Gold dưới 5 phút trên 1 máy | F01: 127,1 s |
| Phi chức năng | Chạy lại cùng snapshot ra đúng kết quả cũ, không nhân đôi | T04, F04 so hash |
| Phi chức năng | Lỗi đầu vào thì dừng, không thay bảng đúng bằng bảng sai | T05, T06 |
| Phi chức năng | Truy vấn serving dưới 1 giây | benchmark serving: 12 ms |
| Phi chức năng | Người khác clone về chạy được, không cần API key | README, clone mới chạy lại |

## 3. Dữ liệu và 5V

Nguồn là Open-Meteo Historical Weather API (`archive-api.open-meteo.com/v1/archive`), cố định mô hình `era5` để các năm đồng nhất, múi giờ Asia/Ho_Chi_Minh. Dữ liệu Open-Meteo phát hành theo CC BY 4.0, dữ liệu gốc ERA5 của Copernicus Climate Change Service; repo ghi nguồn và chỉ dùng cho học tập.

Mỗi lần gọi API lấy 1 tỉnh x 1 năm, lưu thành `data/raw/<ID>/<ID>_<năm>.json.gz`. Mỗi file có một dòng trong `data/manifest.jsonl` gồm url, tham số, số bản ghi, kích thước, sha256 và thời điểm tải. Snapshot dùng trong báo cáo là `3d01598cff1f` (băm từ sha256 của cả 340 file).

| Tầng | Số dòng | Dung lượng | Số file |
|---|---|---|---|
| Bronze (JSON.gz) | 2.980.848 | 32,3 MB | 340 |
| Cùng dữ liệu ghi CSV (để so sánh) | 2.980.848 | 606,8 MB | 8 |
| Silver (Parquet theo tỉnh) | 2.980.848 | 44,0 MB | 34 |
| Gold (tỉnh x tháng) | 4.080 | 0,11 MB | 1 |

10 biến theo giờ: nhiệt độ, độ ẩm, điểm sương, nhiệt độ cảm nhận, lượng mưa, mưa, mã thời tiết, mây, gió, gió giật. Silver thêm thông tin tỉnh (tên, vùng, tọa độ, ô lưới ERA5), `date`, `precip_date`, `year`, `month`, `hour` và 2 cờ `is_missing_row`, `temp_imputed`.

5V của bài toán:

- Volume: khoảng 3 triệu dòng, 600 MB nếu để dạng CSV. Một máy vẫn xử lý được, nên nhóm không nói đây là dữ liệu rất lớn. Cái được ở đây là thiết kế chia theo tỉnh và theo năm, thêm tỉnh hay thêm năm chỉ là thêm file.
- Velocity: dữ liệu lịch sử, mỗi năm cập nhật một lần, nên chạy theo lô là đủ.
- Variety: JSON lồng mảng theo cột, 10 biến khác đơn vị, cộng thêm dữ liệu ngày dùng để đối chiếu.
- Veracity: ERA5 là dữ liệu tái phân tích trên ô lưới khoảng 28 km, mưa cực trị thường thấp hơn số đo ở trạm. Giá trị mưa lúc H là mưa của giờ trước đó (quy tắc R6).
- Value: bảng tháng, ngày mưa cực đoan, đợt nắng nóng, so sánh vùng; trả lời trong vài chục mili giây qua API.

Chất lượng dữ liệu thật: không có dòng trùng, không thiếu giờ, không có giá trị ngoài ngưỡng (F02). Riêng tháng 12/2025 thiếu mưa giờ cuối cùng vì giá trị đó nằm ở 00:00 ngày 1/1/2026, ngoài snapshot; Gold đánh dấu `is_complete_month = false`. Vì dữ liệu thật quá sạch, các quy tắc làm sạch được kiểm bằng một bộ dữ liệu nhỏ có chèn 8 lỗi (mục 8).

## 4. Kiến trúc

![Kiến trúc đã triển khai. Mọi khối trong hình đều có code chạy thật trong repo.](figures/final_architecture.png)

Pipeline chạy theo lô (batch). Dữ liệu là lịch sử theo giờ, cập nhật theo năm, câu hỏi nghiệp vụ là thống kê theo tháng và năm, không ai cần kết quả trong vài giây. Dùng Kafka hay Structured Streaming chỉ thêm thành phần phải vận hành mà không trả lời được câu hỏi nào mới.

| Lựa chọn | Lý do | Cái giá phải trả |
|---|---|---|
| PySpark local[8] | cùng một code chạy được trên cluster; Window, join, ghi Parquet theo partition có sẵn | khởi động JVM mất vài giây; với 3 triệu dòng pandas cũng làm được (đo ở checkpoint 3: Spark nhanh hơn khoảng 1,7-2 lần) |
| Parquet partition theo `location_id` | câu hỏi luôn lọc theo tỉnh; 34 file vừa phải | câu hỏi lọc theo năm vẫn phải đọc cả 34 file |
| Gold chỉ giữ tỉnh x tháng | 4.080 dòng, API đọc thẳng bằng pandas trong 12 ms | câu hỏi theo ngày, theo giờ vẫn phải đọc Silver |
| Ghi vào `.staging` rồi mới đổi tên | job lỗi giữa chừng không để lại bảng ghi dở | trong lúc ghi cần gấp đôi dung lượng |
| Dữ liệu gốc nằm trong git (32 MB) | clone về chạy được ngay, không cần API | repo nặng hơn; năm mới phải commit thêm file |

Thành phần chưa triển khai: chạy trên cluster thật, lịch chạy tự động (cron, Airflow), cảnh báo khi job lỗi, cơ sở dữ liệu cho serving. Các phần này nằm ở mục 10.

## 5. Ingestion và xử lý Spark

### 5.1 Ingestion

`pipeline/ingest.py` gọi API cho từng tỉnh x năm. Gặp HTTP 429 thì chờ theo thời gian server báo, lỗi mạng thì thử lại với thời gian chờ tăng dần. Chạy lại thì file nào đã có trong manifest và sha256 khớp sẽ được bỏ qua, nên không tải trùng và không sinh bản sao. Tải toàn bộ mất khoảng 1 giờ vì giới hạn của API miễn phí; khi chấm chỉ cần dùng snapshot có sẵn trong repo.

Trước khi bật Spark, `pipeline/bronze.py` đọc manifest và kiểm từng file: đủ file, sha256 khớp, không có file lạ. Sai thì dừng với mã thoát 2 và chưa ghi gì (issue I01, test T05b).

### 5.2 Làm sạch (Silver)

| Quy tắc | Nội dung | Trên fixture 8 lỗi |
|---|---|---|
| R1 | ép kiểu, parse thời gian theo múi giờ Việt Nam | |
| R2 | bỏ dòng trùng khóa (location_id, ts), dòng bị bỏ ghi vào `rejects` kèm lý do | 1 dòng |
| R3 | tạo lưới đủ 24 giờ mỗi ngày rồi left join để tìm giờ bị thiếu | 7 giờ |
| R4 | giá trị ngoài ngưỡng vật lý (nhiệt 99 độ, mưa âm, độ ẩm 120%) thành null | 3 giá trị |
| R5 | khoảng trống tối đa 3 giờ thì nội suy (không nội suy mưa) | 5 dòng |
| R6 | mưa lúc H là mưa của giờ trước, nên mưa ngày D lấy từ 01:00 ngày D tới 00:00 ngày D+1 | |

R6 là lỗi nhóm tự phát hiện: ban đầu cộng mưa từ 0h đến 23h thì chỉ khớp 79% số ngày với dữ liệu ngày của Open-Meteo. Kiểm lại mới thấy giá trị lúc 00:00 là mưa của giờ cuối ngày hôm trước. Sửa xong khớp 100% trên 18.260 ngày.

Có 2 phép join, cả hai đều kiểm số dòng:

- Lưới giờ left join dữ liệu, khóa (location_id, ts). Số dòng sau join phải bằng số tỉnh x số giờ trong năm; lệch thì `validate_join_quality` dừng job.
- Bảng tỉnh (34 dòng) join theo `location_id` bằng broadcast join, không gây shuffle. Join này không được làm mất hay nhân bản dòng nào.

Số dòng qua từng bước trên dữ liệu thật (F01, run_id `20261229T070039Z-accd8c`, clean 71,9 s, analysis 28,2 s, storage 26,6 s): Bronze 2.980.848 -> accepted 2.980.848 + rejected 0 -> Silver 2.980.848 -> bảng ngày 124.202 -> Gold 4.080. Silver ghi vào `hourly.staging`, đọc lại kiểm đủ dòng và kiểm input = accepted + rejected rồi mới thay bảng cũ.

### 5.3 Tổng hợp và kế hoạch thực thi

Câu 1 là trung bình các giá trị theo giờ trong tháng. Câu 2 cộng mưa giờ thành ngày, ngày thành tháng. Câu 3 lấy 5 ngày mưa lớn nhất mỗi nơi, chỉ tính ngày đủ 24 giờ, dùng `rank()` nên nếu bằng nhau ở hạng 5 thì lấy cả.

Một quyết định kỹ thuật đáng kể ở đồ án 6: trung bình cộng bằng double phụ thuộc thứ tự cộng giữa các partition, giá trị rơi đúng ,xx5 khi thì làm tròn lên khi thì xuống. Chạy lại cùng dữ liệu, 5 dòng của bảng câu 1 và 7 dòng của bảng khí hậu lệch 0,01. Nhóm chuyển sang cộng bằng decimal (`exact_avg` trong `pipeline/analysis.py`), từ đó chạy lại cho kết quả giống hệt (F04 so hash).

Physical plan của bước làm sạch (`reports/evidence/clean_plan.txt`) có các Window theo `location_id` (nội suy, tìm khoảng trống) nên có Exchange hash partitioning theo tỉnh. Đây là chỗ tốn thời gian nhất và là chỗ nhóm tối ưu ở đồ án 4 (mục 7.1).

## 6. Storage và serving

| Tầng | Đường dẫn | Định dạng / partition | Grain |
|---|---|---|---|
| Bronze | `data/raw/<ID>/<ID>_<năm>.json.gz` + `manifest.jsonl` | JSON.gz gốc, theo tỉnh/năm | 1 file = 1 tỉnh x 1 năm |
| Silver | `data/clean/hourly`, `data/clean/rejects` | Parquet, partition `location_id` | 1 tỉnh x 1 giờ |
| Kết quả câu hỏi | `data/results/q1_*`, `q2_*`, `q3_*`, `a1-a9` | Parquet + CSV | theo từng câu |
| Gold | `data/gold/monthly_climate` | Parquet, 1 file | 1 tỉnh x 1 tháng |

Chọn Parquet vì lưu theo cột và nén: cùng dữ liệu, CSV 606,8 MB còn Parquet 44,0 MB (nhỏ hơn 92,8%), Spark chỉ đọc các cột cần và đẩy điều kiện lọc xuống lúc đọc. Partition theo `location_id` vì gần như câu hỏi nào cũng lọc theo tỉnh. Nhóm đã thử thêm partition theo năm: đọc ít dữ liệu hơn (1 file) nhưng có 340 file nhỏ khoảng 137 KB, truy vấn chậm hơn chỉ partition theo tỉnh (0,72 s so với 0,60 s, mục 7.2), nên không dùng.

Gold `monthly_climate` có 19 cột, các cột chính: `n_hours`, `avg_temp_c`, `min_temp_c`, `max_temp_c`, `total_precip_mm`, `rain_days`, `max_daily_precip_mm`, `hot_days`, `is_complete_month`, `snapshot_id`. Tổng mưa và tổng nhiệt được lưu thêm dạng số nguyên phần mười (`precip_tenths`, `temp_sum_tenths`) để đối soát Gold với Silver bằng phép so sánh bằng, không bị sai số dấu phẩy động.

Serving có 2 đường, cùng đọc Gold:

- Spark SQL: view `gold_monthly_climate`, dùng cho phân tích (`pipeline/storage.py`).
- FastAPI (`web/app.py`): `/api/gold/top-rain?year=&month=&n=` đọc Gold bằng pandas có lọc; `/api/status` cho biết lần chạy gần nhất, độ mới của Gold, p50/p95 thời gian phản hồi và số lỗi; `/api/health` trả 503 khi chưa có Silver và Gold. Tham số sai (tháng 13) trả 400 kèm lý do.

Trước khi thay Gold, `storage.py` chạy 9 kiểm tra (quality gate), trong đó có: Bronze đúng sha256, input = accepted + rejected, khóa Gold duy nhất, tổng mưa và tổng nhiệt Gold = Silver, Gold khớp bảng câu 1 và câu 2, kết quả serving = tính lại từ Silver, dựng Gold 2 lần ra cùng kết quả. Một kiểm tra không đạt thì Gold cũ được giữ nguyên.

Demo trực tiếp dùng `python demo.py`: chạy cả pipeline trên fixture 3 tỉnh trong thư mục tạm (khoảng 70 giây), in log, đọc Gold và so top mưa tháng 10/2020 (Huế 1.282,9 mm, Đà Nẵng 1.115,3 mm, Hà Nội 339,4 mm) với kết quả tính tay.

## 7. Benchmark

Mọi phép đo chạy trên server dùng chung 80 lõi, Spark local[8], cùng snapshot `3d01598cff1f`. Server có người khác dùng nên thời gian dao động; nhóm luôn đo nhiều lần, chạy xen kẽ các phương án và báo trung vị.

### 7.1 Trước và sau tối ưu: bước làm sạch (đồ án 4)

Workload: chạy `pipeline/clean.py` trên toàn bộ dữ liệu, đo từ lúc bắt đầu đến khi ghi xong Silver (có action thật là ghi Parquet). Baseline là commit `2d75def` (tag `cp4-baseline`), bản tối ưu là `5701d22` (tag `cp4-optimized`). Thay đổi duy nhất: `persist()` DataFrame `clean` vì nó được 3 action dùng lại, trước đây mỗi action tính lại cả chuỗi Window từ đầu.

![5 lần chạy mỗi phiên bản, xen kẽ baseline và bản tối ưu. Đường ngang là trung vị.](figures/final_e01_runs.png)

| | Baseline | Sau tối ưu |
|---|---|---|
| 5 lần chạy (s) | 117,7; 128,4; 122,2; 128,8; 161,4 | 119,0; 70,2; 70,2; 81,2; 126,0 |
| Trung vị | 128,4 s | 81,2 s |
| Số job / stage có Window | 49 / 15 | 38 / 12 |
| Shuffle read | 1.355,6 MB | 551,3 MB |
| Số dòng output | 2.980.848 | 2.980.848 |

Speedup = 128,4 / 81,2 = 1,58 lần, thời gian giảm (128,4 - 81,2) / 128,4 = 36,8%. Output giống baseline từng dòng: số dòng, số dòng mỗi tỉnh x năm, tổng nhiệt, tổng mưa, số giờ thiếu đều bằng nhau (`reports/correctness.json`). Lần chạy 1 và 5 của bản tối ưu chậm vì lúc đó máy tải cao (load trung bình lên 90-100 trên 80 lõi, ghi trong `reports/benchmark.csv`), nên nhóm dùng trung vị thay vì trung bình.

### 7.2 Định dạng lưu trữ (đồ án 5)

| Bố cục | Dung lượng | Truy vấn 1 tỉnh x 1 năm | Quét toàn bộ, gom theo tháng |
|---|---|---|---|
| CSV | 606,8 MB | 3,03 s | 3,40 s |
| Parquet không partition | 65,7 MB | 0,48 s (6,3x) | 0,45 s (7,6x) |
| Parquet theo tỉnh + năm (340 file) | 47,8 MB | 0,72 s (4,2x) | 0,99 s (3,4x) |
| Parquet theo tỉnh (34 file, đang dùng) | 44,0 MB | 0,60 s (5,0x) | 0,84 s (4,1x) |

Trung vị 5 lần mỗi bố cục. Parquet không partition nhanh nhất ở quy mô này vì chỉ có 8 file lớn; nhóm vẫn chọn partition theo tỉnh vì đọc 1 tỉnh chỉ mở 1 file và cách này giữ được tốc độ khi dữ liệu tăng.

### 7.3 Serving: Silver và Gold (đồ án 6)

Câu hỏi "top 5 tỉnh mưa nhiều nhất của 1 tháng", 5 tháng khác nhau, 1 vòng warm-up bỏ đi, 3 cách chạy xen kẽ trong mỗi vòng, không cache DataFrame.

| Cách | Trung vị 5 lần | So với Silver |
|---|---|---|
| Spark tính lại từ Silver (2,98 triệu dòng) | 0,682 s | 1x |
| Spark SQL trên Gold (4.080 dòng) | 0,135 s | 5,1x |
| API, pandas đọc Gold | 0,012 s | 55x |

Cả 15 lần, 3 cách ra cùng danh sách tỉnh và cùng tổng mưa. Số liệu đo trên 1 máy, không dùng để suy ra hiệu năng trên cluster; điều rút ra được là tỉ lệ giữa các cách.

## 8. Kiểm thử và độ tin cậy

Kiểm thử tích hợp dùng fixture `tests/fixtures/mini`: 3 file thật năm 2020 (Hà Nội, Huế, Đà Nẵng, 26.346 dòng) có chèn 8 lỗi: trùng dòng, mất 2 giờ, nhiệt 99 độ, mưa âm, khoảng trống 5 giờ, độ ẩm null, độ ẩm 120%, mưa null. Kết quả mong đợi được tính bằng Python thuần trong `tests/mini_oracle.py`, không dùng Spark và không gọi code của pipeline. Mỗi test chạy `run_pipeline.py` như người dùng gõ lệnh, trong thư mục tạm, rồi đọc output bằng pyarrow để so.

| Test | Nội dung | Kết quả thực tế | Trạng thái |
|---|---|---|---|
| T01 | Happy path: fixture -> Silver -> Gold -> serving | exit 0, run_id 20261229T065652Z-abfafc; Gold 36 dòng, lệch 0 ô; serving = HUE 1282.9, DNG 1115.3, HNI 339.4 | PASS |
| T02 | Data quality: trùng, thiếu giờ, ngoài ngưỡng, null | 1 reject (duplicate_key HUE 2020-03-01T10:00); 7 giờ thiếu; 3 ngoài ngưỡng; 5 dòng nội suy; nhiệt độ null 5; mưa null 9; Silver 26352 dòng, lệch 0 ô so với oracle | PASS |
| T03 | Reconciliation giữa các tầng | input 26346 = 26345 + 1; Silver 26352 = 26345 + 7; Σmưa 86427 / 86427; Σnhiệt 6898250 / 6898250; serving = Gold: True; quality gate 9/9 | PASS |
| T04 | Rerun cùng snapshot | exit 0, run_id 20261229T065800Z-8a0897; Silver 26352 dòng / 26352 khóa; giống run1: 9/9 mục (Silver f95193b04962f991, Gold 55997a1bd32700e0) | PASS |
| T05 | Lỗi: thiếu input, Bronze bị sửa, cấu hình sai, Silver hỏng | a thiếu input: exit 2 PASS; b Bronze bị sửa: exit 1 PASS; c cấu hình sai năm: exit 1 PASS; d Silver mất 1 partition: exit 1 PASS | PASS |
| T06 | Phục hồi sau T05 | exit 0, run_id 20261229T065930Z-fdaa82; giống run1: True; thư mục tạm còn sót: không | PASS |

Bằng chứng từng test (log, expected, actual) nằm trong `reports/final/test-results.csv` và `reports/final/e2e/`.

Trên dữ liệu thật chạy thêm F01-F04:

| Test | Nội dung | Kết quả thực tế | Trạng thái |
|---|---|---|---|
| F01 | E2E trên dữ liệu thật (34 tỉnh, 2016-2025) | exit 0, run_id 20261229T070039Z-accd8c, 127.1 s; snapshot 3d01598cff1f; Gold 4080 dòng; top 5: Ninh Bình 807.8, Hưng Yên 782.4, Hà Nội 657.0, Quảng Ninh 635.5, Tuyên Quang 630.8 | PASS |
| F02 | Data quality trên dữ liệu thật | 0 reject; 0 giờ bù; 0 ngoài ngưỡng; 2,980,848 dòng Silver | PASS |
| F03 | Reconciliation trên dữ liệu thật | input 2,980,848 = 2,980,848 + 0; Σmưa 6,986,792 / 6,986,792; Σnhiệt 761,822,456 / 761,822,456; quality gate 9/9 | PASS |
| F04 | Rerun trên dữ liệu thật | exit 0, run_id 20261229T070337Z-46f612; Silver 2,980,848 dòng / 2,980,848 khóa; giống run1 8/8 mục | PASS |

Ngoài ra `python -m pytest -q -m "not e2e"` chạy 28 unit test đạt, 1 test chỉ chạy trên Windows nên được bỏ qua.

Ghi log và theo dõi:

- Mỗi lần chạy `run_pipeline.py` có run_id dạng `20261229T065515Z-fe25b2`, ghi `data/logs/<run_id>/run.json` gồm thời điểm, commit, cấu hình, snapshot đầu vào, số dòng vào/nhận/loại, thời gian và trạng thái từng bước, lỗi. Log từng bước nằm cạnh đó; thư mục home được thay bằng `~`.
- Mã thoát: 0 thành công, 2 môi trường hoặc dữ liệu sai (chưa chạy bước nào), khác là mã lỗi của bước hỏng.
- `/api/status` cho biết Gold đã cũ bao lâu, tháng mới nhất, số tháng chưa đủ dữ liệu, p50/p95 thời gian phản hồi và số lỗi 5xx của từng API.

Phục hồi: Silver và Gold luôn ghi vào `.staging` và chỉ đổi tên khi kiểm tra đạt. Nếu job chết lúc đang đổi tên, lần chạy sau tự khôi phục bảng cũ từ `.old`. Sửa xong nguyên nhân thì chạy lại đúng lệnh cũ (T06). Giới hạn: đây là Spark local trên 1 máy, nhóm chỉ mô phỏng lỗi đầu vào và lỗi giữa chừng; chưa thử mất worker trên cluster, chưa có lịch chạy và cảnh báo tự động.

## 9. Kết quả nghiệp vụ

![Câu 2: lượng mưa trung bình theo tháng của 10 điểm theo đề, 2019-2023. Mùa mưa miền Bắc rơi vào tháng 5-9, miền Trung tháng 9-12, miền Nam tháng 5-11.](figures/q2_seasonal_heatmap.png)

- Ngày mưa lớn nhất trong phạm vi đề (10 điểm, 2019-2023): Đà Nẵng 12/09/2021 với 200,1 mm, Nghệ An 18/10/2020 162,6 mm, Huế 11/11/2020 157,5 mm, Hà Nội 03/08/2019 155,7 mm.
- Đợt mưa 3 ngày lớn nhất 10 năm: Hà Tĩnh 17-19/10/2020 với 865,4 mm, trùng đợt lũ lịch sử miền Trung tháng 10/2020. Tháng 10/2020 Hà Tĩnh mưa 2.065,6 mm, Quảng Trị 1.952,8 mm.
- Bão Yagi: tháng 9/2024 Ninh Bình mưa 807,8 mm, Hưng Yên 782,4 mm, Hà Nội 657,0 mm; riêng ngày 07/09/2024 Hưng Yên 230,6 mm.
- Năm 2024 và 2019 nóng nhất trong 10 năm (cao hơn trung bình 0,49 và 0,40 độ). Xu hướng tăng nhiệt chưa rõ: chỉ 4/34 tỉnh có ý nghĩa thống kê, 10 năm là quá ngắn để kết luận.
- KMeans trên đặc trưng nhiệt độ và mưa theo tháng chia 34 tỉnh thành 4 nhóm khá giống các vùng khí hậu: miền Bắc, duyên hải miền Trung, miền Nam và Đà Lạt (Lâm Đồng).

Người dùng nhận được một bảng tỉnh x tháng đã kiểm chứng, một API trả lời trong vài chục mili giây và một web để xem các kết quả trên mà không phải chạy Spark.

## 10. Giới hạn và hướng phát triển

Giới hạn:

- ERA5 là dữ liệu ô lưới, mưa cực trị và nhiệt độ cao nhất thường thấp hơn số đo ở trạm; kết quả chỉ nên dùng để so sánh tương đối.
- 10 năm ngắn để nói về xu hướng khí hậu; chu kỳ lặp lại trên 10 năm (Gumbel) chỉ để tham khảo.
- Spark chạy local trên 1 máy dùng chung, benchmark có dao động; chưa chạy trên cluster.
- Hướng dẫn mới được làm lại từ đầu trên Linux; trên Windows mới có test đường dẫn (issue I07).
- Phần mở rộng `advanced.py` còn dùng trung bình double, có thể lệch 0,01 giữa các lần chạy (issue I04).

Nếu dữ liệu tăng 100 lần (khoảng 300 triệu dòng, ví dụ 3.400 điểm lưới thay vì 34 tỉnh):

1. Nghẽn đầu tiên là ingestion: tải hiện mất khoảng 1 giờ vì giới hạn API miễn phí, gấp 100 lần là vài ngày. Cần tải song song có kiểm soát hoặc lấy thẳng file ERA5 từ Copernicus, và chỉ tải phần mới theo năm.
2. Bước làm sạch có Window theo tỉnh nên shuffle tăng theo dữ liệu; cần chạy trên cluster (YARN hoặc Kubernetes), dữ liệu trên HDFS hoặc S3, chỉnh số partition và giữ `persist` ở đúng chỗ như E01.
3. Một số bước trong phần mở rộng gọi `toPandas()` về driver; phải bỏ hoặc chỉ làm trên bảng đã tổng hợp.
4. Partition theo tỉnh sẽ thành hàng nghìn thư mục; nên partition theo vùng hoặc theo năm và gộp file nhỏ định kỳ.
5. Gold tăng lên khoảng 400 nghìn dòng, pandas vẫn đọc được nhưng nên chuyển serving sang một cơ sở dữ liệu có chỉ mục (PostgreSQL hoặc DuckDB).

Nếu cần cập nhật sau vài giây thay vì theo năm thì kiến trúc phải đổi: Kafka nhận dữ liệu, Structured Streaming có checkpoint và watermark, sink ghi idempotent. Nếu cần cập nhật hằng ngày thì giữ batch, thêm lịch chạy và xử lý tăng dần theo ngày.

## 11. Đóng góp của thành viên

Minh chứng lấy từ lịch sử git của repo (`git log --all`); chi tiết trong `reports/contribution.md`. Phần việc không nằm trong git do từng thành viên tự trình bày khi bảo vệ.

| Thành viên | Nhiệm vụ | Minh chứng |
|---|---|---|
| Đậu Hà Văn (21T1020826) | code pipeline ban đầu (ingest, clean, analysis, phần mở rộng, kiểm chứng, web); đồ án 4 (benchmark E01); đồ án 5 (Gold, serving, quality gate); đồ án 6 (run_pipeline, kiểm thử T01-T06, run log, monitoring); đồ án 7 (demo, báo cáo cuối kỳ) | commit `a2a4a59`, `5701d22`, `cc74f10`, `f50973f`, `f1b002f`, `b61245f`, `ae7d609` và tag `cp4-optimized`, `cp5`, `cp6`, `final` |
| Lê Trần Khánh Tùng (21T1020819) | tạo repo; checkpoint 3: kiểm tra số dòng sau join trong `clean.py`, chạy được trên Windows không cần winutils (`spark_utils.py`), báo cáo checkpoint 3 | commit `0893761`, `2aa35ad`, `cb364e4`, `584c83d`, `f200de2`; `tests/test_portability.py`, `reports/checkpoint3.md` |
| Phan Duy Minh Thắng (21T1020694) | nhận I04 sau tag `final`: dùng `exact_avg` cho `advanced.py` | chưa có commit trong repo, tự trình bày khi bảo vệ |
| Lê Anh Quân (22T1020710) | nhận I09 sau tag `final`: đo lại benchmark serving trên máy riêng | chưa có commit trong repo, tự trình bày khi bảo vệ |

Việc còn mở sau tag `final` có người phụ trách, hạn và test xác nhận trong `reports/issue-log.md`: I07 chạy lại README trên Windows (Tùng), I04 dùng `exact_avg` cho `advanced.py` (Thắng), I09 đo lại benchmark serving trên máy riêng (Quân), I08 đưa code lên nhánh `main` (Tùng).

## 12. Kết luận

- Chạy được: một lệnh chạy từ dữ liệu gốc tới Gold trong 127,1 giây (F01, máy dùng chung nên có lần lên 221,7 giây); người khác clone repo về làm theo README là chạy được, không cần API key.
- Chạy đúng: kết quả khớp kết quả tính tay trên fixture (lệch 0 ô), khớp pandas và dữ liệu ngày của Open-Meteo trên dữ liệu thật; đối soát tổng mưa, tổng nhiệt giữa các tầng bằng nhau tuyệt đối; chạy lại ra kết quả giống hệt.
- Bàn giao được: README từng bước, `demo.py` cho phần demo, bằng chứng từng lần chạy trong `reports/`, issue log ghi rõ việc còn lại và người phụ trách.

Trạng thái nhóm tự đánh giá: CONDITIONAL, vì hướng dẫn chưa được chạy lại từ đầu trên Windows.

## Phụ lục A. Lệnh chạy

```bash
git clone -b checkpoint-7 https://github.com/Riahihi/Big-data.git
cd Big-data
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python run_pipeline.py --check                                     # kiểm môi trường và dữ liệu gốc
python -m pytest -q -m "not e2e"                                   # 28 passed, 1 skipped
python tests/run_t01_t06.py                                        # T01-T06, khoảng 5 phút
python run_pipeline.py --skip-ingest --only clean analysis storage # dữ liệu thật, khoảng 4 phút
python demo.py                                                     # demo 3 phút trên fixture
python web/app.py                                                  # http://127.0.0.1:7890
```

## Phụ lục B. Bằng chứng

| Nội dung | File |
|---|---|
| Kết quả kiểm thử T01-T06, F01-F04 (bản cuối) | `reports/final/test-results.csv`, `reports/final/test-results-full.csv`, log trong `reports/final/e2e/`, `reports/final/full/` |
| Benchmark làm sạch (trước/sau) | `reports/benchmark.csv`, `reports/benchmark_summary.json`, `reports/correctness.json`, `reports/explain-before.txt`, `reports/explain-after.txt` |
| Benchmark lưu trữ | `reports/cp5/benchmark.csv`, `reports/cp5/benchmark_summary.json`, `reports/cp5/plans/` |
| Benchmark serving | `reports/cp6/benchmark.csv`, `reports/cp6/benchmark_summary.json`, `reports/cp6/plans/` |
| Quality gate, serving | `reports/cp5/quality.json`, `reports/cp5/serving.json` |
| Manifest, snapshot | `data/manifest.jsonl` |
| Issue log | `reports/issue-log.md` |
| Báo cáo các checkpoint | `reports/checkpoint3.md` đến `reports/checkpoint6.md` |
