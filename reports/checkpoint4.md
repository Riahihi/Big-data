# Checkpoint 4 – Benchmark & tối ưu pipeline

Nhóm: Phan Duy Minh Thắng, Lê Anh Quân, Lê Trần Khánh Tùng, Đậu Hà Văn  
Baseline commit: `2d75def` (tag `cp4-baseline`)  
Optimized commit: `5701d22` (tag `cp4-optimized`)  
Nhánh: `checkpoint-4` (tạo từ `checkpoint-3`, commit `f200de2`)

**Kết luận:** persist DataFrame `clean` trong bước làm sạch giảm median runtime từ 128,4 s xuống 81,2 s (−36,8%, nhanh gấp 1,58 lần),
output giống baseline từng dòng. Quyết định: **KEEP**.

## A. Baseline

| Mục | Giá trị |
| --- | --- |
| Workload | `python pipeline/clean.py`: đọc JSON gốc → explode → khử trùng → join lưới giờ → kiểm tra ngưỡng → nội suy bằng window → join dimension → ghi Parquet |
| Input | `data/raw/<ID>/<ID>_<năm>.json.gz`: 340 file, 32 MB nén (184 MB JSON), 2.980.848 bản ghi giờ |
| Output | `data/clean/hourly` (Parquet, partition `location_id`/`year`), `data/results/quality_report` |
| Spark | 4.0.1, Python 3.12.5, Java 17.0.20.1 |
| Master / tài nguyên | `local[8]` (8 luồng trên 1 server 80 luồng dùng chung), driver memory 8g |
| Config chính | `spark.sql.shuffle.partitions=32`, AQE bật (mặc định Spark 4), raw được `cache()` sẵn trong code |
| Cách đo | `bench/clean_bench.py`: chạy `clean.py`, bật event log qua `PYSPARK_SUBMIT_ARGS` (không sửa code pipeline), đọc job/stage/task metrics |
| Lần chạy | 1 warm-up (không tính) + 5 lần: 117,7 / 128,4 / 122,2 / 128,8 / 161,4 s |
| **Median** | **128,4 s** |
| Rows out | 2.980.848 |
| Business metrics | tổng nhiệt độ 76.182.245,6; tổng lượng mưa 698.682,7 mm; 34 địa điểm; 0 giờ thiếu; 0 giờ nội suy |

Số liệu từng lần chạy: `reports/benchmark.csv`. Tổng hợp: `reports/benchmark_summary.json`.

## B. Bottleneck evidence

**Observation.** Các stage có toán tử `Window` chiếm 417,7 / 545,6 s thời gian executor (77%). Nối stage với action qua
`spark.sql.execution.id` trong event log (baseline, lần chạy 3) thì thấy cả 3 action dùng `clean` đều chạy lại chuỗi window:

| Action trong `main()` | Thời gian các stage | Trong đó stage Window | Window trong plan |
| --- | ---: | ---: | ---: |
| `quality.toPandas()` | 35,9 s | 31,7 s (4 stage) | 18 |
| ghi `data/clean/hourly` | 29,7 s | 17,6 s (4 stage) | 19 |
| ghi `quality_report` | 31,9 s | 28,9 s (4 stage) | 18 |

**Evidence.** `reports/explain-before.txt` (danh sách SQL execution, operator trong plan, các stage Window đã chạy thật và physical plan
của lệnh ghi Parquet). Spill = 0, max task 9,8 s so với median 0,045 s nhưng max task gần như không đổi sau tối ưu → không phải skew.

**Bottleneck claim.** Chúng tôi cho rằng bước clean chậm vì DataFrame `clean` (chuỗi 4 biến × 2 chiều window nội suy + khử trùng)
không được persist trong khi 3 action dùng lại nó, nên Spark tính lại toàn bộ chuỗi window 3 lần.

## C. Hypothesis & change

**Hypothesis.** Nếu bước clean chậm vì chuỗi window nội suy bị tính lại cho 3 action, thì khi persist `clean` một lần, chúng tôi kỳ vọng
số lượt stage window nặng giảm từ 3 xuống 1, shuffle read giảm khoảng 2/3 và runtime giảm khoảng 1/3, trong khi số dòng, tổng nhiệt độ,
tổng lượng mưa và bảng chất lượng giữ nguyên.

**Change (một thay đổi, commit `5701d22`):**

```python
# Before
clean, quality, keep, stats, raw = build_clean(spark)
q = quality.toPandas()

# After
clean, quality, keep, stats, raw = build_clean(spark)
clean = clean.persist(StorageLevel.MEMORY_AND_DISK)   # + clean.unpersist() cuối hàm
q = quality.toPandas()
```

`quality` được tạo từ `clean`, nên Spark CacheManager tự dùng bản cache cho cả `quality`. MEMORY_AND_DISK để không lỗi nếu thiếu RAM.

**Control.** Cùng input, cùng `local[8]`, driver 8g, `shuffle.partitions=32`, cùng máy; baseline và after chạy xen kẽ nhau,
mỗi bên trong một thư mục riêng ở đúng commit của mình (`git worktree`).

## D. Before / After (median 5 lần)

| Metric | Baseline | After | Δ |
| --- | ---: | ---: | ---: |
| Runtime median | 128,4 s | 81,2 s | −36,8% |
| Executor run time | 545,6 s | 337,3 s | −38,2% |
| Executor time của stage Window | 417,7 s | 215,9 s | −48,3% |
| Shuffle read / write | 1.355,6 / 1.115,4 MB | 551,3 / 551,3 MB | −59,3% / −50,6% |
| Số job / stage | 49 / 49 | 38 / 38 | −11 |
| Spill | 0 | 0 | 0 |
| Max task / median task | 9,82 s / 0,045 s | 10,43 s / 0,041 s | ≈ |
| Output rows | 2.980.848 | 2.980.848 | 0 |
| Tổng lượng mưa | 698.682,7 mm | 698.682,7 mm | 0 |

Theo từng cặp chạy liền nhau: after nhanh hơn 45,3% / 42,6% / 37,0% / 21,9%; cặp 1 chậm hơn 1,1% vì load average của server tăng
từ 20 lên 92,6 đúng lúc chạy bản after. Lần chạy chậm vẫn được giữ trong bảng, không loại bỏ.

Execution signal đúng như kỳ vọng (lần chạy 3, `reports/explain-after.txt`):

| Action | Baseline | After |
| --- | ---: | ---: |
| `quality.toPandas()` (tính chuỗi + tạo cache) | 35,9 s | 36,8 s |
| ghi `hourly` | 29,7 s | 6,7 s |
| ghi `quality_report` | 31,9 s | 1,6 s |

Action đầu tốn như cũ vì vẫn phải tính toàn bộ chuỗi; 2 action sau đọc cache (`InMemoryTableScan`) thay vì tính lại. Lưu ý: chữ `Window` vẫn xuất hiện trong text plan sau tối ưu vì phần mô tả `InMemoryRelation`
in kèm plan gốc đã cache; bằng chứng thực thi là stage metrics, không phải số chữ trong plan.

## E. Correctness

So trực tiếp output của 2 commit bằng pandas/pyarrow (không qua Spark), `bench/compare_outputs.py` → `reports/correctness.json`:

| Assertion | Kết quả |
| --- | --- |
| A1. Số dòng = 2.980.848 ở cả 2 bên | PASS |
| A2. Số dòng theo từng (location_id, year), 340 nhóm | PASS |
| A3. Business metrics: tổng nhiệt độ, tổng mưa, giờ thiếu, giờ nội suy, ô null, số địa điểm, min/max ts | PASS |
| A4. Schema (26 cột trong file Parquet + 2 cột partition, tên + kiểu) | PASS |
| A5. So khớp từng dòng sau khi sắp theo (location_id, ts) | PASS |
| A6. Bảng quality_report giống hệt | PASS |

Ngoài ra: 13 unit test PASS (1 test chỉ dành cho Windows được skip trên Linux).

## F. Decision

**KEEP** E01. Lý do: runtime median giảm 36,8%; các metric không phụ thuộc tải máy (shuffle −59%, 49 → 38 job, chỉ 1 lượt window)
đều đổi đúng hướng giả thuyết; output không đổi.

**Hạn chế.**

- Server dùng chung, load average lúc đo dao động 16,7 – 100,7, nên runtime dao động lớn (baseline 117,7 – 161,4 s, after 70,2 – 126,0 s).
  Con số −36,8% là median trên máy này, không phải hằng số; chiều hướng được khẳng định bởi 4/5 cặp và các metric không phụ thuộc tải.
- Spark local mode 1 máy, dữ liệu ~3 triệu dòng. Cache tốn bộ nhớ: nếu dữ liệu tăng 10×, MEMORY_AND_DISK sẽ tràn ra đĩa và lợi ích
  phụ thuộc tốc độ đĩa; khi đó nên đo lại spill.
- Mới tối ưu bước clean (bước tốn nhất), chưa đo các bước analysis/advanced.

**Next action.** Thử E02 (persist `dedup`) hoặc E03 (ghi lại bảng pandas thay vì action Spark thứ 3), mỗi lần một thay đổi. Buổi 11: xem xét
storage format / Data Lake cho output và ảnh hưởng tới pipeline.

## Cách chạy lại

```bash
git worktree add ../Big-data-cp4-base cp4-baseline      # bản baseline
python bench/clean_bench.py --label baseline --repo ../Big-data-cp4-base --run 1
python bench/clean_bench.py --label after --repo . --run 1   # ở commit cp4-optimized
python bench/summarize.py
python bench/compare_outputs.py --before ../Big-data-cp4-base --after .
```
