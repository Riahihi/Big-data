# Experiment log – Đồ án 4

Workload cố định cho mọi thí nghiệm: `python pipeline/clean.py` trên 340 file JSON gốc (34 tỉnh × 2016-2025, 2.980.848 bản ghi giờ),
Spark 4.0.1 `local[8]`, driver 8g, `spark.sql.shuffle.partitions=32`, AQE mặc định (bật). Đo bằng `bench/clean_bench.py`
(event log của Spark), chạy xen kẽ baseline/after, mỗi bên 1 lần warm-up (không tính) + 5 lần đo.

| EXP ID | Commit | Change | Hypothesis | Runtime median | Plan signal | Correctness | Decision |
| --- | --- | --- | --- | --- | --- | --- | --- |
| E00 | `2d75def` (tag `cp4-baseline`) | baseline, không đổi gì | – | 128,4 s (5 lần: 117,7 / 128,4 / 122,2 / 128,8 / 161,4) | 49 job; chuỗi window chạy lại ở cả 3 action: toPandas 35,9 s, ghi hourly 29,7 s, ghi quality 31,9 s; shuffle read 1.355,6 MB | output gốc | mốc so sánh |
| E01 | `5701d22` (tag `cp4-optimized`) | `clean.persist(MEMORY_AND_DISK)` trong `main()` của `clean.py`, unpersist cuối hàm | `clean` bị 3 action dùng lại nên chuỗi window bị tính 3 lần; persist thì chỉ tính 1 lần | 81,2 s (5 lần: 119,0 / 70,2 / 70,2 / 81,2 / 126,0) | 38 job; toPandas 36,8 s (tính 1 lần + tạo cache), ghi hourly 6,7 s, ghi quality 1,6 s; shuffle read 551,3 MB; spill 0 | 6/6 PASS, 2.980.848 dòng giống nhau từng ô | **KEEP** |

## Ghi chú E01

- Giả thuyết viết trước khi chạy: *Nếu bước clean chậm vì DataFrame `clean` được dùng cho 3 action (toPandas bảng chất lượng,
  ghi `hourly`, ghi `quality_report`) nên Spark chạy lại chuỗi window nội suy 3 lần, thì khi persist `clean` một lần,
  chúng tôi kỳ vọng số lượt stage window nặng giảm từ 3 xuống 1, shuffle read giảm khoảng 2/3 và runtime giảm,
  trong khi số dòng, tổng nhiệt độ, tổng lượng mưa và bảng chất lượng giữ nguyên.*
- Kết quả theo từng cặp chạy liền nhau: +45,3%, +42,6%, +37,0%, +21,9% nhanh hơn; riêng cặp 1 chậm hơn 1,1% vì trong lúc chạy
  bản after, load average của server tăng từ 20 lên 92,6 (người khác chạy job).
- Shuffle read giảm 59% chứ không phải 67%: lần tính đầu vẫn phải shuffle đầy đủ, và cache được tạo với 32 partition
  (stage 47 có 32 task thay vì 9 như baseline) nên phần shuffle còn lại không chia đều 3.
- Max task time gần như không đổi (9,82 s → 10,43 s), median task 0,045 s → 0,041 s: không có dấu hiệu skew, bottleneck
  không nằm ở phân phối dữ liệu mà ở việc tính lại.

## Ý tưởng chưa thử (ghi lại để làm tiếp, mỗi lần 1 thay đổi)

- E02: persist `dedup` (khử trùng bằng `row_number`) vì nó vẫn bị tính 3 lần ở các action `count`/`collect` đầu `build_clean`.
  Mỗi lượt chỉ ~1,3 s nên lợi ích dự kiến nhỏ hơn biến động giữa các lần chạy; cần ≥ 5 cặp mới kết luận được.
- E03: thay `quality.write` bằng ghi lại bảng pandas `q` đã có (bỏ 1 action Spark).
