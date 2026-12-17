"""Test đồ án 5: bảng Gold, rejects và phép so sánh dữ liệu logic (dữ liệu giả, không đụng data thật)

Chạy: python -m pytest tests/test_storage.py -q
"""
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F

from pipeline.clean import duplicate_rejects, location_dim
from pipeline.spark_utils import get_spark
from pipeline.storage import build_gold, same


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests-storage", threads=2)
    yield s
    s.stop()


def silver_rows(spark):
    """49 giờ: 01/01/2020 00:00 -> 03/01/2020 00:00, mưa 0,5 mm mỗi giờ, 1 giờ 36 °C ngày 2/1"""
    rows = []
    t0 = datetime(2020, 1, 1)
    for h in range(49):
        ts = t0 + timedelta(hours=h)
        temp = 36.0 if h == 30 else 25.0
        rows.append(("HNI", "Hà Nội", "R", ts.year, ts.month, ts.date(), (ts - timedelta(hours=1)).date(), temp, 0.5))
    return spark.createDataFrame(rows, "location_id string, location_name string, region string, year int, month int, "
                                       "date date, precip_date date, temperature_2m double, precipitation double")


def test_gold_kpi_and_reconciliation(spark):
    gold = build_gold(silver_rows(spark), "snap").collect()
    assert len(gold) == 1                                    # grain: 1 tỉnh x 1 tháng
    g = gold[0]
    assert g["n_hours"] == 49
    assert g["precip_tenths"] == 48 * 5                      # bỏ giá trị 00:00 1/1 (thuộc ngày 31/12/2019)
    assert g["total_precip_mm"] == pytest.approx(24.0)
    assert g["rain_days"] == 2                               # 1/1 và 2/1 mỗi ngày 12 mm, 3/1 không có giá trị mưa
    assert g["hot_days"] == 1
    assert g["n_days"] == 3 and g["n_complete_days"] == 2 and not g["is_complete_month"]
    assert g["avg_temp_c"] == pytest.approx((48 * 25.0 + 36.0) / 49, abs=0.005)
    assert g["snapshot_id"] == "snap"


def test_duplicate_rejects_keeps_reason(spark):
    ts = datetime(2020, 1, 1)
    df = spark.createDataFrame([("HNI", ts, "a.json"), ("HNI", ts, "b.json"), ("HNI", ts + timedelta(hours=1), "a.json")],
                               "location_id string, ts timestamp, source_file string")
    r = duplicate_rejects(df).collect()
    assert len(r) == 1 and r[0]["reject_reason"] == "duplicate_key"
    assert r[0]["source_file"] == "a.json"                   # giữ bản tải sau (b.json), loại bản còn lại


def test_same_detects_duplicated_rows(spark):
    a = spark.createDataFrame([(1, 2.0), (2, 3.0)], "k int, v double")
    b = a.unionByName(a.filter(F.col("k") == 1))             # nhân đôi 1 dòng
    assert same(a, a, ["k", "v"])
    assert not same(a, b, ["k", "v"])


def test_location_dim_coordinates_are_double(spark):
    types = dict(location_dim(spark).dtypes)
    assert types["latitude"] == "double" and types["longitude"] == "double"   # trước đây là decimal(6,4)


def test_exact_avg_same_result_in_any_order(spark):
    from pipeline.analysis import exact_avg
    vals = [17.6] * 27 + [18.3]                              # 28 ngày, TB đúng 17,625 (tháng 2 của HPG 2022)
    got = set()
    for seed in range(4):
        df = spark.createDataFrame([(v,) for v in vals], "t_max double").repartition(7, F.rand(seed))
        got.add(df.agg(exact_avg("t_max", 2).alias("a")).first()["a"])
    assert got == {17.63}
