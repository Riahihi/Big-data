"""Tính kết quả mong đợi cho fixture nhỏ bằng Python thuần (không Spark, không import code pipeline)

Cài lại đúng các quy tắc đã ghi trong README:
  R2 bỏ trùng (location_id, ts) | R3 lưới đủ giờ | R4 ngoài ngưỡng -> null
  R5 nội suy tuyến tính khi khoảng trống <= 3 giờ (4 biến liên tục) | R6 mưa giờ H thuộc ngày của H - 1h
  Gold: 1 dòng = 1 tỉnh x 1 tháng, cộng mưa/nhiệt ở đơn vị 0,1 (số nguyên)

Spark làm tròn kiểu HALF_UP nên ở đây dùng Decimal(ROUND_HALF_UP), không dùng round() của Python.
"""
import calendar
import gzip
import json
import re
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

VARS = ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature", "precipitation",
        "rain", "weather_code", "cloud_cover", "wind_speed_10m", "wind_gusts_10m"]
RANGES = {
    "temperature_2m": (-15.0, 50.0), "dew_point_2m": (-30.0, 40.0), "apparent_temperature": (-25.0, 65.0),
    "relative_humidity_2m": (0.0, 100.0), "precipitation": (0.0, 500.0), "rain": (0.0, 500.0),
    "cloud_cover": (0.0, 100.0), "wind_speed_10m": (0.0, 300.0), "wind_gusts_10m": (0.0, 400.0),
    "weather_code": (0.0, 99.0),
}
INTERP = ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature"]
MAX_GAP = 3
NAMES = {"HNI": ("Hà Nội", "Đồng bằng sông Hồng"), "HUE": ("Huế", "Bắc Trung Bộ"), "DNG": ("Đà Nẵng", "Nam Trung Bộ")}


def half_up(x, nd=0):
    if x is None:
        return None
    return float(Decimal(repr(x)).quantize(Decimal(1).scaleb(-nd), rounding=ROUND_HALF_UP))


def tenths(x):
    return None if x is None else int(half_up(x * 10))


def read_file(path):
    m = re.search(r"([A-Z]{3})_(\d{4})\.json\.gz$", path.name)
    loc, year = m.group(1), int(m.group(2))
    with gzip.open(path, "rt", encoding="utf-8") as f:
        h = json.load(f)["hourly"]
    rows = []
    for i, t in enumerate(h["time"]):
        rows.append({"location_id": loc, "ts": datetime.strptime(t, "%Y-%m-%dT%H:%M"),
                     **{v: (None if h[v][i] is None else float(h[v][i])) for v in VARS}})
    return loc, year, rows


def build_silver(raw_dir):
    raw_rows, rejects, silver = 0, [], []
    oor = 0
    for path in sorted(Path(raw_dir).glob("*/*.json.gz")):
        loc, year, rows = read_file(path)
        raw_rows += len(rows)
        by_ts = {}
        for r in rows:  # R2: dòng trùng khóa đi vào rejects
            if r["ts"] in by_ts:
                rejects.append({"location_id": loc, "ts": r["ts"].isoformat(timespec="minutes"),
                                "reject_reason": "duplicate_key"})
            else:
                by_ts[r["ts"]] = r
        start = datetime(year, 1, 1)
        n_hours = (366 if calendar.isleap(year) else 365) * 24
        grid = []
        for k in range(n_hours):  # R3
            ts = start + timedelta(hours=k)
            r = dict(by_ts[ts]) if ts in by_ts else {"location_id": loc, "ts": ts, **{v: None for v in VARS}}
            r["is_missing_row"] = ts not in by_ts
            for v, (lo, hi) in RANGES.items():  # R4
                if r[v] is not None and not lo <= r[v] <= hi:
                    r[v] = None
                    oor += 1
            grid.append(r)
        imputed = [False] * len(grid)
        for v in INTERP:  # R5, mỗi biến tính riêng trên giá trị sau R4
            vals = [r[v] for r in grid]
            secs = [int((r["ts"] - datetime(1970, 1, 1)).total_seconds()) for r in grid]
            prev = [None] * len(grid)
            last = None
            for i, x in enumerate(vals):
                if x is not None:
                    last = i
                prev[i] = last
            nxt = [None] * len(grid)
            last = None
            for i in range(len(grid) - 1, -1, -1):
                if vals[i] is not None:
                    last = i
                nxt[i] = last
            for i, x in enumerate(vals):
                p, n = prev[i], nxt[i]
                if x is None and p is not None and n is not None and secs[n] - secs[p] <= (MAX_GAP + 1) * 3600:
                    pv, nv, pt, nt = vals[p], vals[n], secs[p], secs[n]
                    grid[i][v] = half_up(pv + (nv - pv) * (secs[i] - pt) / (nt - pt), 2)
                    imputed[i] = True
        for r, imp in zip(grid, imputed):
            r["temp_imputed"] = imp
            r["date"] = r["ts"].date()
            r["precip_date"] = (r["ts"] - timedelta(hours=1)).date()
            silver.append(r)
    return raw_rows, rejects, silver, oor


def build_gold(silver):
    temp_m = defaultdict(lambda: {"n": 0, "sum": 0, "min": None, "max": None})
    day_t = defaultdict(lambda: {"max": None, "n": 0})
    day_p = defaultdict(lambda: {"sum": 0, "n": 0})
    for r in silver:
        loc, t, p = r["location_id"], r["temperature_2m"], r["precipitation"]
        tm = temp_m[(loc, r["ts"].year, r["ts"].month)]
        dt = day_t[(loc, r["date"])]
        if t is not None:
            tm["n"] += 1
            tm["sum"] += tenths(t)
            tm["min"] = t if tm["min"] is None else min(tm["min"], t)
            tm["max"] = t if tm["max"] is None else max(tm["max"], t)
            dt["n"] += 1
            dt["max"] = t if dt["max"] is None else max(dt["max"], t)
        if p is not None:
            dp = day_p[(loc, r["precip_date"])]
            dp["sum"] += tenths(p)
            dp["n"] += 1
    month = defaultdict(lambda: {"p": 0, "rain": 0, "maxd": None, "hot": 0, "days": 0, "complete": 0})
    for (loc, d), t in day_t.items():  # chỉ lấy ngày có trong lưới nhiệt độ, bỏ ngày mưa 31/12 năm trước
        p = day_p.get((loc, d), {"sum": 0, "n": 0})
        m = month[(loc, d.year, d.month)]
        m["p"] += p["sum"]
        m["rain"] += p["sum"] >= 10
        m["maxd"] = p["sum"] if m["maxd"] is None else max(m["maxd"], p["sum"])
        m["hot"] += t["max"] is not None and t["max"] >= 35
        m["days"] += 1
        m["complete"] += p["n"] == 24 and t["n"] == 24
    gold = []
    for key in sorted(temp_m):
        loc, y, mo = key
        t, m = temp_m[key], month[key]
        gold.append({
            "location_id": loc, "location_name": NAMES[loc][0], "region": NAMES[loc][1], "year": y, "month": mo,
            "n_hours": t["n"], "temp_sum_tenths": t["sum"], "avg_temp_c": half_up(t["sum"] / t["n"] / 10, 2),
            "min_temp_c": t["min"], "max_temp_c": t["max"], "precip_tenths": m["p"], "total_precip_mm": m["p"] / 10,
            "rain_days": m["rain"], "max_daily_precip_mm": m["maxd"] / 10, "hot_days": m["hot"],
            "n_days": m["days"], "n_complete_days": m["complete"], "is_complete_month": m["days"] == m["complete"],
        })
    return gold


def serving(gold, year, month, top):
    rows = [g for g in gold if g["year"] == year and g["month"] == month]
    rows.sort(key=lambda g: (-g["total_precip_mm"], g["location_id"]))
    return [{"location_id": g["location_id"], "total_precip_mm": g["total_precip_mm"]} for g in rows[:top]]


def run(fixture_dir, year=2020, month=10, top=3):
    raw_rows, rejects, silver, oor = build_silver(Path(fixture_dir) / "raw")
    gold = build_gold(silver)
    first_date = min(r["date"] for r in silver)
    return {
        "raw_rows": raw_rows,
        "rejected_rows": len(rejects),
        "rejects": rejects,
        "accepted_rows": raw_rows - len(rejects),
        "silver_rows": len(silver),
        "missing_rows": sum(r["is_missing_row"] for r in silver),
        "rows_imputed": sum(r["temp_imputed"] for r in silver),
        "out_of_range_total": oor,
        "null_after_clean": {v: sum(r[v] is None for r in silver) for v in INTERP + ["precipitation"]},
        "silver_temp_values": sum(r["temperature_2m"] is not None for r in silver),
        "silver_temp_sum_tenths": sum(tenths(r["temperature_2m"]) or 0 for r in silver),
        "silver_precip_tenths": sum(tenths(r["precipitation"]) or 0 for r in silver if r["precip_date"] >= first_date),
        "gold_rows": len(gold),
        "gold": gold,
        "serving": {"year": year, "month": month, "top": top, "rows": serving(gold, year, month, top)},
        "silver": silver,
    }


def expected_view(result):
    """Phần ghi ra expected.json (bỏ Silver từng dòng cho file gọn)"""
    return {k: v for k, v in result.items() if k != "silver"}
