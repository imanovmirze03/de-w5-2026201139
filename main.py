import contextlib
import io
import platform
import subprocess
import sys
from pathlib import Path
from time import perf_counter
import duckdb
from pyspark.sql import SparkSession, functions as F
from analysis_w5 import clean, daily, SQL, duck_query, verify, by_zone
from evidence import capture

sid = int(sys.argv[1])
salt_n = int(sys.argv[2]) if len(sys.argv) > 2 else 16
assert salt_n > 1
out = Path("results")
out.mkdir(exist_ok=True)
spark = (SparkSession.builder.master("local[*]").appName(f"w5_{sid}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.autoBroadcastJoinThreshold", -1)
         .config("spark.sql.shuffle.partitions", 8).getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("WARN")
print(sc.appName, sc.uiWebUrl)


def plan(frame, name, marker):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        frame.explain("formatted")
    value = buf.getvalue()
    (out / f"{name}.txt").write_text(value)
    assert marker in value, value
    return next(line for line in value.splitlines() if marker in line)


def timed(label, frame):
    sc.setJobGroup(label, label)
    sc.setJobDescription(label)
    start = perf_counter()
    rows = frame.collect()
    elapsed = perf_counter() - start
    print(label, len(rows), round(elapsed, 4))
    return rows, elapsed


def hardware(key):
    return int(subprocess.check_output(["sysctl", "-n", key]))


raw = spark.read.parquet(f"trips_{sid}/*.parquet")
zones = spark.read.csv(f"zones_{sid}.csv", header=True, schema="zone_id LONG, district STRING")
parts = raw.rdd.getNumPartitions()
valid, c, payments = clean(raw)
n = c.total - c.fare - c.distance + c.both
print(raw.schema.simpleString(), parts, c, payments)
valid.createOrReplaceTempView("valid")
zones.createOrReplaceTempView("zones")
bc = daily(valid, zones)
merge = daily(valid, zones, False)
bp = plan(bc, "broadcast", "BroadcastHashJoin")
mp = plan(merge, "merge", "SortMergeJoin")
reference, bt = timed("broadcast", bc)
assert sum(r.trips for r in reference) == n
for label, query in [("merge", merge), ("Spark SQL", spark.sql(SQL))]:
    rows, elapsed = timed(label, query)
    verify(reference, rows)
    if label == "merge":
        mt = elapsed
    else:
        st = elapsed
with duckdb.connect() as db:
    query = duck_query(sid)
    start = perf_counter()
    rows = db.execute(query).fetchall()
    dt = perf_counter() - start
    verify(reference, rows)

plain, pt = timed("plain", by_zone(valid))
hot = max(plain, key=lambda r: r.trips)
salted, salt_t = timed("salted", by_zone(valid, hot.pickup_zone, salt_n))
assert sorted(plain) == sorted(salted)
assert sum(r.trips for r in plain) == n and len(plain) == zones.count()
share = 100 * hot.trips / n
print("Zona", hot, share)
stages = capture(sc, "plain") + capture(sc, "salted")

bench = []
for p in (200, 8):
    spark.conf.set("spark.sql.shuffle.partitions", p)
    for cache in (False, True):
        frame = valid.select("pickup_zone", "payment", "fare", "distance_km")
        if cache:
            frame.cache()
        label = f"{p} cache={cache}"
        a, t1 = timed(label + " zone", by_zone(frame))
        b, t2 = timed(label + " payment", frame.groupBy("payment").agg(
            F.count("*").alias("n"), F.avg("distance_km").alias("avg_km")))
        assert sorted(a) == sorted(plain) and sum(r.n for r in b) == n
        assert {r.payment for r in b} == {"card", "app", "cash"}
        bench.append((p, cache, t1, t2, t1 + t2))
        if cache:
            frame.unpersist(blocking=True)

lake = Path(f"lake_{sid}")
sc.setJobDescription("Data lake")
bc.repartition(8, "day").write.mode("overwrite").partitionBy("day").parquet(str(lake))
folders = list(lake.glob("day=*"))
files = list(lake.glob("day=*/*.parquet"))
stored = spark.read.parquet(str(lake)).select(*bc.columns)
verify(reference, stored.collect())
day = min(r.day for r in reference)
one = stored.where(F.col("day") == F.lit(day))
pruning = plan(one, "pruning", "PartitionFilters")
assert str(day) in pruning
verify([r for r in reference if r.day == day], one.collect())
assert len(folders) == len({r.day for r in reference})
import os
if os.getenv("W5_WAIT") == "1":
    input(f"{sc.uiWebUrl} — UI görüntülərini saxlayıb Enter basın.")
schema_text = raw.schema.simpleString()
columns = bc.columns
app_name = sc.appName
spark_version = spark.version
spark.stop()

import csv
from datetime import date
from decimal import Decimal
with open("reference/daily.csv") as f:
    expected = [(r["district"], date.fromisoformat(r["day"]), int(r["trips"]),
                 Decimal(r["revenue"]), float(r["avg_km"])) for r in csv.DictReader(f)]
verify(expected, reference)
assert c.total == 5098476 and n == 5088386 and hot.pickup_zone == 129
assert hot.trips == 3270729 and c.changed == 1273748
with (out / "daily.csv").open("w") as f:
    w = csv.writer(f)
    w.writerow(columns)
    w.writerows(sorted(reference))
table = "\n".join(f"| {p} | {'var' if cache else 'yox'} | {x:.4f} | {y:.4f} | {t:.4f} |"
                  for p, cache, x, y, t in bench)
best = min(bench, key=lambda row: row[-1])
stage_table = "\n".join(stages) or "UI məlumatı alınmadı. Mərhələləri əl ilə yoxlayın."
base = Path("baseline.md").read_text()
base = base[:base.index("Spark icrası hələ")] + "\n\n" + base[base.index("## Məlumat"):]
report = f"""
## Spark icrası · {app_name}

{platform.machine()} · {hardware('hw.physicalcpu')} fiziki nüvə · {hardware('hw.logicalcpu')} məntiqi nüvə · {hardware('hw.memsize')/2**30:.1f} GiB RAM · local[*] · Spark {spark_version}

Girişdə {c.total} sətir, {parts} partition. Sxem `{schema_text}`.

Spark-da qeyri-müsbət haqq {c.fare}, qeyri-müsbət məsafə {c.distance}, kəsişmə {c.both},
dəyişən ödəniş {c.changed}, qalan sətir {n}. Zona {hot.pickup_zone} üzrə {hot.trips} gediş ({share:.4f}%).
DataFrame, SQL, DuckDB, nəzarət hesabı və yenidən oxunan Parquet üzrə {len(reference)} qrup uyğun gəldi.
Gəlir və say dəqiq, orta məsafə 1e-8 km mütləq xəta həddində yoxlanıldı.

| Sorğu | Saniyə |
|---|---:|
| Broadcast DataFrame | {bt:.4f} |
| Sort-merge | {mt:.4f} |
| Spark SQL | {st:.4f} |
| DuckDB | {dt:.4f} |
| Zona üzrə adi | {pt:.4f} |
| Zona üzrə salting, {salt_n} qrup | {salt_t:.4f} |

Plan sətirləri `{bp.strip()}` və `{mp.strip()}`. Tam planlar results qovluğundadır.
Broadcast variantı {abs(mt-bt):.4f} s {'tez' if bt < mt else 'gec'} bitdi.
Kiçik zona cədvəlini yaymaq böyük tərəfi join üçün yenidən bölmək ehtiyacını aradan qaldırır.
Salting {abs(salt_t-pt):.4f} s {'tez' if salt_t < pt else 'gec'} bitdi.
Hər iki yanaşma bütün zonalarda eyni say və gəliri verdi.

### Task müddətləri (ms)

| Job | Stage | Göstərici | Min | P25 | Median | P75 | Maks |
|---|---:|---|---:|---:|---:|---:|---:|
{stage_table}

### Eyni DataFrame-dən iki aqreqasiya

| Shuffle | Cache | Zona, s | Ödəniş, s | Cəm, s |
|---:|---|---:|---:|---:|
{table}

Ən aşağı cəm {best[3]+best[2]:.4f} s oldu ({best[0]} partition, cache {'var' if best[1] else 'yoxdur'}).
İlk əməliyyata cache-in doldurulması daxildir. İkincisi saxlanmış sütunları təkrar istifadə edir.
200 hissə kiçik qruplarda daha çox task planlaşdırma xərci yarada bilər.
AQE söndürülüb ki, Spark təyin edilmiş hissələri avtomatik birləşdirməsin.

### Data lake və mühərrik seçimi

{len(folders)} gün qovluğu və {len(files)} Parquet faylı yarandı. Xidmət faylları sayılmadı.
{day} sorğusunun planındakı `{pruning.strip()}` filtrin qovluq seçiminə tətbiqini göstərir.

DuckDB eyni nəticəni {dt:.4f} s, Spark broadcast isə {bt:.4f} s ərzində qaytardı.
Bu Mac-da tək sorğu üçün DuckDB kifayət etdi. Spark burada paylanmış emalın
mexanizmlərini öyrənməyə imkan verdi. Müddətlər bir icradandır, sessiyanın açılması
daxil deyil. Disk keşinin və JVM isinməsinin təsiri ayrıca ayrılmayıb.

Formatted explain ilə join operatorunu və PartitionFilters sətrini ayrı görmək olur.
setJobDescription ilə adi və salt əlavə edilmiş işləri UI-da adlarına görə ayırmaq olur.
"""
Path("REPORT.md").write_text(base + report)
print(report)
