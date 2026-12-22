from pyspark.sql import functions as F


def clean(raw):
    bad = F.col("fare") <= 0
    short = F.col("distance_km") <= 0
    norm = F.lower(F.trim("payment"))
    counts = raw.agg(F.count("*").alias("total"),
                     F.sum(bad.cast("long")).alias("fare"),
                     F.sum(short.cast("long")).alias("distance"),
                     F.sum((bad & short).cast("long")).alias("both"),
                     F.sum((norm != F.col("payment")).cast("long")).alias("changed")).first()
    payments = {r.payment: r["count"] for r in raw.groupBy("payment").count().collect()}
    valid = (raw.where(~bad & ~short).withColumn("payment", norm)
             .withColumn("day", F.to_date("pickup_ts"))
             .withColumn("fare", F.col("fare").cast("decimal(12,2)")))
    return valid, counts, payments


def daily(df, zones, broadcast=True):
    right = F.broadcast(zones) if broadcast else zones.hint("merge")
    return (df.join(right, df.pickup_zone == right.zone_id)
            .groupBy("district", "day")
            .agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"),
                 F.avg("distance_km").alias("avg_km")))


SQL = """SELECT /*+ BROADCAST(z) */ z.district, t.day, count(*) AS trips,
         sum(t.fare) AS revenue, avg(t.distance_km) AS avg_km
         FROM valid t JOIN zones z ON t.pickup_zone = z.zone_id
         GROUP BY z.district, t.day"""


def duck_query(sid):
    return f"""WITH valid AS (
        SELECT pickup_zone, CAST(pickup_ts AS DATE) AS day,
               CAST(fare AS DECIMAL(12,2)) AS fare, distance_km
        FROM read_parquet('trips_{sid}/*.parquet', hive_partitioning=false)
        WHERE fare > 0 AND distance_km > 0
    ), zones AS (SELECT * FROM read_csv_auto('zones_{sid}.csv'))
    {SQL.replace('/*+ BROADCAST(z) */', '')}"""


def verify(ref, rows):
    expected = {(r[0], r[1]): r[2:] for r in ref}
    assert len(expected) == len(ref) == len(rows)
    for district, day, count, revenue, avg in rows:
        n, money, km = expected.pop((district, day))
        assert count == n and revenue == money and abs(km - avg) < 1e-8
    assert not expected


def by_zone(df, hot=None, buckets=16):
    if hot is None:
        return df.groupBy("pickup_zone").agg(F.count("*").alias("trips"),
                                             F.sum("fare").alias("revenue"))
    salt = F.when(F.col("pickup_zone") == hot,
                  F.pmod(F.xxhash64("trip_id"), F.lit(buckets))).otherwise(0)
    partial = df.withColumn("salt", salt).groupBy("pickup_zone", "salt").agg(
        F.count("*").alias("n"), F.sum("fare").alias("amount"))
    return partial.groupBy("pickup_zone").agg(F.sum("n").alias("trips"),
                                              F.sum("amount").alias("revenue"))
