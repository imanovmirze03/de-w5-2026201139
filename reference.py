"""Parquet yazmadan eyni generatorun çıxışını yaddaşda yoxla."""
from collections import Counter
from unittest.mock import patch
import pandas as pd
from gen_w5 import generate
from pathlib import Path

sid = 2026201139
stats, methods, zones, days = [], Counter(), [], []


def inspect(df, path, index=False):
    bad = df.fare <= 0
    short = df.distance_km <= 0
    ok = ~(bad | short)
    methods.update(df.payment.value_counts().to_dict())
    stats.append([path.stem, len(df), bad.sum(), short.sum(), (bad & short).sum(),
                  (df.payment == "CARD ").sum(), ok.sum()])
    data = pd.DataFrame(dict(zone=df.pickup_zone, day=df.pickup_ts.dt.date,
                             cents=(100 * df.fare).round().astype(int),
                             units=(100 * df.distance_km).round().astype(int)))[ok]
    zones.append(data.groupby("zone").agg(trips=("cents", "size"), cents=("cents", "sum")))
    data["district"] = "rayon_" + ((data.zone * 7) % 12 + 1).astype(str)
    days.append(data.groupby(["district", "day"]).agg(
        trips=("cents", "size"), cents=("cents", "sum"), units=("units", "sum")))


with patch.object(pd.DataFrame, "to_parquet", inspect):
    generate(sid)
out = Path("reference")
out.mkdir(exist_ok=True)
z = pd.concat(zones).groupby(level=0).sum().sort_values("trips", ascending=False)
d = pd.concat(days).sort_index()
d["revenue"] = d.cents / 100
d["avg_km"] = d.units / (100 * d.trips)
d[["trips", "revenue", "avg_km"]].to_csv(out/"daily.csv")
z.to_csv(out/"zones.csv")
s = pd.DataFrame(stats, columns=["month","raw","fare","distance","both","changed","valid"])
assert d.trips.sum() == z.trips.sum() == s.valid.sum()
print(s.to_string(index=False), s.sum(numeric_only=True), methods, z.head(),
      100*z.trips.iloc[0]/z.trips.sum(), len(d), d.cents.sum(), d.units.sum(), sep="\n")
