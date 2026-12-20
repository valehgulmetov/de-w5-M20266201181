"""Addım 6: gün üzrə partitionlanmış Parquet data lake, qovluq/fayl sayı, partition pruning,
və eyni aqreqasiyanın DuckDB ilə müqayisəsi."""
import shutil
import time

import duckdb
from pyspark.sql import functions as F

from common import LAKE, TRIPS, ZONES, clean, get_spark, header, read_trips, read_zones, timed

DAY = "2026-02-14"
spark = get_spark()
header(spark, "Addım 6 — data lake")
sc = spark.sparkContext

t = clean(read_trips(spark))
enriched = (t.join(F.broadcast(read_zones(spark)), t.pickup_zone == F.col("zone_id"))
             .select("trip_id", "pickup_ts", "pickup_zone", "district", "distance_km", "fare", "payment",
                     "pickup_date"))


def stats(path):
    dirs = [d for d in path.iterdir() if d.is_dir() and d.name.startswith("pickup_date=")]
    files = list(path.glob("pickup_date=*/*.parquet"))
    size = sum(f.stat().st_size for f in files) / 2**20
    return len(dirs), len(files), size


# a) birbaşa partitionBy: hər task hər gün üçün ayrıca fayl yazır
naive = LAKE / "trips_naive"
shutil.rmtree(naive, ignore_errors=True)
sc.setJobDescription("addım 6 — partitionBy (birbaşa)")
t0 = time.perf_counter()
enriched.write.mode("overwrite").partitionBy("pickup_date").parquet(str(naive))
w1 = time.perf_counter() - t0
d, f, s = stats(naive)
print(f"a) partitionBy birbaşa:       {d} qovluq, {f} fayl, {s:.1f} MiB, yazma {w1:.1f} s "
      f"(input partition sayı {enriched.rdd.getNumPartitions()})")

# b) əvvəl gün üzrə repartition: hər gün = bir fayl
lake = LAKE / "trips_by_day"
shutil.rmtree(lake, ignore_errors=True)
sc.setJobDescription("addım 6 — repartition(pickup_date) + partitionBy")
t0 = time.perf_counter()
enriched.repartition("pickup_date").write.mode("overwrite").partitionBy("pickup_date").parquet(str(lake))
w2 = time.perf_counter() - t0
d, f, s = stats(lake)
print(f"b) repartition + partitionBy: {d} qovluq, {f} fayl, {s:.1f} MiB, yazma {w2:.1f} s")
print("Nümunə:", sorted(p.name for p in lake.iterdir())[:3], "...")

# Partition pruning
lk = spark.read.parquet(str(lake))
one_day = lk.filter(F.col("pickup_date") == DAY).groupBy("district").agg(
    F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"))
print(f"--- Bir gün ({DAY}) filtri: explain('formatted') ---")
one_day.explain("formatted")
sc.setJobDescription(f"addım 6 — bir gün ({DAY}), lake")
t_lake, r_lake, res = timed(lambda: spark.read.parquet(str(lake)).filter(F.col("pickup_date") == DAY)
                            .groupBy("district").agg(F.count("*").alias("trips")).collect())
raw_day = (t.filter(F.col("pickup_date") == DAY).join(F.broadcast(read_zones(spark)),
                                                       t.pickup_zone == F.col("zone_id"))
            .groupBy("district").agg(F.count("*").alias("trips")))
sc.setJobDescription(f"addım 6 — bir gün ({DAY}), xam fayllar")
t_raw, r_raw, _ = timed(lambda: clean(read_trips(spark)).filter(F.col("pickup_date") == DAY)
                       .join(F.broadcast(read_zones(spark)), F.col("pickup_zone") == F.col("zone_id"))
                       .groupBy("district").agg(F.count("*").alias("trips")).collect())
print(f"Bir gün: lake (pruning) median {t_lake:.2f} s {[round(x, 2) for x in r_lake]}; "
      f"xam fayllar median {t_raw:.2f} s {[round(x, 2) for x in r_raw]}; "
      f"{sum(r['trips'] for r in res):,} gediş")

# Spark vs DuckDB: eyni rayon × gün aqreqatı
sc.setJobDescription("addım 6 — Spark rayon × gün")
spark_q = (enriched.groupBy("district", "pickup_date")
           .agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"), F.avg("distance_km").alias("d")))
t_sp, r_sp, sp_rows = timed(lambda: enriched.groupBy("district", "pickup_date")
                            .agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"),
                                 F.avg("distance_km").alias("d")).collect())
spark.stop()

con = duckdb.connect()
sql = f"""
    SELECT z.district, CAST(t.pickup_ts AS DATE) AS pickup_date,
           COUNT(*) AS trips, SUM(t.fare) AS revenue, AVG(t.distance_km) AS d
    FROM read_parquet('{TRIPS}/*.parquet') t
    JOIN read_csv('{ZONES}') z ON t.pickup_zone = z.zone_id
    WHERE t.fare > 0 AND t.distance_km > 0
    GROUP BY ALL"""
t_dd, r_dd, dd_rows = timed(lambda: con.sql(sql).fetchall())
t_dd_day, r_dd_day, _ = timed(lambda: con.sql(
    f"""SELECT district, COUNT(*) FROM read_parquet('{lake}/*/*.parquet', hive_partitioning = true)
        WHERE pickup_date = DATE '{DAY}' GROUP BY 1""").fetchall())
same = sorted((r[0], str(r[1]), r[2], round(r[3], 2)) for r in sp_rows) == \
       sorted((r[0], str(r[1]), r[2], round(r[3], 2)) for r in dd_rows)
print(f"Rayon × gün: Spark median {t_sp:.2f} s {[round(x, 2) for x in r_sp]}; "
      f"DuckDB median {t_dd:.2f} s {[round(x, 2) for x in r_dd]}; nəticələr eyni: {same} ({len(dd_rows)} sətir)")
print(f"Bir gün, lake: DuckDB median {t_dd_day:.3f} s {[round(x, 3) for x in r_dd_day]}")
