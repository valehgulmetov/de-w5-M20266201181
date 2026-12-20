"""Addım 5: spark.sql.shuffle.partitions 200 və 8 (AQE açıq/söndürülmüş);
cache() ilə və onsuz eyni DataFrame-dən iki aqreqasiya."""
import time

from pyspark.sql import functions as F

from common import clean, get_spark, header, read_trips, read_zones, timed

spark = get_spark()
header(spark, "Addım 5 — performans parametrləri")
sc = spark.sparkContext


def base():
    t = clean(read_trips(spark))
    return t.join(F.broadcast(read_zones(spark)), t.pickup_zone == F.col("zone_id"))


def q_district_day(df):
    return df.groupBy("district", "pickup_date").agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"),
                                                     F.avg("distance_km").alias("avg_dist"))


def q_zone_payment(df):
    return df.groupBy("pickup_zone", "payment").agg(F.count("*").alias("trips"), F.avg("fare").alias("avg_fare"))


rows = []
for aqe in ("true", "false"):
    for sp in (200, 8):
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        spark.conf.set("spark.sql.shuffle.partitions", str(sp))
        sc.setJobDescription(f"addım 5 — shuffle.partitions={sp}, AQE={aqe}")
        df = q_district_day(base())
        med, runs, _ = timed(lambda: q_district_day(base()).collect())  # hər dəfə yeni plan
        # son mərhələdə real task sayı
        n_out = df.rdd.getNumPartitions()
        rows.append((aqe, sp, med, runs, n_out))
        print(f"AQE={aqe:5s} shuffle.partitions={sp:3d}: median {med:.2f} s {[round(x, 2) for x in runs]}  "
              f"nəticə partition sayı={n_out}")

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.unset("spark.sql.shuffle.partitions")

print("\n--- cache() ilə və onsuz: eyni DataFrame-dən iki aqreqasiya ---")


def two_aggs(use_cache: bool):
    df = base()
    if use_cache:
        df = df.cache()
    t0 = time.perf_counter()
    q_district_day(df).collect()
    t1 = time.perf_counter()
    q_zone_payment(df).collect()
    t2 = time.perf_counter()
    if use_cache:
        df.unpersist(blocking=True)
    return t1 - t0, t2 - t1, t2 - t0


for use_cache in (False, True, False, True, False, True):
    sc.setJobDescription(f"addım 5 — cache={use_cache}")
    a1, a2, tot = two_aggs(use_cache)
    print(f"cache={str(use_cache):5s}: aqreqasiya 1 = {a1:.2f} s, aqreqasiya 2 = {a2:.2f} s, cəmi = {tot:.2f} s")

cached = base().cache()
sc.setJobDescription("addım 5 — cache ölçüsü")
cached.count()
for info in sc._jsc.sc().getRDDStorageInfo():  # Spark UI-dakı Storage səhifəsinin eynisi
    print(f"Cache: {info.numCachedPartitions()} partition, yaddaşda {info.memSize() / 2**20:.1f} MiB, "
          f"diskdə {info.diskSize() / 2**20:.1f} MiB")
cached.unpersist()
spark.stop()
