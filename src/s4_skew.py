"""Addım 4: zona üzrə groupBy, skew-un tapılması, salting ilə iki mərhələli aqreqasiya.

Qeyd: sadə groupBy-da Spark əvvəl hər task daxilində qismən aqreqasiya edir (partial_count),
shuffle-a zona başına bir sətir gedir — skew orada görünmür. Zona açarı ilə shuffle olunan
xam sətirlər (repartition, sort-merge join, pəncərə funksiyası) isə bir task-a yığılır.
Ona görə skew-lu mərhələ repartition(N, "pickup_zone") ilə qurulur (DECISIONS.md, Q4).
"""
import os

from pyspark.sql import functions as F

from common import clean, get_spark, header, hold_ui, read_trips, timed

N = int(os.getenv("SKEW_PARTITIONS", "16"))
SALT = int(os.getenv("SALT", "16"))

spark = get_spark()
header(spark, "Addım 4 — skew")
sc = spark.sparkContext
trips = clean(read_trips(spark)).select("pickup_zone", "fare", "distance_km").cache()
sc.setJobDescription("addım 4 — cache")
total = trips.count()

# 1) Skew-a səbəb olan zona və payı
sc.setJobDescription("addım 4 — zona payları")
shares = (trips.groupBy("pickup_zone").count()
               .withColumn("pct", F.round(100 * F.col("count") / F.lit(total), 2))
               .orderBy(F.desc("count")))
shares.show(5)
top = shares.first()
rest = shares.filter(F.col("pickup_zone") != top["pickup_zone"]).agg(
    F.avg("count").alias("avg"), F.max("count").alias("max")).first()
print(f"Skew zonası: {top['pickup_zone']} — {top['count']:,} / {total:,} = {top['pct']}%; "
      f"qalan zonaların ortası {rest['avg']:.0f}, maksimumu {rest['max']} "
      f"(isti zona {top['count'] / rest['avg']:.0f} dəfə böyük)")

# 2) repartition(N, zona) sonrası sətirlər partition üzrə
sc.setJobDescription("addım 4 — partition paylanması")
print(f"repartition({N}, 'pickup_zone') sonrası sətirlər partition üzrə:")
(trips.repartition(N, "pickup_zone").groupBy(F.spark_partition_id().alias("partition")).count()
      .withColumn("pct", F.round(100 * F.col("count") / F.lit(total), 2))
      .orderBy(F.desc("count")).show(N))


def plain():
    return trips.groupBy("pickup_zone").agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"),
                                            F.avg("distance_km").alias("avg_dist"))


def skewed():
    return (trips.repartition(N, "pickup_zone").groupBy("pickup_zone")
                 .agg(F.count("*").alias("trips"), F.sum("fare").alias("revenue"),
                      F.avg("distance_km").alias("avg_dist")))


def salted():
    s1 = (trips.withColumn("salt", (F.rand(42) * SALT).cast("int"))
               .repartition(N, "pickup_zone", "salt")
               .groupBy("pickup_zone", "salt")
               .agg(F.count("*").alias("n"), F.sum("fare").alias("s_fare"), F.sum("distance_km").alias("s_dist")))
    return (s1.groupBy("pickup_zone")
              .agg(F.sum("n").alias("trips"), F.sum("s_fare").alias("revenue"),
                   (F.sum("s_dist") / F.sum("n")).alias("avg_dist")))


print("--- Skew-lu plan (repartition + groupBy) ---")
skewed().explain("formatted")
print("--- Salting planı ---")
salted().explain()

res = {}
for name, fn in [("plain groupBy", plain), ("skew (salt-sız)", skewed), (f"salting K={SALT}", salted)]:
    sc.setJobDescription(f"addım 4 — {name}")
    med, runs, rows = timed(lambda: fn().collect())
    res[name] = {r["pickup_zone"]: (r["trips"], round(r["revenue"], 2), round(r["avg_dist"], 6)) for r in rows}
    print(f"{name:18s}: median {med:.2f} s  {[round(x, 2) for x in runs]}")

a, b, c = res.values()
print(f"Nəticələr eyni (trips, revenue 2 rəqəm, avg 6 rəqəm): plain=skew {a == b}, skew=salting {b == c}")
print(f"Zona {top['pickup_zone']}: {b[top['pickup_zone']]}")
hold_ui(spark)
spark.stop()
