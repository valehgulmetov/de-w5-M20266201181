"""Addım 3: zonalar broadcast join ilə; rayon × gün üzrə gediş sayı, gəlir, orta məsafə.
Eyni sorğu Spark SQL ilə; explain-də join tipi; broadcast-sız variantla müddət müqayisəsi."""
from pyspark.sql import functions as F

from common import RESULTS, clean, get_spark, header, read_trips, read_zones, timed

spark = get_spark()
header(spark, "Addım 3 — join və aqreqasiya")
sc = spark.sparkContext
trips = clean(read_trips(spark))
zones = read_zones(spark)


def agg(df):
    return (df.groupBy("district", "pickup_date")
              .agg(F.count("*").alias("trips"),
                   F.round(F.sum("fare"), 2).alias("revenue"),
                   F.round(F.avg("distance_km"), 3).alias("avg_distance_km")))


# 1) DataFrame API + açıq broadcast
df_bc = agg(trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id))
print("--- DataFrame API, broadcast: explain('formatted') ---")
df_bc.explain("formatted")

# 2) Spark SQL
trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")
df_sql = spark.sql("""
    SELECT /*+ BROADCAST(z) */ z.district, t.pickup_date,
           COUNT(*)                       AS trips,
           ROUND(SUM(t.fare), 2)          AS revenue,
           ROUND(AVG(t.distance_km), 3)   AS avg_distance_km
    FROM trips t JOIN zones z ON t.pickup_zone = z.zone_id
    GROUP BY z.district, t.pickup_date
""")
print("--- Spark SQL: explain() ---")
df_sql.explain()

sc.setJobDescription("addım 3 — DataFrame vs SQL yoxlaması")
diff = df_bc.exceptAll(df_sql).count() + df_sql.exceptAll(df_bc).count()
print(f"DataFrame və SQL nəticələri arasında fərqli sətir: {diff}")

# 3) Broadcast-sız: avtomatik broadcast söndürülür + SHUFFLE_MERGE hint
sc.setJobDescription("addım 3 — broadcast")
# hər ölçmədə yeni DataFrame: eyni obyektin təkrarı əvvəlki shuffle fayllarını istifadə edir
t_bc, all_bc, res = timed(lambda: agg(trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id)).collect())
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
df_smj = agg(trips.join(zones.hint("merge"), trips.pickup_zone == zones.zone_id))
print("--- Broadcast-sız: explain() ---")
df_smj.explain()
sc.setJobDescription("addım 3 — sort-merge join")
t_smj, all_smj, res2 = timed(lambda: agg(trips.join(zones.hint("merge"), trips.pickup_zone == zones.zone_id)).collect())
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

print(f"BroadcastHashJoin: median {t_bc:.2f} s  {[round(x, 2) for x in all_bc]}")
print(f"SortMergeJoin:     median {t_smj:.2f} s  {[round(x, 2) for x in all_smj]}")
print(f"Nisbət SMJ/BHJ: {t_smj / t_bc:.2f}x; nəticələr eyni: {sorted(res) == sorted(res2)}")

out = df_bc.orderBy("pickup_date", "district").toPandas()
RESULTS.mkdir(exist_ok=True)
out.to_csv(RESULTS / "district_day.csv", index=False)
print(f"Nəticə: {len(out)} sətir ({out.district.nunique()} rayon × {out.pickup_date.nunique()} gün) "
      f"-> results/district_day.csv")
print(out.head(8).to_string(index=False))
print("Rayon üzrə cəm (top-5 gəlir):")
print(out.groupby("district")[["trips", "revenue"]].sum().sort_values("revenue", ascending=False).head(5).to_string())
spark.stop()
