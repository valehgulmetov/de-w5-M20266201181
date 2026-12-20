"""Addım 2: etibarsız gedişlər və ödəniş üsulunun fərqli yazılışları. Python UDF yoxdur."""
from pyspark.sql import functions as F

from common import clean, get_spark, header, read_trips

spark = get_spark()
header(spark, "Addım 2 — təmizləmə")
spark.sparkContext.setJobDescription("addım 2 — problemlərin sayı")
t = read_trips(spark)

checks = t.agg(
    F.count("*").alias("rows"),
    F.sum((F.col("fare") < 0).cast("int")).alias("fare_negative"),
    F.sum((F.col("fare") == 0).cast("int")).alias("fare_zero"),
    F.sum((F.col("distance_km") <= 0).cast("int")).alias("distance_le_0"),
    F.sum(((F.col("fare") <= 0) & (F.col("distance_km") <= 0)).cast("int")).alias("both"),
    F.sum(F.col("fare").isNull().cast("int") + F.col("distance_km").isNull().cast("int")
          + F.col("pickup_ts").isNull().cast("int") + F.col("pickup_zone").isNull().cast("int")
          + F.col("payment").isNull().cast("int")).alias("nulls"),
    (F.count("*") - F.countDistinct("trip_id")).alias("dup_trip_id"),
    F.min("pickup_ts").alias("min_ts"), F.max("pickup_ts").alias("max_ts"),
    F.min("pickup_zone").alias("min_zone"), F.max("pickup_zone").alias("max_zone"),
    F.max("distance_km").alias("max_dist"), F.max("fare").alias("max_fare"),
)
checks.show(truncate=False, vertical=True)

print("Ödəniş üsulunun yazılışları (dırnaq içində, uzunluqla):")
(t.groupBy("payment").count()
  .select(F.concat(F.lit("'"), "payment", F.lit("'")).alias("payment_raw"),
          F.length("payment").alias("len"), "count")
  .orderBy("payment_raw").show(truncate=False))

spark.sparkContext.setJobDescription("addım 2 — təmizlənmiş data")
c = clean(t)
n_raw, n_clean = t.count(), c.count()
print(f"Qayda: fare > 0 və distance_km > 0; payment = lower(trim(payment))")
print(f"Xam: {n_raw:,}  təmiz: {n_clean:,}  atılan: {n_raw - n_clean:,} ({(n_raw - n_clean) / n_raw:.3%})")
c.groupBy("payment").count().orderBy("payment").show()
spark.stop()
