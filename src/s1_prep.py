"""Addım 1: sessiya, sətir sayı, partition sayı, sxem; spark_partition_id ilə paylanma (məsləhət)."""
import time

from pyspark.sql import functions as F

from common import TRIPS, get_spark, header, read_trips, read_zones

t0 = time.perf_counter()
spark = get_spark()
header(spark, "Addım 1 — hazırlıq")
print(f"SparkSession yaranma müddəti: {time.perf_counter() - t0:.1f} s, Spark UI: {spark.sparkContext.uiWebUrl}")
sc = spark.sparkContext

sc.setJobDescription("addım 1 — sətir sayı")
trips = read_trips(spark)
zones = read_zones(spark)
print(f"Fayllar: {sorted(p.name for p in TRIPS.glob('*.parquet'))}")
print(f"trips: {trips.count():,} sətir, rdd.getNumPartitions() = {trips.rdd.getNumPartitions()}")
print(f"zones: {zones.count()} sətir, rdd.getNumPartitions() = {zones.rdd.getNumPartitions()}")
print(f"spark.sql.files.maxPartitionBytes = {spark.conf.get('spark.sql.files.maxPartitionBytes')}")
trips.printSchema()
zones.printSchema()

sc.setJobDescription("addım 1 — partition paylanması")
print("Sətirlər partition üzrə (F.spark_partition_id()):")
(trips.groupBy(F.spark_partition_id().alias("partition")).count()
      .orderBy("partition").show(50, truncate=False))
trips.show(3, truncate=False)
spark.stop()
