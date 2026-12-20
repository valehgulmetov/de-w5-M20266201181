"""Ortaq parametrlər: SparkSession, yollar, təmizləmə qaydaları, vaxt ölçmə."""
import os
import statistics
import time
from pathlib import Path

STUDENT_ID = "M20266201181"
SEED_ID = 20266201181  # gen_w5.py ID-ni int() ilə oxuyur (DECISIONS.md, Q0)
APP_NAME = f"w5_{STUDENT_ID}"

ROOT = Path(__file__).resolve().parent.parent
# Data Linux fayl sistemində saxlanılır (WSL-də /mnt/c üzərindən oxumaq çox yavaşdır)
DATA = Path(os.getenv("W5_DATA", ROOT / "data"))
TRIPS = DATA / f"trips_{SEED_ID}"
ZONES = DATA / f"zones_{SEED_ID}.csv"
LAKE = DATA / "lake"
RESULTS = ROOT / "results"


def get_spark(extra: dict | None = None):
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.appName(APP_NAME)
         .master(os.getenv("SPARK_MASTER", "local[*]"))
         .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
         .config("spark.ui.port", "4040")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_trips(spark):
    return spark.read.parquet(str(TRIPS))


def read_zones(spark):
    return spark.read.csv(str(ZONES), header=True, schema="zone_id INT, district STRING")


def clean(df):
    """Təmizləmə qaydaları (REPORT §2). Python UDF yoxdur — yalnız daxili funksiyalar."""
    from pyspark.sql import functions as F
    return (df.withColumn("payment", F.lower(F.trim("payment")))
              .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
              .withColumn("pickup_date", F.to_date("pickup_ts")))


def timed(fn, repeat: int = 3):
    """fn-i `repeat` dəfə işlədir; (median saniyə, bütün ölçmələr, son nəticə)."""
    times, out = [], None
    for _ in range(repeat):
        t0 = time.perf_counter()
        out = fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), times, out


def header(spark, title: str):
    import platform
    sc = spark.sparkContext
    print(f"== {title} ==")
    print(f"app={sc.appName}  master={sc.master}  spark={spark.version}  "
          f"defaultParallelism={sc.defaultParallelism}  cpu={os.cpu_count()}  python={platform.python_version()}")


def hold_ui(spark):
    """HOLD_UI=<saniyə> verilsə, Spark UI (localhost:4040) ekran görüntüsü üçün açıq qalır."""
    sec = int(os.getenv("HOLD_UI", "0"))
    if sec:
        print(f"Spark UI açıqdır: {spark.sparkContext.uiWebUrl} ({sec} s)", flush=True)
        time.sleep(sec)
