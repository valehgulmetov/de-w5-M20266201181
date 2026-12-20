# de-w5-M20266201181 — Həftə 5: PySpark, skew və data lake

Data: `python gen_w5.py 20266201181` → 4 974 062 sətir (3 Parquet), 181 zona, skew zonası 70 (46.29%).
Mühit: WSL2 Ubuntu, Java 21, PySpark 4.3.0, `local[*]` (4 nüvə), SparkSession adı `w5_M20266201181`.

```bash
uv venv -p 3.12 ~/venvs/w5 && VIRTUAL_ENV=~/venvs/w5 uv pip install pyspark duckdb pandas pyarrow numpy
mkdir -p ~/w5data && cd ~/w5data && python /path/to/gen_w5.py 20266201181 && cd -
W5_DATA=~/w5data bash run_all.sh            # bütün addımlar, çıxış results/*.txt
W5_DATA=~/w5data python src/s4_skew.py      # tək addım; HOLD_UI=300 ilə Spark UI açıq qalır
```

| Skript | Addım |
|---|---|
| `src/s1_prep.py` | 1. sətir sayı, partition sayı, sxem |
| `src/s2_clean.py` | 2. etibarsız gedişlər, ödəniş yazılışları |
| `src/s3_join_agg.py` | 3. broadcast join, rayon × gün, Spark SQL, explain, BHJ vs SMJ |
| `src/s4_skew.py` | 4. skew zonası, salting |
| `src/s5_perf.py` | 5. shuffle.partitions 200/8, AQE, cache |
| `src/s6_lake.py` | 6. gün üzrə partitionlanmış Parquet, pruning, DuckDB müqayisəsi |

Parametrlər (müdafiə üçün): `SKEW_PARTITIONS`, `SALT`, `SPARK_DRIVER_MEMORY`, `SPARK_MASTER` (məs. `local[2]`).

Nəticələr: `results/` · Hesabat: [REPORT.md](REPORT.md) · Qərarlar: [DECISIONS.md](DECISIONS.md) · AI: [AI_USAGE.md](AI_USAGE.md) · Ekranlar: `screenshots/`
