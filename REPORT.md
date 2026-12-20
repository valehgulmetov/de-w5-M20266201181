# Həftə 5 — PySpark, skew və data lake · M20266201181

Data: `python gen_w5.py 20266201181`. Kompüter: **Intel Core i5-4590S, 4 nüvə / 4 thread, 8 GB RAM** (WSL2-yə ~3.8 GB düşür). Mühit: WSL2 Ubuntu 26.04, Java 21, **PySpark 4.3.0**, `local[*]`, driver 2 GB, SparkSession adı **`w5_M20266201181`**. Bütün çıxışlar `results/*.txt`-dədir; müddətlər bu kompüterdə ölçülüb (3 təkrar, median).

## 1. Hazırlıq
- `trips_20266201181/`: 3 Parquet (month=01/02/03, cəmi 71 MB), **4 974 062 sətir**; `zones_20266201181.csv`: **181 zona**, 12 rayon.
- `trips.rdd.getNumPartitions()` = **4** (`maxPartitionBytes` 128 MB, `defaultParallelism` 4); `spark_partition_id()` ilə yalnız 3 partition-da sətir var (1 737 903 / 1 671 227 / 1 564 932): Parquet row group-ları bölünmür, 4-cü split boş qalır. zones: 1 partition. SparkSession yaranması 11.7 s.
- Sxem: `trip_id long, pickup_ts timestamp_ntz, pickup_zone long, distance_km double, fare double, payment string`; zones: `zone_id int, district string`.

![[01_hazirliq.png|whoami, date, nüvə/RAM, sətir və partition sayı, sxem]]

## 2. Təmizləmə (Python UDF yoxdur)

| Problem | Say | Qayda |
|---|---|---|
| `fare < 0` | 9 763 | atılır (`fare > 0`) |
| `distance_km = 0` | 13 | atılır (`distance_km > 0`) |
| hər ikisi | 0 | — |
| NULL / dublikat `trip_id` | 0 / 0 | — |
| `payment` yazılışları: `card` 1 245 598, `'CARD '` 1 243 268, `cash` 1 243 813, `app` 1 241 383 | 4 → 3 | `lower(trim(payment))` |

Təmiz: **4 964 286** sətir (atılan 9 776 = 0.197%); payment: card 2 484 008, cash 1 241 395, app 1 238 883.

![[02_temizleme.png|Etibarsız gedişlər və ödəniş yazılışları, təmizləmə qaydası]]

## 3. Join və aqreqasiya
`trips ⋈ broadcast(zones)` → rayon × gün üzrə `trips`, `revenue = sum(fare)`, `avg_distance_km`. Nəticə **1 008 sətir (12 rayon × 84 gün)** → `results/district_day.csv`. Eyni sorğu Spark SQL ilə (`/*+ BROADCAST(z) */`) yazıldı; `exceptAll` ilə fərqli sətir **0**.

Fiziki plan (formatted): `Scan parquet → Filter → Project → BroadcastHashJoin Inner BuildRight (7) ← BroadcastExchange (6) → HashAggregate(partial) → Exchange hashpartitioning(district, pickup_date, 200) → HashAggregate`. Broadcast-sız variantda (`autoBroadcastJoinThreshold=-1` + `merge` hint): `SortMergeJoin [pickup_zone], [zone_id]` — hər iki tərəf `pickup_zone` üzrə shuffle olunur.

| Join | 1-ci run | 2-ci | 3-cü |
|---|---|---|---|
| BroadcastHashJoin | **1.79 s** | 0.16 s | 0.13 s |
| SortMergeJoin | **4.33 s** | 0.26 s | 0.19 s |

Müqayisə 1-ci run-a görədir: **SMJ 2.4 dəfə yavaş** (4.33 / 1.79). 2-ci və 3-cü run eyni DataFrame obyektində olduğu üçün Spark əvvəlki shuffle fayllarını təkrar istifadə etdi (stage-lər "skipped") — bu ədalətli ölçmə deyil; kod sonradan hər ölçmədə yeni DataFrame quracaq şəkildə düzəldildi.
Ən gəlirli rayon: **rayon_11** — 2 506 308 gediş, 16 291 078.24 (zona 70 bu rayondadır: (70·7) mod 12 + 1 = 11).

## 4. Skew
- Zona üzrə groupBy: **zona 70 — 2 298 197 / 4 964 286 = 46.29%**; qalan 180 zonanın ortası 14 812, maksimumu 15 229 → isti zona **155 dəfə** böyükdür.
- `repartition(16, "pickup_zone")` sonrası partition 7-də **2 505 347 sətir (50.47%)**, qalanlarda 103 560 – 237 398.
- Spark UI, stage 34 (salt-sız, 16 task): Duration min 43 ms / median 71 ms / **max 0.5 s**; Shuffle Read median 2 MiB / 163 735 sətir, **max 27.6 MiB / 2 505 347 sətir** (task 7).

| Variant | median | 3 ölçmə |
|---|---|---|
| sadə groupBy (partial aggregation) | **0.38 s** | 0.85, 0.35, 0.38 |
| repartition(16, zona) + groupBy — skew | 1.27 s | 1.69, 1.27, 1.27 |
| salting K=16, iki mərhələ | 1.75 s | 2.64, 1.60, 1.75 |

Nəticələr üç variantda **eynidir** (trips, revenue 2 rəqəm, avg 6 rəqəm).
**Şərh:** bu kompüterdə salting **sürət vermədi**. Səbəblər: (1) 4 nüvədə isti task 0.5 s çəkir, qalan 15 task 4 nüvəyə paylananda ~0.3 s — isti task işi cəmi ~0.2 s uzadır; (2) salting əlavə bir shuffle və aqreqasiya mərhələsi gətirir (~0.5 s). Salting o zaman qazandırır ki, isti task digərlərinin cəmindən uzun olsun (məs. 16+ nüvə, daha ağır per-row iş və ya join). Ən yaxşı variant sadə groupBy-dır: Spark əvvəlcə hər task-da qismən aqreqasiya edir (`partial_count`, `partial_sum`), shuffle-a zona başına bir sətir gedir — skew aqreqasiyada öz-özünə yox olur.
**Maraqlı sual:** 16 nüvədə bir task 30 s, 15 task 1 s → iş ~30 s çəkir: stage ən yavaş task bitənə qədər bitmir, 15 nüvə 29 s boş qalır.

![[12_spark_ui_skew_stage.png|Spark UI (w5_M20266201181): skew-lu stage 34 — task 7 2.5 milyon sətir, 0.5 s]]
![[13_spark_ui_salting_stage.png|Spark UI: salting variantının stage-i]]
![[11_spark_ui_jobs.png|Spark UI: adlandırılmış job-lar (setJobDescription)]]

## 5. Performans parametrləri
Sorğu: təmizləmə + broadcast join + rayon × gün aqreqatı (fayldan oxuma daxil), hər ölçmədə yeni plan.

| AQE | shuffle.partitions | median | 3 ölçmə | son mərhələdə partition |
|---|---|---|---|---|
| açıq | 200 | 1.70 s | 4.99, 1.70, 1.57 | 1 (AQE birləşdirdi) |
| açıq | 8 | 1.71 s | 1.71, 4.11, 1.06 | 1 |
| söndürülmüş | 200 | 1.82 s | 2.50, 1.82, 1.67 | 200 |
| söndürülmüş | **8** | **0.81 s** | 0.81, 0.81, 0.81 | 8 |

**Əsaslandırma:** shuffle datası kiçikdir (1 008 qrup × 4 partial). AQE söndürüləndə 200 partition = 200 task, hər biri bir neçə ms iş və planlaşdırma xərci → 8-dən 2.2 dəfə yavaş. AQE açıq olanda 200 və 8 eyni sürətdədir, çünki AQE runtime statistikasına görə 200 partition-u 1-ə birləşdirir (`AQEShuffleRead coalesced`) — Spark 3+-ın avtomatik optimallaşdırması bu fərqi tamamilə silir. 1-ci ölçmələrdəki 4–5 s JVM qızma xərcidir.

| cache | aqreqasiya 1 | aqreqasiya 2 | cəmi |
|---|---|---|---|
| yox | 0.79 / 3.41 / 1.33 s | 2.91 / 1.97 / 0.70 s | 3.70 / 5.39 / 2.03 s |
| `cache()` | 50.94 / 7.12 / 8.74 s | 1.18 / 0.64 / 1.04 s | 52.13 / 7.76 / 9.79 s |

Cache ölçüsü: 4 partition, yaddaşda 153.7 MiB. **Əsaslandırma:** `cache()` ilk action-da bütün join olunmuş datanı (5 milyon sətir, deserialized) yaddaşa yazır — bu kompüterdə WSL-ə ~3.8 GB, driver-ə 2 GB düşür və bu, 7–51 s çəkdi (ilk dəfə yaddaş təzyiqi və GC). İkinci aqreqasiya cache-dən oxunur (~0.6–1.2 s), amma qazanc materializasiya xərcini ödəmir. Parquet sütunlu və sıxılmışdır, Spark onu artıq sürətli oxuyur; cache yalnız eyni DataFrame çox dəfə (və ya ağır hesablamadan sonra) istifadə olunanda faydalıdır. Bu data üçün iki aqreqasiyada cache **lazım deyil**.

## 6. Data lake
Təmizlənmiş və rayonla zənginləşdirilmiş gedişlər `pickup_date` üzrə partitionlanmış Parquet kimi yazıldı (`lake/trips_by_day/pickup_date=YYYY-MM-DD/part-*.parquet`).

| Variant | Qovluq | Fayl | Ölçü | Yazma |
|---|---|---|---|---|
| a) `partitionBy("pickup_date")` birbaşa | **84** | **84** | 73.4 MiB | 13.4 s |
| b) `repartition("pickup_date")` + `partitionBy` | 84 | 84 | 73.4 MiB | 92.6 s |

84 qovluq = 3 ay × 28 gün. (a)-da da gün başına bir fayl alındı, çünki hər input partition bir ay faylıdır — bir günün bütün sətirləri yalnız bir task-dadır. Ayları qarışıq data olsaydı, (a) `task sayı × gün` qədər kiçik fayl verərdi; (b) bunu zəmanət edir, amma bütün datanı shuffle etdiyi üçün bu kompüterdə 7 dəfə yavaş oldu (yaddaş təzyiqi).

**Partition pruning** — `filter(pickup_date = '2026-02-14')` planında:
```
FileScan parquet ... PartitionFilters: [isnotnull(pickup_date#25), (pickup_date#25 = 2026-02-14)]
```
Filtr fayl oxunmadan qovluq adına tətbiq olunur — 84 qovluqdan yalnız biri oxunur (55 672 gediş).

| Sorğu | Spark (median) | DuckDB (median) |
|---|---|---|
| Rayon × gün, xam 3 Parquet-dən (təmizləmə + join daxil) | 1.05 s | **0.19 s** |
| Bir gün, lake-dən (pruning) | 1.10 s | **0.009 s** |
| Bir gün, xam fayllardan (filtr) | 0.90 s | — |

Nəticələr Spark və DuckDB-də eynidir (1 008 sətir). Bir gün üçün Spark-da pruning xam oxumadan sürətli olmadı: 84 qovluğun siyahılanması və job planlaşdırması (~1 s sabit xərc) 70 MB-lıq oxumadan bahadır.

**Spark lazım idimi?** Bu data (5 milyon sətir, 71 MB Parquet) üçün **yox — DuckDB kifayət edərdi**: eyni aqreqasiya DuckDB-də 5.5 dəfə, bir günlük sorğu ~120 dəfə sürətlidir, JVM, 11.7 s sessiya açılışı, 2 GB driver yaddaşı və cache-in 7–51 s xərci yoxdur. Spark data bir maşının yaddaşına/diskinə sığmayanda (yüzlərlə GB–TB) və klaster lazım olanda üstünlük qazanır; burada isə bütün data 4 nüvəli kompüterin yaddaşına rahat sığır.

![[03_join_skew_perf_lake.png|Addım 3–6 nəticələri: join tipi, skew, performans, data lake, DuckDB]]
![[14_spark_ui_sql_plan.png|Spark UI: SQL / DataFrame səhifəsi]]

## Məsləhətlərdən öyrəndiklərim
- `df.explain("formatted")`: fiziki plan nömrələnmiş addımlarla — BroadcastHashJoin (7) ← BroadcastExchange (6) dərhal görünür.
- `F.spark_partition_id()`: oxumada 4 partition-dan birinin boş olduğunu, repartition-dan sonra isə bir partition-un 50.47% olduğunu rəqəmlə gördüm.
- `setJobDescription`: Spark UI-da job-lar "addım 4 — skew (salt-sız)" kimi adlanır, stage-i tapmaq asandır.
- AQE-ni söndürmək: AQE açıq olanda 200 partition 1-ə birləşdirilir; söndürüləndə 200 partition 8-dən 2.2 dəfə yavaşdır.
- DuckDB ilə ədalətli müqayisə: "böyük data" 4 nüvəli kompüter üçün böyük deyil — DuckDB 5.5 dəfə sürətlidir.
- Eyni DataFrame-i təkrar `collect()` etmək əvvəlki shuffle fayllarını təkrar istifadə edir — ölçmələr süni sürətli çıxır.
