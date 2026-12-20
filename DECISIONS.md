# Qərar jurnalı · M20266201181

## Q0. Generatora hansı ID verilir
- **Seçim:** `python gen_w5.py 20266201181`; SparkSession adı tam ID ilə: `w5_M20266201181`.
- **Rədd edilən:** `M20266201181` — generator `int()` istifadə edir, "M" ilə `ValueError` verir (1–4-cü həftələrdə də belə).
- Nəticə: 181 zona, isti zona 70, `hot_share = 0.35 + 11/100 = 0.46`. WSL-də yaradılan fayllar Windows-dakı ilə bayt-bayt eynidir (md5).

## Q1. Partition sayı
- **Seçim:** oxumada Spark-ın öz bölgüsü (4 partition = `defaultParallelism`, 3 fayl × ~25 MB); shuffle üçün `spark.sql.shuffle.partitions = 8` + AQE açıq.
- **Rədd edilən:** default 200; `repartition(200)` oxumadan sonra.
- **Niyə:** 4 nüvə və ~60 MB shuffle datası üçün 200 partition = 200 kiçik task, hər biri millisaniyələr, planlaşdırma xərci işdən çox olur. 8 = nüvə sayının 2 qatı: bir task gecikəndə digər nüvələr boş qalmır. AQE açıq olanda 200 də avtomatik birləşdirilir, AQE söndürüləndə fərq görünür (REPORT §5). Qeyd: oxumada 4 partition-dan biri boşdur — Parquet row group-ları bölünmür, 3 fayl 4 split-ə düşəndə bir split-də row group yoxdur.

## Q2. Join strategiyası
- **Seçim:** `broadcast(zones)` — BroadcastHashJoin.
- **Rədd edilən:** SortMergeJoin (shuffle hər iki tərəfdə).
- **Niyə:** zones 181 sətirdir (KB-lar), hər task-a kopyalamaq trips-in 5 milyon sətrini shuffle etməkdən ucuzdur. SMJ trips-i `pickup_zone` üzrə shuffle edir — bu, skew-lu açardır: zona 70-in 46% sətri bir task-a düşür. Ölçmə REPORT §3-də.

## Q3. Skew həlli
- **Seçim:** salting: `salt = int(rand(42) * 16)`, 1-ci mərhələ `(pickup_zone, salt)` üzrə qismən cəmlər (count, sum fare, sum distance), 2-ci mərhələ `pickup_zone` üzrə; orta = cəm / say.
- **Rədd edilən:** (a) yalnız isti zonanı salt etmək; (b) orta məsafəni birbaşa `avg` ilə iki mərhələdə hesablamaq.
- **Niyə:** (a) daha az sətir artırır, amma isti zonanı əvvəlcədən bilmək lazımdır — data dəyişəndə kod qırılır. (b) ortaların ortası səhvdir (qruplar fərqli ölçülüdür), ona görə sum və count ayrıca daşınır. Nəticələr salt-sız variantla eynidir (REPORT §4).

## Q4. Skew-u harada göstərmək
- **Seçim:** `repartition(16, "pickup_zone")` + groupBy.
- **Rədd edilən:** sadə `groupBy("pickup_zone")`.
- **Niyə:** sadə groupBy-da Spark əvvəlcə hər map task daxilində `partial_count/partial_sum` edir, shuffle-a zona başına bir sətir gedir — skew yox olur (REPORT §4: plain variant ən sürətlidir). Real skew zona açarı ilə **xam sətirlər** shuffle olunanda yaranır: sort-merge join, pəncərə funksiyası, `repartition` və ya zona üzrə partitionlanmış yazma. Spark UI-da stage 34: 16 task-dan biri 2 505 347 sətir (27.6 MiB, 0.5 s), median 163 735 sətir (71 ms).

## Q5. Data lake partition açarı
- **Seçim:** `pickup_date` (gün), yazmadan əvvəl `repartition("pickup_date")` → hər gün = bir fayl.
- **Rədd edilən:** (a) `pickup_zone` üzrə partition; (b) repartition-suz `partitionBy`.
- **Niyə:** sorğular gün üzrə filtr edir (pruning), gün başına ~59 000 sətir bərabər paylanıb. (a) zona 70 qovluğu 2.3 milyon, digərləri ~15 000 sətir olardı — skew data lake-ə köçərdi, 181 qovluq. (b) ümumi halda hər task hər gün üçün ayrıca fayl yazır (kiçik fayllar); bu datada hər input partition bir ay olduğu üçün (b) də 84 fayl verdi, seçilmiş repartition variantı isə shuffle səbəbindən 7 dəfə yavaş yazdı (92.6 s vs 13.4 s) — bu data üçün birbaşa partitionBy da kifayət edərdi; repartition ay sərhədləri qarışıq data üçün zəmanətdir (REPORT §6).
