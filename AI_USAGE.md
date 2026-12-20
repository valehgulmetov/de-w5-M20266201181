# AI istifadəsi

**Alət:** Claude (Anthropic), Claude Code tətbiqi.

**Harada istifadə olunub:**
- WSL2 Ubuntu, Java və PySpark mühitinin qurulması.
- `src/` skriptləri (təmizləmə, join, skew/salting, performans ölçmələri, data lake, DuckDB müqayisəsi).
- `REPORT.md` və `DECISIONS.md` mətninin qaralaması; ekran görüntülərinin çəkilməsi (Spark UI headless brauzerlə).

Bütün rəqəmlər bu kompüterdə (i5-4590S, 4 nüvə, 8 GB RAM; WSL-ə ~3.8 GB) ölçülüb və `results/*.txt` fayllarındadır.

**Necə yoxladım:**
- Linux-da yaradılan data Windows-dakı ilə bayt-bayt eynidir (md5), yəni müəllimin generatoru eyni datanı verir.
- Sətir sayı (4 974 062), skew zonası (70, 46.29%) və etibarsız gediş sayı (9 763 + 13) DuckDB ilə ayrıca hesablandı və Spark ilə üst-üstə düşdü.
- DataFrame API və Spark SQL nəticələri `exceptAll` ilə müqayisə olundu (0 fərq); salting nəticəsi salt-sız ilə eynidir; Spark və DuckDB rayon × gün nəticələri eynidir (1 008 sətir).
- Ölçmədə səhv tapdım: eyni DataFrame-in təkrar `collect()`-i shuffle fayllarını təkrar istifadə edirdi (1.79 s → 0.16 s); hesabatda 1-ci run-lar müqayisə olunur, kod düzəldildi.

**Müdafiədə izah etməli olduğum yerlər:** fiziki plan (`FileScan` → `Filter` → `BroadcastHashJoin` → `HashAggregate(partial)` → `Exchange hashpartitioning` → `HashAggregate(final)`), niyə sadə groupBy-da skew görünmür (partial aggregation), salting-in iki mərhələsi, AQE-nin partition-ları birləşdirməsi, `PartitionFilters` ilə pruning.
