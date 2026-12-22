# PySpark, skew və data lake

**Mirzə İmanov · AzTU · M656a · 2026201139**

Üç aylıq 5 098 476 gedişdən 5 088 386-sı təmizləmə qaydalarına uyğun gəldi. 129-cu zonanın payı 64,28% olsa da, iki mərhələli salting bu ölçmədə əlavə vaxt tələb etdi. Adi aqreqasiya 1,3240 saniyə, salting 1,6959 saniyə çəkdi.

## Nəticələr və sübutlar

- [Hesabat və ölçmələr](REPORT.md)
- [Qərar jurnalı](DECISIONS.md)
- [Spark UI görüntüləri](screenshots/)
- [Fiziki planlar, yekun cədvəl və terminal çıxışı](results/)
- [Müstəqil yoxlama nəticələri](reference/)
- [Süni intellektdən istifadə](AI_USAGE.md)

## Mac-da təkrar icra

Python 3, Git və ilk quraşdırma üçün internet tələb olunur. Layihənin əsas qovluğunda `bash run.command` əmrini işə salın. Skript asılılıqları quraşdırır, üç aylıq datanı yaradır, Spark və DuckDB nəticələrini müqayisə edir və hesabatı yeniləyir. Spark UI görüntüləri üçün Google Chrome istifadə olunur.

Salt qruplarının sayını 8-ə dəyişmək üçün `bash run.command 8` işlədin. Ölçmələr kompüterin yükünə görə dəyişə bilər. Xam gedişlər və Parquet çıxışları repoya daxil edilməyib.
