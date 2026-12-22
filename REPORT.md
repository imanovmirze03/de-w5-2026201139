# Həftə 5 · PySpark, skew və data lake

**Mirzə İmanov** · AzTU · M656a · 2026201139

## İlkin nəticələr

Üç ayda 5 098 476 gediş yaranıb. Təmizləmədən sonra 5 088 386 gediş qalıb.
139 zona arasında **129-cu zona 3 270 729 gedişlə 64,2783% paya** malikdir.
İkinci yerdəki 128-ci zonada 13 483 gediş var. Ən sıx zona təxminən 243 dəfə çox gediş alıb.

Bu rəqəmlər reference.py ilə eyni generatorun aylıq DataFrame-lərindən hesablanıb.
Parquet yazılması bu yoxlamada yaddaşda emalla əvəz edilib. 

## Məlumat keyfiyyəti

| Ay | Giriş | Mənfi haqq | Sıfır məsafə | CARD + boşluq | Qalan |
|---|---:|---:|---:|---:|---:|
| Yanvar | 1 993 755 | 3 895 | 5 | 498 277 | 1 989 855 |
| Fevral | 1 579 184 | 3 146 | 2 | 394 757 | 1 576 036 |
| Mart | 1 525 537 | 3 042 | 0 | 380 714 | 1 522 495 |
| **Cəm** | **5 098 476** | **10 083** | **7** | **1 273 748** | **5 088 386** |

Gedişi tamamlanmış səfər kimi qəbul etdiyim üçün haqqın və məsafənin müsbət olmasını
tələb etdim. İki xəta eyni sətirdə rast gəlinməyib. 7 məsafə yuvarlaqlaşdırma nəticəsində
sıfır ola bilər. Bu qayda həmin çox qısa səfərləri də çıxarır.

İlkin ödəniş yazılışları `card` (1 276 168), `CARD ` (1 273 748), `app` (1 275 063)
və `cash` (1 273 497) olub. trim və lower ilk iki variantı birləşdirir.
Normallaşdırma üçün ayrıca sətir silinmir. Bütün saylar filtrləmədən əvvəl hesablanıb.

## Aqreqasiya və yoxlama

Rayon və gün üzrə 12 × 84 = **1 008 qrup** alınıb. Generator hər ayın ilk 28 gününü
əhatə edir. Ümumi gəlir **33 078 001,49**, məsafə **25 448 644,62 km** olub.
reference/daily.csv hər qrupun sayını, gəlirini və orta məsafəsini göstərir.
reference/zones.csv faylında gəlir yüzdə bir vahidlə saxlanılır.
Nəzarət hesabı rayonları generatorun düsturu ilə tapır. Spark və DuckDB isə CSV ilə join edir.

## Skew necə ölçülür?

129-cu zonanın payı təmiz sətirlər arasında hesablanıb. Generator təsadüfi zona
seçəndə də 129-u seçə bilər. Buna görə faktiki pay 64%-i bir qədər keçir.
Adi groupBy zamanı Spark hər giriş partition-unda qismən saya və toplaya bilir.
Bu, shuffle zamanı daşınan məlumatı azaldır. Açarın yüksək payı təkbaşına
uzun task sübutu deyil. Hər mərhələ üçün medianla maksimumu müqayisə etmək lazımdır.

İkinci variant 129-cu zonanın trip_id hash-ini 16 qrupa bölür. Digər zonalarda salt sıfırdır.
Əvvəl zona və salt üzrə say və gəlir, sonra zona üzrə həmin cəmlərin toplamı hesablanır.
İkinci shuffle əlavə xərc yarada bilər. Bərabərlik bütün zonalar üzrə yoxlanılır.

## Spark icrası · w5_2026201139

arm64 · 8 fiziki nüvə · 8 məntiqi nüvə · 8.0 GiB RAM · local[*] · Spark 3.5.5

Girişdə 5098476 sətir, 8 partition. Sxem `struct<trip_id:bigint,pickup_ts:timestamp_ntz,pickup_zone:bigint,distance_km:double,fare:double,payment:string>`.

Spark-da qeyri-müsbət haqq 10083, qeyri-müsbət məsafə 7, kəsişmə 0,
dəyişən ödəniş 1273748, qalan sətir 5088386. Zona 129 üzrə 3270729 gediş (64.2783%).
DataFrame, SQL, DuckDB, nəzarət hesabı və yenidən oxunan Parquet üzrə 1008 qrup uyğun gəldi.
Gəlir və say dəqiq, orta məsafə 1e-8 km mütləq xəta həddində yoxlanıldı.

| Sorğu | Saniyə |
|---|---:|
| Broadcast DataFrame | 2.5507 |
| Sort-merge | 6.2921 |
| Spark SQL | 0.8279 |
| DuckDB | 0.1036 |
| Zona üzrə adi | 1.3240 |
| Zona üzrə salting, 16 qrup | 1.6959 |

Plan sətirləri `+- * BroadcastHashJoin Inner BuildRight (8)` və `+- * SortMergeJoin Inner (11)`. Tam planlar results qovluğundadır.
Broadcast variantı 3.7414 s tez bitdi.
Kiçik zona cədvəlini yaymaq böyük tərəfi join üçün yenidən bölmək ehtiyacını aradan qaldırır.
Salting 0.3719 s gec bitdi.
Hər iki yanaşma bütün zonalarda eyni say və gəliri verdi.

### Task müddətləri (ms)

| Job | Stage | Göstərici | Min | P25 | Median | P75 | Maks |
|---|---:|---|---:|---:|---:|---:|---:|
| plain | 15 | duration | 36.0 | 879.0 | 1149.0 | 1168.0 | 1211.0 |
| plain | 16 | duration | 30.0 | 31.0 | 31.0 | 32.0 | 32.0 |
| salted | 17 | duration | 29.0 | 942.0 | 1204.0 | 1338.0 | 1356.0 |
| salted | 18 | duration | 93.0 | 116.0 | 122.0 | 134.0 | 137.0 |
| salted | 19 | duration | 52.0 | 53.0 | 53.0 | 53.0 | 53.0 |
| salted | 20 | duration | 24.0 | 24.0 | 24.0 | 24.0 | 24.0 |
| salted | 21 | duration | 5.0 | 5.0 | 5.0 | 5.0 | 5.0 |

### Eyni DataFrame-dən iki aqreqasiya

| Shuffle | Cache | Zona, s | Ödəniş, s | Cəm, s |
|---:|---|---:|---:|---:|
| 200 | yox | 2.3720 | 1.3159 | 3.6880 |
| 200 | var | 3.1207 | 0.7720 | 3.8927 |
| 8 | yox | 1.5060 | 0.5093 | 2.0153 |
| 8 | var | 2.9606 | 0.3234 | 3.2840 |

Ən aşağı cəm 2.0153 s oldu (8 partition, cache yoxdur).
İlk əməliyyata cache-in doldurulması daxildir. İkincisi saxlanmış sütunları təkrar istifadə edir.
200 hissə kiçik qruplarda daha çox task planlaşdırma xərci yarada bilər.
AQE söndürülüb ki, Spark təyin edilmiş hissələri avtomatik birləşdirməsin.

### Data lake və mühərrik seçimi

84 gün qovluğu və 84 Parquet faylı yarandı. Xidmət faylları sayılmadı.
2026-01-01 sorğusunun planındakı `PartitionFilters: [isnotnull(day#940), (day#940 = 2026-01-01)]` filtrin qovluq seçiminə tətbiqini göstərir.

DuckDB eyni nəticəni 0.1036 s, Spark broadcast isə 2.5507 s ərzində qaytardı.
Bu Mac-da tək sorğu üçün DuckDB kifayət etdi. Spark burada paylanmış emalın
mexanizmlərini öyrənməyə imkan verdi. Müddətlər bir icradandır, sessiyanın açılması
daxil deyil. Disk keşinin və JVM isinməsinin təsiri ayrıca ayrılmayıb.

Formatted explain ilə join operatorunu və PartitionFilters sətrini ayrı görmək olur.
setJobDescription ilə adi və salt əlavə edilmiş işləri UI-da adlarına görə ayırmaq olur.

### Ölçmələrin şərhi

Adi aqreqasiyanın 16-cı mərhələsində median 31 ms, maksimum 32 ms oldu.
129-cu zonanın yüksək payına baxmayaraq, bu mərhələdə bir task digərlərini xeyli
ləngitmədi. Qismən aqreqasiya bunun mümkün izahıdır. Salting ümumi vaxtı
təxminən 28% artırdığı üçün bu sorğu üçün adi groupBy seçərdim.

8 partition ilə cache ikinci sorğunu 0,5093 saniyədən 0,3234 saniyəyə endirdi.
İlk sorğunun əlavə xərci bu qənaəti üstələdi. Bu iki sorğu üçün cache istifadə
etməmək daha sərfəli oldu. Daha çox təkrar üçün ayrıca ölçmə lazımdır.

Fiziki planlarda kompüterin müvəqqəti qovluq yolu `<project>` ilə əvəz edilib.
