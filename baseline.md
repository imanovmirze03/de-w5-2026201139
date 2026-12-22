# Həftə 5 · PySpark, skew və data lake

**Mirzə İmanov** · AzTU · M656a · 2026201139

## İlkin nəticələr

Üç ayda 5 098 476 gediş yaranıb. Təmizləmədən sonra 5 088 386 gediş qalıb.
139 zona arasında **129-cu zona 3 270 729 gedişlə 64,2783% paya** malikdir.
İkinci yerdəki 128-ci zonada 13 483 gediş var. Ən sıx zona təxminən 243 dəfə çox gediş alıb.

Bu rəqəmlər reference.py ilə eyni generatorun aylıq DataFrame-lərindən hesablanıb.
Parquet yazılması bu yoxlamada yaddaşda emalla əvəz edilib. Spark icrası hələ aparılmayıb.
run.command uğurla tamamlananda hesabatın sonuna yerli ölçmələr əlavə olunur.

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
