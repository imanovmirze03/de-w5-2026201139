# Qərar jurnalı · 2026201139

| Seçim | Alternativ | Əsaslandırma |
|---|---|---|
| Əsas sınaqlarda 8 shuffle partition | 200 | Aşağı sayda nəticə qrupları üçün 200 task planlaşdırmaq əlavə xərc yarada bilər. Hər iki seçim ayrıca ölçülür. 8 giriş fayllarının sayını təyin etmir. |
| Zonaları broadcast etmək | Sort-merge join | 139 sətri hər executor-a göndərmək mümkündür. Böyük cədvəlin zona üzrə sıralanması tələb olunmur. Müqayisədə avtomatik broadcast söndürülür və merge hint verilir. |
| Lake üçün day | district | Hədəf bir günlük sorğudur. Rayon üzrə bölgü həmin tarix üçün bütün rayon qovluqlarını oxumağı tələb edərdi. Günə görə repartition eyni günün nəticələrini bir yazıçıya yönəldir. |
| Yalnız 129-cu zonaya 16 salt | Bütün zonalara təsadüfi salt | Hash təkrarlana bilir. Digər 138 zonanın qrup sayını artırmağa ehtiyac yoxdur. 16 alt qrup 16 fiziki partition zəmanəti vermir. |
| Məbləğ üçün DECIMAL(12,2) | Double ilə cəmləmə | Generator məbləği iki onluq işarəyə yuvarlaqlaşdırır. Onluq tip cəmləmə sırasından yaranan kiçik fərqləri aradan qaldırır. |
