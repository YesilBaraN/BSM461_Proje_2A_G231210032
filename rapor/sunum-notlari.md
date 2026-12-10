# Sunum notları ve soru hazırlığı (12 dakika: 10 sunum + 2 soru)

Yönerge: her üye en az bir bölüm anlatır; **soru, o kısmı yapmayan üyeye de sorulabilir**. Üçünüz de aşağıdaki cevapları
kendi cümlelerinizle söyleyebilmelisiniz. Süre kesindir: 10. dakikada sunum kesilir.

## Bölüşüm (13 slayt: kapak, omurga, 3 / 4 / 3, kapanış)
Rapor da aynı üçlü bölünmeyi izler: **giriş** s. 1–7 (Baran), **gelişme** s. 8–14 (Görkem), **sonuç** s. 15–22 (Ertuğrul). Sunum slaytlardan yapılır; rapor anlatılmaz, soru gelince dayanak olur.
Slaytlarda konuşma ya da ipucu kutusu yok; yalnız bilgi var. Anlatım ipuçları bu dosyanın sonundaki bölümde. Soru gelirse tahtada kapanış slaytı (13) durur.

| Süre | Slayt | Kim | Konu |
|---|---|---|---|
| 0:00–0:15 | 1 kapak | Baran | Konu, grup, üyeler |
| 0:15–1:15 | 2 omurga şeması | Baran | Olay → Kafka → Spark → S3/Delta → MongoDB; sıra ve kart |
| 1:15–2:00 | 3 ölçek | Baran | 900 olay/s, 11,9 TB → 1,4 TB, tepeye göre |
| 2:00–2:45 | 4 dosya biçimi | Baran | JSON ↔ Parquet snappy/zstd; snappy bilinçli |
| 2:45–3:30 | 5 Delta | Baran | `kill -9`: Delta değişmedi, Parquet okunamadı |
| 3:30–4:15 | 6 toplu hat | Görkem | broadcast: T1 3,54 → 2,28 s |
| 4:15–5:15 | 7 watermark | Görkem | 540 s, kayıp %3,52, bedeli |
| 5:15–6:00 | 8 stok ayrı iş | Görkem | 446/500 yanlış → ayrı iş 1800 s, fark 0 |
| 6:00–7:00 | 9 canlı akış | Görkem | iki akış işi + üretici; aksarsa ekran kaydı |
| 7:00–8:00 | 10 tepe yük | Ertuğrul | 2000 dayandı, ~5600 OOM, maks-ofset |
| 8:00–9:00 | 11 kırılma noktaları | Ertuğrul | düşmesi kesin değil, süpervizör |
| 9:00–10:00 | 12 bulgu | Ertuğrul | Cuma 1,74 kat; m² başına verim |
| 10:00– | 13 kapanış | herkes | Teşekkürler, sorular; soru gelen kısmı o kişi cevaplar |
## Gösterim öncesi hazırlık
1. Bilgisayarda yığın ayakta olsun: `docker compose --profile servis up -d`, `./dogrula.sh`.
2. Yedek **ekran kaydı** hazırlayın (30–60 s): akış işi + üretici + Spark UI "Structured Streaming". Teslim edilmez, not almaz; canlı gösterim aksarsa kullanılır.
3. Gösterimde `--etiket demo` kullanın (ölçüm tablolarına dokunmaz).
4. Sıra: önce iki Spark işini başlatın, ~45–60 s bekleyin (`--baslangic latest` ise ilk olaylar kaçar), sonra üreticiyi başlatın. Ciro ve ham sorguları konsola yazmaz; sonucu göstermek için Delta tablosunu okuyan tek satırlık komutu önceden hazırlayın (README, akış demo adımı) ya da Spark UI'ı gösterin.

## Gelebilecek sorular ve dürüst cevaplar
**Watermark'ı neden 540 s seçtiniz? Kayıp sınırını aşıyorsunuz.**
Pencere ancak watermark onu geçince kesinleşir; "cevap 600 s içinde" koşulunu kesinleşmiş sonuç olarak yorumladık (60 + 540). %3,52 sayıma girmiyor, sınırın 35 katı: bunu biliyoruz.

**`update` kipinde sonuç zaten erken çıkıyor; neden 1800 s yapmadınız?** *(en çok sorulabilecek nokta)*
Ölçtük (aynı veri, iki iş aynı anda): 1800 s'de sayıma girmeyen 0, 540 s'de %3,49. Ama durum ≈ hız × 2 × watermark büyüyor:
540 s'de ~106 bin satırda (27 MB) sabit, 1800 s'de 40. dakikada 240 bin (65 MB) ve büyüyor. 900 olay/s'de **hesapla** ≈0,52 GB'a karşı
≈1,75 GB; ikincisi 1 GB sürücüye sığmaz. Ayrıca sonuç 600 s içinde kesinleşsin istiyoruz. Daha büyük kümede 1800 s yeniden düşünülür.
Dürüst sınır: 1,75 GB ölçüm değil, 100 olay/s ölçümünden orantıdır.

**zstd daha iyi çıkmış, neden snappy?**
Ek ayar ve doğrulama gerektirmediği için. Bedeli ölçülü: 1095 günde ~1,4 TB'a karşı ~0,76 TB; sorguda 0,43 s'ye karşı 0,23 s. Depolama maliyeti belirleyici olursa zstd'ye geçeriz.

**3 milyon satır için neden Spark?**
Bu veri tek makineye sığar (Hafta 1 eşik tablosu). Kartın ölçeği 1095 günde 11,9 TB ham; aynı kod kümeye taşınabilsin diye Spark.

**Neden 3 bölüm ve `urun_id`?**
Hız için 1 bölüm yeterdi (0,28 MB/s). 3 bölüm paralellik payı. `urun_id` aynı ürünün olaylarını Kafka'da aynı bölümde ve sıralı tutar (Spark'ta tekilleştirme veriyi yeniden dağıttığı için orada sıra korunmaz; stok bir toplam olduğundan buna duyarlı değil); sıcak nokta var (%21,63), tuzlama dengeyi 2,27×→1,45× yapar ama sırayı bozar.

**Tam bir kez diyorsunuz; sınırı ne?**
Ofset checkpoint'te + `MERGE`/atomik commit + tekilleştirme. Ham arşiv üretici tekrarlarını tutar; watermark'tan geç olaylar toplamlara girmez; Kafka veriyi silerse iş durur. Kanıt: `kill -9` sonrası kayıp ve ek çift yok.

**Bölünmede C mi A mı?**
Stok için C: ISR yetersizse yazmayı reddet. Normalde de gecikme pahasına tutarlılık (PC/EC). "CA seçtik" demeyin.

**Kesme deneyini nasıl yaptınız?**
Yazma sürerken `kill -9`; kesmeyi bir betik yaptı. Teslimden önce her üye bir kez kendisi denesin:
`docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim yavas-yaz --bicim delta`, başka terminalde
`docker compose exec spark pkill -9 -f delta_deney`, sonra `--adim kontrol`.

**Yapay zekâyı nerede kullandınız?** Rapor §12'deki tabloyu aynen söyleyin.

**Pano MongoDB'den mi okuyor?** Hayır. Grafikler S3'teki sonuçlardan okur; MongoDB erişim desenli sorgular için ve p99'u ölçtük.

**540 s watermark stok sonucunu nasıl etkiliyor?** *(en kritik soru)*
500 üründen 446’sında stok ham veriden hesapla farklı (toplam 35.233 adet), 1 üründe uyarı kararı yanlış; 1800 s’de fark 0.
Stok birikimli olduğu için hata kalıcıydı. **Karar ve uygulama:** stok ayrı bir işte 1800 s ile çalışıyor; ölçülen fark 0 (`kanit/akis-deneyi-ayri.txt`), ciro 540 s'de kaldı. Bedeli ikinci iş ve daha büyük durum (kart hızında hesapla ≈875 MB, sürücü 2 GB).
(`kanit/bagimsiz-dogrulama-akis.txt`)

**A1 mağaza başına mı, toplam mı?**
Mağaza başına ortalama dakikada 609 bin – 1,87 milyon TL (kanit/akis-ciro-magaza-ozet.txt). "Ani düşüş" ölçütümüz (önceki dakikaya göre %20) toplamda hiç tetiklenmedi (en büyük %7,0) ama mağaza düzeyinde 560 mağaza-dakikanın 22'sinde tetiklendi: tek mağazada gürültüden ayıramıyor. Gerçek sistemde mağaza başına eşik ya da hareketli ortalama gerekir.

**60 s + 540 s = 600 s; tetik 10 s değil mi?**
Evet: watermark yalnız tetik anlarında ilerlediği için kesinleşme en çok bir ila iki tetik aralığı (10–20 s) geç olabilir (watermark yığın sonunda hesaplanıp sonraki yığında uygulanır). Bu küçük taşmayı kabul ettik; ölçmedik.

**Stoku neden MongoDB'ye yazmadınız?**
Bilinçli kapsam sınırı: toplu özetler MongoDB'de, akış sonuçları Delta'da. Her tetikte yazmak ikinci bir idempotent hedef ister; denemedik. Üretimde foreachBatch içinde anahtarla yazılır ve 200 ms sınırı o akış için de ölçülür.

**VACUUM'u çalıştırsanız ne olur?**
Saklama süresinin (varsayılan 7 gün) altında çalıştırılırsa eski sürümler silinir, zaman yolculuğu bozulur, eski sürümü okuyan sorgu hata alabilir. Bu yüzden saklama süresini düşürmeden, yalnız yetim dosyalar için çalıştırırız. Ölçmedik.

**Kafka'daki sıra Spark'a taşınıyor mu?**
Hayır: Kafka'da bölüm içinde sıralı; Spark'ta tekilleştirme (siparis_id, olay_zamani) ile yeniden dağıtır. Stok toplam olduğu için sıraya duyarlı değil; anahtar seçimi sıraya değil yerelliğe ve ölçülen 1,25× dengeye dayanır.
**Hiç hareket görmeyen ama başlangıç stoğu düşük ürünü yakalar mı?**
Hayır: stok tablosu yalnız akıştan olay alan ürünleri içerir. Bu veride başlangıç stoğu 40–199 arası (20 altı ürün yok) ve 500 ürünün hepsi olay aldı, o yüzden etkilemedi (kanit/z8-ham-kontrol.txt). Gerçek sistemde tablo akıştan önce başlangıç stoğuyla doldurulur.

**Akışta adet > 0 filtresi ve karantina neden yok?**
Toplu iş adet > 0 arar ve karantinaya ayırır; akış yalnız eksik alan ve geçersiz türü eler. Ham veride adet ≤ 0, negatif fiyat, geçersiz tür yok (0 / 3.000.000), iki hat aynı kayıtları eledi. Üretimde kurallar ortak olur, hatalı olaylar ölü mektup konusuna gider.

**Neden iki ayrı Spark işi, tek işte iki watermark olmaz mıydı?**
Spark tek sorguda birden çok watermark'ı küresel bir ilkeyle (varsayılan en küçük) birleştirir; iki sorgunun farklı watermark'ı olması için ayrı iş en temiz yoldu. Bedeli: konu iki kez okunur (0,28 MB/s'de ihmal edilebilir). Bunu ayrıca denemedik.

## Süre uyarısı
## Süre uyarısı
Slayt 7 (watermark) en yoğun slayt: tabloda yalnız "seçilen" ve "alternatif" satırlarını söyleyin; ayrıntıyı sorulursa verin. Slayt 9 için iki Spark işini sunumdan önce başlatın, canlıda yalnız üreticiyi ~45 s çalıştırın ya da ekran kaydını oynatın.

## Kapak ve omurga (slayt 1–2) — Baran, ~1:15; bunları ezberden söyle
Slayt 1 yalnız kapaktır. Slayt 2 doldurulmuş omurga şemasıdır (yönergenin istediği şema).
1. Mağaza zinciri, 900 olay/s (tepe 2×); uyarı en geç 600 s, geç veri %5.
2. Olay → Kafka 4.0.0 (3 bölüm, anahtar `urun_id`) → Spark 3.5.3 (akış + toplu) → SeaweedFS S3 + Delta 3.2.1 / Parquet → MongoDB 7.0 ve Python grafikleri.
3. Bugün: iki karar, canlı akış, nerede kırılır, bir bulgu. Sıra: Baran 1–5, Görkem 6–9, Ertuğrul 10–12.
Soru gelirse: neden Spark? 3 M satır tek makineye sığar; kartın ölçeği (1095 günde 11,9 TB) için aynı kod kümeye taşınır. Pano MongoDB'den değil S3 sonuçlarından okur.

## Slayt başına anlatım ipuçları (slaytlarda yok; bilgiler slaytta, konuşma burada)
- **3 Ölçek (Baran):** ham 11,9 TB, Parquet 1,4 TB: dağıtık depolama gerekir. Tepeye göre planladık, çünkü ortalamaya göre kurulursa tepe saatinde uyarılar gecikir. 10× ve 100×: küme, daha çok bölüm, durum deposu. Tablo hesaptır, ölçüm değil. Soru: neden Spark? Aynı kod kartın ölçeğine taşınsın diye; bölüm başına 10 MB/s varsayımdır.
- **4 Dosya biçimi (Baran):** üç kodeki aynı veride ölçtük; sorgu süreleri sonucu yazmadan (noop) alındı. "zstd daha iyi, neden snappy?" sorusunu biz de sorduk: bedelini sayıyla biliyoruz. Pushdown kazancı sütun budamadan gelir; satır grubu atlanamadı.
- **5 Delta (Baran):** yazarken süreci öldürdük; Delta eski sürümde kaldı, çıplak Parquet açılmadı. Bedel: işlem günlüğü ve OPTIMIZE bakımı. Soru: VACUUM? Saklama süresinin altında eski sürümleri siler, ölçmedik. Kesmeyi bir betik yaptı.
- **6 Toplu hat (Görkem):** 500 satırlık ürün tablosu herkese yayınlanır, 3 M satırlık tablo karıştırılmaz. Kirli kayıt atılmaz, karantinaya ayrılır. Soru: tablo büyürse? Sortmerge + tuzlama.
- **7 Watermark (Görkem):** iki şart birbirini tutmuyor; süreyi seçtik, kaybı değil. Tabloda "seçilen" ve "alternatif" satırlarını oku. Soru: 60 + 540 = 600 ama tetik 10 s: 10–20 s taşabilir, ölçmedik.
- **8 Stok (Görkem):** 540 s'de stok ham veriden hesapla tutmadı (bağımsız doğrulama); stoğu ayrı işe taşıdık, ölçülen fark 0. Soru: tek işte iki watermark? Spark küresel bir ilkeyle birleştirir (varsayılan en küçük); ayrı iş en temiz yoldu, denemedik.
- **9 Canlı akış (Görkem):** üretici olay yazıyor, iki Spark işi okuyor. Aksarsa ekran kaydına geç. Soru: ani düşüş ölçütü toplamda hiç tetiklenmedi, mağaza bazında 22/560; tek mağazada gürültüden ayıramıyor.
- **10 Tepe yük (Ertuğrul):** kart tepesi (1.800/s) rahat; tepenin ~3 katında bellek bitti. Sorun yalnız yük değil: çökünce birikmiş lag ikinci çöküşe yol açtı, yığın sınırı kurtardı. Soru: üretimde yığın sınırı, lag alarmı, süpervizör, küme.
- **11 Diğer kırılmalar (Ertuğrul):** akış işinin kendiliğinden toparlanması garanti değil, bu yüzden süpervizör. Soru: bölünmede C mi A mı? Stok için C (ISR yetersizse yazmayı reddet), normalde de gecikme pahasına tutarlılık (PC/EC). "CA seçtik" deme.
- **12 Bulgu (Ertuğrul):** her bulgunun bir sorgusu ve bir ölçümü var; desen üreticinin kodundan değil veriden gösterildi. Soru: veri sentetik; yöntem gerçek veriye aynen uygulanır.
- **13 Kapanış (herkes):** üç kart özetten ibarettir; yeni bilgi vermeyin. "Sorularınız?" deyip bekleyin. Depo adresi slaytta yazılı.
