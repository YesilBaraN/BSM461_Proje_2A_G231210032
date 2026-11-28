# Sunum notları ve soru hazırlığı (12 dakika: 10 sunum + 2 soru)

Yönerge: her üye en az bir bölüm anlatır; **soru, o kısmı yapmayan üyeye de sorulabilir**. Üçünüz de aşağıdaki cevapları
kendi cümlelerinizle söyleyebilmelisiniz. Süre kesindir: 10. dakikada sunum kesilir.

## Bölüşüm (öneri; değiştirin)
| Dakika | Slayt | Kim | Söylenecek ana cümle |
|---|---|---|---|
| 0–2 | 1 omurga | Görkem | Olay → Kafka → Spark (akış ve toplu) → S3/Delta → MongoDB / Python grafikleri; her kutunun sürümü slaytta |
| 2–5 | 2 ve 3 karar | Baran | Watermark 540 s ve bedeli; Delta ve yarıda kesme |
| 5–7 | 4 canlı | Ertuğrul | İki akış işi + üretici, Spark UI'da ciro işi |
| 7–9 | 5 kırılma | Ertuğrul | 2000 dayandı, ~5600 OOM, maks-ofset ile kurtardık |
| 9–10 | 6 bulgu | Görkem | Cuma 1,74 kat; en kalabalık mağaza m² başına en verimsiz |

## Gösterim öncesi hazırlık
1. Bilgisayarda yığın ayakta olsun: `docker compose --profile servis up -d`, `./dogrula.sh`.
2. Yedek **ekran kaydı** hazırlayın (30–60 s): akış işi + üretici + Spark UI "Structured Streaming". Teslim edilmez, not almaz; canlı gösterim aksarsa kullanılır.
3. Gösterimde `--etiket demo` kullanın (ölçüm tablolarına dokunmaz).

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
Hız için 1 bölüm yeterdi (0,28 MB/s). 3 bölüm paralellik payı. `urun_id` stok sırasını ürün içinde korur; sıcak nokta var (%21,63), tuzlama dengeyi 2,27×→1,45× yapar ama sırayı bozar.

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
