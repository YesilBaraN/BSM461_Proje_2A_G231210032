# Sunum notları ve soru hazırlığı (12 dakika: 10 sunum + 2 soru)

Yönerge: her üye en az bir bölüm anlatır; **soru, o kısmı yapmayan üyeye de sorulabilir**. Üçünüz de aşağıdaki cevapları
kendi cümlelerinizle söyleyebilmelisiniz. Süre kesindir: 10. dakikada sunum kesilir.

## Bölüşüm (öneri; değiştirin)
| Dakika | Slayt | Kim | Söylenecek ana cümle |
|---|---|---|---|
| 0–2 | 1 omurga | Görkem | Olay → Kafka → Spark (akış ve toplu) → S3/Delta → MongoDB / Python grafikleri; her kutunun sürümü slaytta |
| 2–5 | 2 ve 3 karar | Baran | Watermark 540 s ve bedeli; Delta ve yarıda kesme |
| 5–7 | 4 canlı | Ertuğrul | İki komut, Spark UI'da üç sorgu |
| 7–9 | 5 kırılma | Ertuğrul | 2000 dayandı, ~5600 OOM, maks-ofset ile kurtardık |
| 9–10 | 6 bulgu | Görkem | Cuma 1,74 kat; en kalabalık mağaza m² başına en verimsiz |

## Gösterim öncesi hazırlık
1. Bilgisayarda yığın ayakta olsun: `docker compose --profile servis up -d`, `./dogrula.sh`.
2. Yedek **ekran kaydı** hazırlayın (30–60 s): akış işi + üretici + Spark UI "Structured Streaming". Teslim edilmez, not almaz; canlı gösterim aksarsa kullanılır.
3. Gösterimde `--etiket demo` kullanın (ölçüm tablolarına dokunmaz).

## Gelebilecek sorular ve dürüst cevaplar
**Watermark'ı neden 540 s seçtiniz? Kayıp sınırını aşıyorsunuz.**
Pencere ancak watermark onu geçince kesinleşir; "cevap 600 s içinde" koşulunu kesinleşmiş sonuç olarak yorumladık (60 + 540). %3,52 sayıma girmiyor, sınırın 35 katı: bunu biliyoruz.

**`update` kipinde sonuç zaten erken çıkıyor; neden 1800 s yapmadınız?** *(en zayıf nokta, hazırlıklı olun)*
Doğru: geçici cevap yeterli sayılsaydı 1800 s hem erken uyarı verir hem kayıp sınırına uyardı. Bedeli daha büyük durum ve 30 dakika boyunca değişebilen sonuç. Kesin sayı istediğimiz için seçmedik; ve bunu ölçmedik. Üretimde ilk ölçeceğimiz şey budur.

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
