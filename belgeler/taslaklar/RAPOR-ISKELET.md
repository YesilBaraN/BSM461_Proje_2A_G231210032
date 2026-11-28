# BSM 461 Dönem Projesi Raporu — İSKELET

> Kural: Köşeli parantez içindeki her şey doldurulacak yerdir. Bir sayı yazmadan önce `kanit/olcumler.csv`
> içinde karşılığını bulun; yoksa önce ölçün. **Ölçmediğiniz sayıyı yazmak o bileşeni sıfırlar.**
> Her bölüm iki soruyu cevaplar: **Ne yaptık? Neden böyle yaptık?** Tam puan için bir de **alternatif neydi?**
> Sınır: 25 sayfa (ekler hariç), en az 11 punto, her şekil ve tablo numaralı ve başlıklı, her sayı birimli.

## 1. Kapak (1 s.)
- Grup kodu: [ ] · Şube: [ ] · Şablon: [ ]
- Üyeler: [ad, numara] × 3
- Depo: [https://github.com/…/BSM461_Proje_<şube>_<grupkodu>] · Teslim commit kimliği: [git rev-parse teslim]
- Senaryo kartı: [kanit/senaryo.txt içeriği aynen]

## 2. Özet (½ s.) — EN SON yazılır
- Akış soruları: A1 [ ] · A2 [ ]
- Toplu sorular: T1 [ ] · T2 [ ]
- Ne kurduk: [3 cümle]
- En önemli üç bulgu: [her biri bir sayıyla]

## 3. Mimari — Z0 (2 s.)
Şekil 1. Omurga şeması [her kutuda ürün adı + sürüm; "?" kalmayacak].

Tablo 1. Garanti tablosu

| Ok | ① Kaç kopya? (kit / üretim) | ② Sıra garantisi | ③ Ağ bölünürse |
|---|---|---|---|
| Üretici → Kafka | | | |
| Kafka → Spark akış işi | | | |
| Spark akış → Delta (S3) | | | |
| Üretici → S3 ham (toplu) | | | |
| S3 ham → Spark toplu → Delta | | | |
| Delta/Parquet → servis deposu | | | |
| Servis deposu → pano / sorgu | | | |

Tablo 2. Kitin tek bilgisayar sadeleştirmeleri ve üretim karşılığı [tek Kafka düğümü, RF=1, min ISR=1,
tek SeaweedFS düğümü, Spark local kipi ve 1 GB sürücü, güvenlik kapalı, ES tek shard 0 kopya, tek Mongo].

## 4. Ölçek ve eşik kararı — Z1 (1 s.)
- Karttan: ort. hız [ ] olay/s, tepe çarpanı [ ], saklama [ ] gün.
- Ölçüm: olay başına [ ] bayt (kaynak: `olay_basina_json_bayt`).
- Hesap: [ ] olay/s × [ ] bayt × 86.400 × [ ] gün = [ ] (ham) → Parquet oranı [ ] ile [ ].
- Ortalamaya mı tepeye mi göre planladık, neden: [ ]
- H1 eşik tablosuna göre: tek makine / dağıtık → [ ]; ilk tıkanan bileşen: [ ], neden: [ ]
- 10× ve 100×: [mimaride ne değişir]

## 5. Depolama — Z2, Z4, Z7 (3 s.)
### 5.1 Dosya biçimi (Z2)
Tablo 3. JSON ↔ Parquet (boyut, aynı sorgunun süresi; 3 tekrar ortalaması) [olcum_bicim çıktısı].
Tablo 4. Kodek karşılaştırması (snappy / zstd / gzip: boyut, yazma, okuma).
Karar: [kodek] çünkü [ölçüm]. Alternatif: [ ].
Pushdown kanıtı: `kanit/explain-*.txt` içindeki `PushedFilters` ve `ReadSchema` satırları [alıntı].
### 5.2 Nesne deposu ve dosya düzeni (Z4)
Dizin düzeni: [s3://…/tarih=…/] çünkü [ ]. Dosya sayısı [ ], ortalama [ ] MB. Küçük dosya var mı, ne yaptık: [ ].
HDFS yerine nesne deposunun bedeli: listeleme maliyeti [ ]; atomik yeniden adlandırma yok → [yarım çıktı riski → 5.3].
### 5.3 Tablo biçimi (Z7)
İki sürüm: [DESCRIBE HISTORY tablosu]. Zaman yolculuğu: sürüm [ ] → [ ] satır.
Yarıda kesme deneyi: Delta [ne oldu, satır/sürüm önce-sonra] · çıplak Parquet [ne oldu].
Tablo biçimi olmasaydı yaşanacak hata: [ ].

## 6. Bölümleme, çoğaltma, tutarlılık — Z3 (2 s.)
Tablo 5. Aday anahtarlar [farklı değer, en büyük anahtar %, en dolu bölüm ÷ ortalama, tuzlu hâli].
Seçim: [anahtar] çünkü [ ]. Sıcak nokta: [var/yok, sayı]. Çözüm ve önce/sonra: [ ]. Çözümün bedeli: [ ].
Çoğaltma: Tablo 6 [bileşen · kitte kaç kopya · üretimde kaç · neden].
Tutarlılık: ağ bölünmesinde [C/A] çünkü [ ]. PACELC: [ ].
İdempotentlik: tekrar eden olay [ ] adet; önlem alınmazsa sonuç [nasıl bozulur, sayıyla]; önlem: [ ].

## 7. Toplu hat — Z5 (3 s.)
İş akışı: ham → temizleme → join → toplulaştırma → yazma [kısa şema].
Map / shuffle / reduce: shuffle [nerede], neden kaçınılmaz: [ ].
explain() yorumu: her Exchange için bir madde [numara · neden orada]. Aşağı itilen filtre: [ ]. Join stratejisi: [ ].
Şekil 2. Spark UI — aşamalar. Şekil 3. Spark UI — görev süresi dağılımı.
Performans kararı: [ne değişti]. Önce [ ] s, sonra [ ] s (3 tekrar ortalaması, [veri boyutu], [makine]). Neden: [ ]. Alternatif: [ ].

## 8. Akış hattı — Z8 (3 s.)
Konu tasarımı: [ ] bölüm (hesap: [ ]), anahtar [ ], neden. Sıra garantisi nerede geçerli, nerede değil: [ ].
Üretici ayarları: acks=all + idempotent ne sağlar, bedeli; senaryomuz için doğru mu: [ ].
Akış işi: pencere [tür, boyut], watermark [ ] s, tetik [ ] s, çıktı kipi [ ]. Kart sınırları: uyarı [ ] s, geç veri %[ ] ≤ [ ] dk, kayıp ≤ [ ].
Hangisinden ödün verdik: [ ].
Tablo 7. Watermark deneyi [geç oran · gönderilen · gelen · tekil · sayılan · sayıma girmeyen · oran · modelin öngörüsü].
Gönderilen ile çıktı arasındaki farkın açıklaması (tekrar, kusurlu kayıt): [ ].
Yeniden başlatma deneyi: [ne yapıldı · kayıp var mı · çift sayım var mı · kanıt].
Teslim garantimiz: [en az bir kez / tam bir kez], mekanizma: [checkpoint + …]. Sınırı: [nerede bozulur].

## 9. Servis deposu ve arama / pano — Z6, Z9 (2 s.)
Tablo 8. Erişim desenleri [sorgu · sıklık · gecikme sınırı (karttan) · ölçülen p99].
Seçim: [depo] çünkü [desen]. Alternatif: [ ] neden değil.
Veri modeli: [gömme/referans, anahtar]. Shard anahtarı seçseydik: [ ]; monoton artan anahtarın riski: [ ].
Pano / arama: [ne gösteriyor · ne sıklıkla güncelleniyor · verisini nereden alıyor] Şekil 4.

## 10. Veri kalitesi ve bulgular — Z10 (2 s.)
KVKK notu: kişiyi tanımlayabilecek alan [var/yok, hangisi]; ne yaptık: [ ].
Tablo 9. Kirli veri [kusur · kaç kayıt · ne yaptık (attık/düzelttik/ayırdık) · neden].
Şekil 5. [T1 grafiği] — Bulgu: [bir cümle, sayıyla].
Şekil 6. [T2 grafiği] — Bulgu: [bir cümle, sayıyla].

## 11. Bu sistem nerede kırılır? — Z11 (en az 2 s.) · notun %20'si
Tablo 10. Kırılma noktaları (en az üç)

| Kırılma noktası | Tetikleyen | Belirtisi — neye bakınca görürsünüz | Ne yaparsınız |
|---|---|---|---|
| | | | |

Denenen kırılma(lar): her biri için **ne gördük** (hata iletisi, gecikme, eksik sonuç) · **neye bakınca gördük**
· **gerçek sistemde ne yapardık**. Kanıt: `kanit/kirilma-deneyi.*`.

## 12. Yapay zekâ kullanım beyanı — Z12 (½ s.)
| Araç | Hangi adımda | Ne kadarı |
|---|---|---|
| Claude Code | Yönerge ve kit çözümlemesi, çalışma planı, ölçüm ve iş betiklerinin ilk taslağı | [ ] |
| [ ] | [ ] | [ ] |
Kararlar ve gerekçeler grubundur: [hangi kararları kendimiz verdik, YZ önerisinden nerede ayrıldık].

## 13. Katkı beyanı (½ s.)
| Üye | Yaptığı işler | Onay |
|---|---|---|
| | | |

## Kaynakça
[Yalnız gerçekten okuduğunuz kaynaklar. Var olmayan kaynak = −10.]

## Ekler
Ek A. Ortam kanıtı (`kanit/ortam.png`) · Ek B. Veri sözlüğü · Ek C. Uzun kod parçaları · Ek D. Ek ölçümler
