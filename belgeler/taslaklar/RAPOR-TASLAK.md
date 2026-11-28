# BSM 461 Dönem Projesi Raporu — TASLAK (ölçümler işlendi, kararlar onay bekliyor)

> **28.11.2026:** Bu taslağın yerini `rapor/rapor.html` ve ondan üretilen `rapor/BSM461_Proje_2A_G231210032.pdf` aldı. Buradaki `[BEKLİYOR]` notları eskidir.

> **Durum (21.11.2026, Claude):** Bu dosya `RAPOR-ISKELET.md`'nin ölçüm satırlarıyla doldurulmuş hâlidir. Her sayı `kanit/olcumler.csv`
> ya da adı geçen `kanit/…` dosyasından alındı. **`ÖNERİ (onay bekliyor):`** ile başlayan her "çünkü/karar" cümlesi grubun onayıyla
> kesinleşir ya da değiştirilir; onaysız kesin cümle yoktur. `[BEKLİYOR: …]` = grup ya da kullanıcı girdisi eksik (ders notu,
> ekran görüntüsü, üye adı…). Sayfa sınırı (≤25 s.) ve punto kontrolü PDF aşamasında yapılacak.

## 1. Kapak
- Grup kodu: **G231210032** · Şube: **2. Öğretim A (2A)** · Şablon: **2 — satış/stok** (grup onayladı)
- Üyeler: Ahmet Görkem Yavuz (G231210032) · Baran Yeşilyurt (G231210078) · Ertuğrul Kabaoğlu (G231210376)
- Depo: https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032 (şu an gizli; teslimde açık yapılacak) · Teslim commit: [BEKLİYOR: `git rev-parse teslim`]
- Senaryo kartı (`kanit/senaryo.txt`): mağaza zinciri · **900 olay/s** · tepe **2×** · uyarı **≤600 s** · geç veri **%5, ≤30 dk** ·
  kayıp **≤%0,1** · saklama **1095 gün** · servis p99 **≤200 ms**.

## 2. Özet — EN SON yazılır
- Akış: **A1** mağaza başına dakikalık ciro · **A2** ürün stoğu kritik eşiğin altına düştü mü. Toplu: **T1** kategori bazında satış/iade/kâr · **T2** mağaza × haftanın günü ciro ve m² başına ciro.
- Aday bulgular (sayılı): (1) %5 geç veride watermark 300 s ile **%4,18** olay sayıma girmiyor (model %4,153; sınır %0,1) → kart çelişkili; (2) Delta tablosu `kill -9` sonrası aynı satır/sürümde kaldı, çıplak Parquet okunamaz oldu; (3) 1 GB sürücüyle ~5600 olay/s'de `OutOfMemoryError`, `--maks-ofset 30000` ile aynı bellekte kurtarıldı.

## 3. Mimari — Z0
**Şekil 1. Omurga şeması** — `kanit/sekil1-omurga.png` (`analiz/sekil_omurga.py`; her kutuda ürün + sürüm; numaralar Tablo 1 satırları). Kutular ve sürümler (`docker-compose.yml`'den): üretici (Python 3.12, confluent-kafka 2.6.1) →
**Kafka 4.0.0** (KRaft, tek düğüm, RF=1, 3 bölüm) → **Spark 3.5.3** (local kip, 1 GB sürücü; Structured Streaming + toplu) →
**SeaweedFS 4.48** (S3 :8333; kovalar `ham`, `islenmis`, `tablolar`) üzerinde **Delta Lake 3.2.1** / Parquet → **MongoDB 7.0** (servis, profil `servis`) → Python grafikleri.

**Tablo 1. Garanti tablosu** — *tüm hücreler ÖNERİ (onay bekliyor)*; "kit" sütunu gözlenen yapılandırmadır.
| Ok | ① Kaç kopya? (kit / üretim) | ② Sıra garantisi | ③ Ağ bölünürse |
|---|---|---|---|
| Üretici → Kafka | kit 1 (RF=1) / üretim RF=3, minISR=2 | bölüm içinde sıralı (`acks=all`, idempotent); bölümler arası yok | üretici yeniden dener, bellekte biriktirir (deney: 60 s kesintide kayıp yok, `kirilma-deneyi-kafka.txt`) |
| Kafka → Spark akış | ofset checkpoint'te | bölüm içi sıra | iş **kendiliğinden toparlanmıyor** (deney: `KafkaAdminClient` hatasıyla öldü); elle/süpervizörle yeniden başlatma |
| Spark akış → Delta | tek S3 düğümü / üretimde çoğaltmalı nesne deposu | yığın başına atomik commit | `ham`: eklemeli; `ciro`, `stok`: `MERGE` (idempotent) |
| Üretici → S3 ham (toplu) | 1 / çoğaltmalı | — | — |
| S3 ham → Spark toplu → Delta | 1 / çoğaltmalı | — | yarım yazma: Delta güvenli, çıplak Parquet bozulur (Z7) |
| Delta/Parquet → Mongo | 1 / replika kümesi | — | — |
| Mongo → pano | — | — | — |

**Tablo 2. Kit sadeleştirmeleri ve üretim karşılığı:** tek Kafka düğümü/RF=1/minISR=1; tek SeaweedFS düğümü; Spark local kip ve 1 GB sürücü **Gözlem (kit hatası, düzeltildi):** kitte Kafka verisi konteyner içi `/tmp/kafka-logs`a yazılıyor, `kafka-veri` hacmi boş kalıyordu; `docker compose down` + `up` konuları siliyordu. `KAFKA_LOG_DIRS=/var/lib/kafka/data` ile düzeltildi ve doğrulandı (README, `DEVAM.md` Düzeltmeler). Z11 Kafka durdurma deneyi `stop`/`start` ile yapıldı (veri korunuyor).
(gerçek kırılma: Z11); güvenlik kapalı; tek MongoDB. Kitten farklı yaptığımız değişiklikler README'de (s3 sağlık kontrolü, matplotlib, `--maks-ofset`).

## 4. Ölçek ve eşik kararı — Z1
- Karttan: ort. **900 olay/s**, tepe **2×** (1.800 olay/s), saklama **1095 gün**.
- Ölçüm: **153,9 bayt/olay** (JSON; 461.685.642 B ÷ 3.000.000 satır; `olay_basina_json_bayt`).
- Hesap (`kanit/z1-hesap.txt`, ikili birimle): 900 × 153,9 × 86.400 ≈ **11,1 GB/gün** ham → **11,9 TB** / 1095 gün; Parquet snappy oranı 0,121 ile **1,4 TB**
  (zstd 0,064 ile `z1-hesap-zstd.txt`). 10×: 111,5 GB/gün, 119,2 TB; 100×: 1,1 TB/gün, 1,2 PB (Parquet 144,2 TB).
- Kafka tepe akış (hesap): 1× 0,28 MB/s, 100× 27,7 MB/s; 10 MB/s/bölüm varsayımıyla 100×'ta ≥3 bölüm. **Bölüm sayısı hızdan değil paralellikten gelir** (ÖNERİ).
- Ortalamaya mı tepeye mi planladık: ÖNERİ (onay bekliyor): **tepeye** — 6000 olay/s deneyi tepenin ~3 katında bile kırıldığını gösterdi (Z11).
- H1 eşik tablosuna göre tek makine/dağıtık: [BEKLİYOR: ders notu]. İlk tıkanan bileşen (ölçülen): **Spark sürücü belleği** (1 GB) ~5600 olay/s'de.

## 5. Depolama — Z2, Z4, Z7
### 5.1 Dosya biçimi (Z2) — 3.000.000 satır, `BARAN-16GB`
**Tablo 3/4.** JSON ↔ Parquet ↔ kodek:
| Biçim | Boyut (B) | Oran (÷JSON) | Yazma (s) | `groupBy(urun_id).count` (s, 3 tekrar ort.) |
|---|---:|---:|---:|---:|
| JSON | 461.685.642 | 1,000 | — | 2,85 |
| Parquet snappy | 55.675.986 | 0,121 | 5,37 | 0,43 |
| Parquet zstd | 29.628.086 | 0,064 | 3,34 | 0,23 |
| Parquet gzip | 33.988.695 | 0,074 | 4,01 | 0,25 |
**KARAR (grup, 21.11.2026): snappy** (Spark/Delta varsayılanı, ek ayar yok). Ölçüm: zstd daha küçük (oran 0,064 ↔ 0,121) ve sorgusu daha hızlı (0,23 s ↔ 0,43 s); snappy ile 1095 gün saklamada ~1,4 TB (zstd ile ~0,76 TB) gerekir, grup bu depolama farkını kabul etti. Alternatif: zstd (Delta kodek ayarı gerekir); gzip bu veride zstd'den hem büyük hem yavaş.
Not: yazma süresi tek koşu (tekrar=1), sıralama sağlam bir sonuç sayılmamalı; sorgu süreleri 3 tekrar ortalaması.
Pushdown kanıtı: `kanit/explain-t1-broadcast-sp8.txt` → `PushedFilters: [In(tur,[iade,satis]), IsNotNull(urun_id)]`, `ReadSchema: struct<urun_id,adet,birim_fiyat,tur,tutar>` (bkz. `rapor/explain-yorumu.md`).
### 5.2 Nesne deposu ve dosya düzeni (Z4)
Dizin: `s3://ham/satis/tarih=YYYY-MM-DD/…jsonl` (14 dosya, ort. ≈33 MB) ve Delta `s3://tablolar/satis/tarih=…/` (112 veri dosyası; `_delta_log` dahil **113 dosya, 117.114.742 B, ort. 1,04 MB**).
Küçük dosya: Delta'da 14 gün × 8 bölüm ≈ 112 dosya, ~1 MB (**küçük dosya sorunu var**). **`OPTIMIZE` önce/sonra** (`is/delta_optimize.py`, asıl tablonun kopyasında, 3 M satır, 3 tekrar ort., `kanit/olcumler.csv` Z4/Z5): dosya sayısı **104 → 13**, ortalama dosya **1,08 MB → 8,07 MB**; `groupBy(urun_id).count` **1,42 s → 0,46 s**, mağaza × gün ciro **2,15 s → 0,55 s**; OPTIMIZE'ın kendisi 7,13 s. Kontrol: aynı iki sorgu asıl (optimize edilmemiş, 104 dosya) tabloda 2,12 s ve 2,26 s → fark ısınma etkisi değil. Sınırlar: tek makine, yerel mod, veri küçük; `OPTIMIZE` yeni dosyalar yazar, eski dosyalar `VACUUM` olana kadar durur (depolama geçici artar). ÖNERİ (onay bekliyor): yazma sonrası dönemsel `OPTIMIZE`. Parquet kopyasında 14 veri dosyası (snappy ort. 3,71 MB).
Atomik yeniden adlandırma yok → yarım çıktı riski → 5.3.
### 5.3 Tablo biçimi (Z7) — `kanit/kesme-delta.txt`, `kesme-parquet.txt`
- (Kanıt: `kanit/delta-gecmis.txt`.) İki sürüm: v0 = WRITE 2.988.082 satır (112 dosya, 117.006.513 B); v1 = `DELETE tarih=2026-11-07` → **2.714.822** satır. Zaman yolculuğu `versionAsOf 0` → **2.988.082** satır.
- **Yarıda kesme (`kill -9`, yazma sürerken):** Delta: satır **2.714.822**, sürüm **1** — değişmedi; klasördeki dosya 114 → 139 (yetim, okunmuyor, `VACUUM` ile temizlenir). Çıplak Parquet `overwrite`: kesmeden önce 2.714.822 satır okunuyor; kesmeden sonra **`UNABLE_TO_INFER_SCHEMA`** — tablo okunamıyor.
- Tablo biçimi olmasaydı: yarım yazılmış klasör tüm okuyucuları bozar; elle temizleme gerekir. [Kesme deneyi betikle yapıldı; grup izleyip tekrarlayacak: BEKLİYOR.]

## 6. Bölümleme, çoğaltma, tutarlılık — Z3
**Tablo 5.** Aday anahtarlar (3 M satır, 8 bölüm; Spark hash):
| Anahtar | Farklı değer | En büyük anahtar payı | En dolu ÷ ortalama | Tuzlu (0..7) |
|---|---:|---:|---:|---:|
| `urun_id` | 500 | %21,63 | 2,27× | 1,45× |
| `magaza_id` | 20 | %10,72 | 2,00× | 1,39× |
| `siparis_id` | 2.993.058 | ~%0 | 1,00× | 1,00× |
Kafka, 3 bölüm, anahtar `urun_id`, 24.000 olay: **5483 / 9985 / 8580** (toplam 24.048 = 24.000 + 48 üretici tekrarı) → en dolu ÷ ortalama **1,25×** (`kanit/kafka-bolum-dengesi.txt`).
**KARAR (grup, 21.11.2026): 3 bölüm, anahtar `urun_id`** (stok sorgusu ürün bazlı; ürün içi sıra korunur). Sıcak nokta **var** (ürün 1 = 648.791 olay, %21,63); tuzlama dengeyi 2,27× → 1,45× iyileştirir ama aynı ürünün olayları artık bölümler arası sıralı değildir (bedel; uygulanmadı). Alternatifler: `magaza_id` anahtarı, 6 bölüm. Çoğaltma, C/A, PACELC: [BEKLİYOR: ders notu].
İdempotentlik: toplu veride **5.940** tekrar satır; akışta ham tabloda üretici tekrarı kadar (≈%0,19) fazla kayıt var, `ciro`/`stok` bunları `(siparis_id, olay_zamani)` ile ayıklıyor. `siparis_id` tek başına anahtar değil (üretici her başlatmada `S000000001`'den sayıyor).

## 7. Toplu hat — Z5
İş akışı: ham JSONL → kalite sayımı → karantina / temiz → boyut tablolarıyla join → T1, T2 → Delta + Parquet. **Map/shuffle/reduce, `explain()` yorumu, join stratejisi:** `rapor/explain-yorumu.md` (bu bölüme aynen taşınacak).
Performans (3 tekrar ort., 3 M satır, `BARAN-16GB`): T1 broadcast **2,24–2,28 s** ↔ sortmerge **3,54 s** (ilk tekrar 5,81 s, soğuk); T2 **1,79–1,81 s** ↔ **2,10 s**. Shuffle bölüm sayısı 2/8/64/200 → T1 2,61/2,28/2,91/2,49 s: **fark gürültü düzeyinde**.
ÖNERİ (onay bekliyor): broadcast join (boyut tabloları 500 ve 20 satır). Alternatif ve sınırı: sortmerge — boyut tablosu büyürse, çarpık `urun_id` ile tuzlama gerekir.
Şekil 2–3 (Spark UI): [BEKLİYOR: kullanıcı ekran görüntüsü].

## 8. Akış hattı — Z8
- **Kritik stok eşiği: KARAR (grup, 21.11.2026) 20 adet**; gerekçe [BEKLİYOR: grup yazacak]. Konu `satislar`, **3 bölüm**, anahtar `urun_id`; ham, ciro (mağaza × 60 s pencere), stok sorguları; tetik 10 s; çıktı kipi `update` + `foreachBatch` MERGE; watermark deneyde **300 s**.
- Üretici: `acks=all` + idempotent (bölüm içi sıra, yeniden denemede tekrar yok; bedel: gecikme/üretim hızı).
- Kart sınırları: uyarı ≤600 s, geç veri %5 ≤30 dk, kayıp ≤%0,1. **Çelişki:** modelde kayıp ≤%0,1 için watermark **≥1735 s**, uyarı 600 s. **KARAR (grup, 21.11.2026): çıkış yolu (b) — watermark kısa tutulur, kayıp bilinçli kabul edilir.** Watermark değeri: pencere 60 s + watermark ≤ 600 s uyarı sınırı → **540 s** (grup onayladı; modelde kayıp %3,475; **ölçülen %3,52**, Tablo 7 `w540`). Kayıp sınırı (%0,1) **aşılıyor**; raporda ödün olarak yazılır: uyarı süresi kayıp sınırına tercih edildi. Reddedilen alternatifler: (a) erken uyarı + 1800 s watermark, (c) ham olaydan penceresiz uyarı.

**Tablo 7. Watermark deneyi** (pencere 60 s, watermark 300 s; `w540` satırında 540 s; üretici 100 olay/s × 1800 s; `kanit/akis-deneyi-*.txt`):
| Koşu | Geç oran (ölçülen) | Gönderilen | Gelen (ham) | Tekil | Sayılan | Sayıma girmeyen | Oran | Model |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `kart` | %5,07 | 180.000 | 179.948 | 179.606 | 172.092 | 7.514 | **%4,18** | %4,153 |
| `gec030` | %30,17 | 180.000 | 179.991 | 179.615 | 135.156 | 44.459 | **%24,75** | %24,915 |
| `w540` (watermark 540 s) | %5,07 | 180.000 | 179.948 | 179.606 | 173.275 | 6.331 | **%3,52** | %3,475 |
Fark açıklaması: Tekil − gönderilen = −394 (`kart`) / −385 (`gec030`) ≈ −%0,22 → eksik alanlı kayıtlar karantinaya ayrıldı; gelen − tekil = 342 / 376 = üretici tekrarı (≈%0,19).
**Yeniden başlatma** (`kirilma-deneyi-yeniden-baslatma.txt`): 5. dakikada `kill -9`, 45 s sonra aynı checkpoint ile yeniden başlatma. Gönderilen 90.000, tekil 89.803 (−197 = kusurlu), gelen − tekil = 167 (≈ üretici tekrarı), sayıma girmeyen %4,09 → **kayıp yok, ek çift yok**.
Teslim garantisi: **KARAR (grup, 21.11.2026): etkin olarak tam bir kez** (Kafka ofseti checkpoint'te = en az bir kez; `MERGE` ve Delta atomik commit = idempotent). Sınırı: Kafka saklama süresi lag'den kısaysa (`failOnDataLoss=true`) iş durur; kayıp sessiz değil.

## 9. Servis deposu ve pano — Z6, Z9
**Tablo 8.** Erişim desenleri (MongoDB 7.0, 1000 tekrar, aynı makineden — ağ yok, üretimi temsil etmez):
| Sorgu | Karttan sınır | p50 | **p99** |
|---|---|---:|---:|
| Tek mağazanın haftalık özeti | p99 ≤200 ms | 0,285 ms | **0,67 ms** |
| Kategori sıralaması (ciroya göre) | p99 ≤200 ms | 0,324 ms | **0,953 ms** |
**KARAR (grup, 21.11.2026): pano = Python grafikleri** (`analiz/grafikler.py`; Kibana reddedildi: ek servis ve bellek). **KARAR (grup, 21.11.2026): servis deposu MongoDB**, veri modeli `magaza_ozet`/`kategori_ozet` (belge başına bir mağaza/kategori). Alternatifler [BEKLİYOR: grup tartışması]. **Şekil 4** `kanit/grafik-akis-ciro-w540.png` (A1, akış ciro tablosundan, `analiz/akis_ciro_aktar.py` + `grafik_akis.py`). Bulgu (`kanit/akis-ciro-w540-ozet.txt`): kararlı dönemde (20:03–20:31 UTC, 29 pencere) dakikalık ciro ortalama **17.500.065 TL**; mağaza 1 ve 6 birlikte cironun **%21,2**'si (mağaza_id'nin olay payıyla uyumlu). [BEKLİYOR: grup bulgu cümlesini onaylayacak]

## 10. Veri kalitesi ve bulgular — Z10
KVKK: kişi tanımlayan alan **yok** (veri sözlüğü §4). **Tablo 9. Kirli veri** (3 M satır; `kanit/olcumler.csv` Z10): tekrar **5.940** (ayıklandı); eksik alan alan başına ~475–530 ve boş değer ~485–510, `olay_zamani`'nda 0 → toplam **5.986** satır karantinaya **ayrıldı** (atılmadı); temiz **2.988.082**.
Fark: karantina + temiz − (3 M − tekrar) = 8 (karantinadaki kusurlu satırlarda tekrar ayıklanmıyor).
Şekil 5/6: `kanit/grafik-t1-kategori.png`, `kanit/grafik-t2-magaza-gun.png`. Bulgu (grafiklerden, sayıyla): en yoğun gün Cuma (hafta içi ortalamasının 1,74 katı); ilk iki mağaza toplam cironun %21,4'ü. [BEKLİYOR: grup bulgu cümlelerini onaylayacak]
Akış veri kalitesi: stok hesabında **negatif stoklu ürün** var (koşuya göre 0–17 ürün: 11 / 15 / 17 / 8 / 4 / 0) — iade/giriş sırası ya da geç olay kaynaklı olabilir; [BEKLİYOR: yorum].

## 11. Bu sistem nerede kırılır? — Z11
**Tablo 10.**
| Kırılma noktası | Tetikleyen | Belirtisi — neye bakınca görürsünüz | Ne yaparsınız (ÖNERİ) |
|---|---|---|---|
| **Spark sürücü belleği** (denendi) | ~5600 olay/s, lag birikimi | günlükte `java.lang.OutOfMemoryError: Java heap space`; lag 40 K→96 K mesaja tırmandı, 40.533'te dondu | sürücü/yürütücü belleği, `maxOffsetsPerTrigger`, ölçeklenebilir küme |
| **Kafka kesintisi** (denendi) | `docker compose stop kafka` 60 s | üretici: `Connection refused`, `Failed to resolve`; Spark: `Failed to create KafkaAdminClient` ve sorgu ölü | süpervizör ile otomatik yeniden başlatma, lag alarmı; üretici tamponu/zaman aşımı ayarı |
| **Birikmiş lag → tek dev yığın** (denendi) | OOM sonrası yeniden başlatma | `ciro`/`stok` yine OOM (crash döngüsü); `ham` yetişti | `--maks-ofset 30000` ile aynı bellekte OOM yok, sayıma girmeyen %3,88 |
| **Watermark ↔ kayıp çekişmesi** (denendi) | geç veri %5/%30 | sayıma girmeyen %4,18 / %24,75 | watermark artır (uyarı gecikir) ya da `update` + geç düzeltme |
| Tek Kafka düğümü / RF=1 | düğüm kaybı | konu kullanılamaz [denenmedi] | RF=3, minISR=2 |
| Küçük dosya (denendi) | çok bölümlü yazma (104 aktif dosya ≈1 MB) | sorgu süresi: sayım 1,42 s, ciro 2,15 s (`OPTIMIZE` sonrası 0,46 s / 0,55 s) | `OPTIMIZE` / birleştirme, yazarken bölüm sayısını azalt |
Kanıt: `kanit/kirilma-deneyi-*.txt`. 2000 olay/s'de (600.000 olay) hat **kırılmadı**: lag 4–24 K arasında salındı, üretici bitince 15 s'de 0'a indi.

## 12. Yapay zekâ kullanım beyanı — Z12
Kaynak: `DEVAM.md` → "YZ kullanım günlüğü". Claude Code: yönerge/kit çözümlemesi, çalışma planı, betiklerin yazımı, ölçümlerin çalıştırılması ve okunması, taslak belgeler; **mimari kararlar grubundur** (ÖNERİ etiketli yerler grup onayı bekliyor; şablon ve dört soru grup tarafından onaylandı). [BEKLİYOR: grubun YZ önerisinden ayrıldığı yerler]

## 13. Katkı beyanı
[BEKLİYOR: üyelerin yaptığı işler ve onayları]

## Kaynakça
[BEKLİYOR: yalnız gerçekten okunan kaynaklar; ders notları, Spark/Delta/Kafka belgeleri açılıp okunduysa buraya]

## Ekler
Ek A. `kanit/ortam.png` [BEKLİYOR: ekran görüntüsü] · Ek B. `rapor/veri-sozlugu.md` · Ek C. `rapor/explain-yorumu.md` · Ek D. `kanit/olcumler.csv`
