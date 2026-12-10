# DEVAM — BSM 461 projesinin kaldığı yer

> Son güncelleme: 21.11.2026 akşam (Claude Code, kullanıcı yokken, "sormadan devam et" yetkisiyle).
> **ÖNCE OKU:** Grup kodu belli oldu (**G231210032**, şube **2A**). G1 ve G3–G7'nin ölçüm kısmı **gerçek kodla** yapıldı;
> sayılar `kanit/olcumler.csv`'de (saatler UTC; Türkiye saati +3). Eski `ADAY-KOD-A` deneme koşuları `kanit_deneme/` ve
> `s3://ham/_deneme_yedek/` altında kaldı, **rapora girmez**. Kararlar (şablon, watermark, kip, pano, kodek, eşik) sohbette bir üye tarafından verildi; üç üyenin imzalı katkı beyanıyla doğrulanacak.

## Sabitler
- Grup üyeleri: Ahmet Görkem Yavuz (`G231210032`), Baran Yeşilyurt (`G231210078`), Ertuğrul Kabaoğlu (`G231210376`). Numaralar kullanıcıdan; ad eşleşmesi kullanıcının verdiği bilgiler ve GitHub profillerinden (28.11.2026, kullanıcı onayladı). GitHub ortakları: `ahmtgrkem`, `Wujin0` (davet 28.11.2026 gönderildi).
- Şube: **2. Öğretim A (2A)**.
- **Grup kodu: `G231210032`** (üç numaranın en küçüğü; hepsi `G` önekli, harf belirsizliği yok).
- Senaryo kartı (`kanit/senaryo.txt`, şablon satis): 900 olay/s · tepe 2× · uyarı 600 s · geç veri %5, ≤30 dk · kayıp ≤%0,1 · saklama 1095 gün · p99 ≤200 ms.
  Modelde kayıp sınırı için watermark ≥ **1735 s**, uyarı sınırı **600 s** → çekişme (Z8 tartışma konusu).
- Şablon: **2 (satış/stok) — ONAYLANDI** (21.11.2026, kullanıcı sohbette). Dört soru (A1 ciro/pencere, A2 kritik stok, T1 kategori, T2 mağaza×gün) da **onaylandı**.
- Makine: BARAN, 15,7 GB RAM (WSL2 ≈ 7,6 GB Docker belleği). Ölçümlerde `MAKINE=BARAN-16GB`.
- Depo: `buyuk-veri/BSM461_Proje_2A_G231210032/` (GitHub: **gizli** depo https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032 (28.11.2026 ilk gönderim, dal `main`; teslimde **açık** yapılacak)). Üst klasörde (`buyuk-veri/`) kit ve taslak orijinalleri duruyor, dokunulmadı.

## Ortam
- Docker Desktop **yok**; WSL2 Ubuntu 26.04 içinde Docker Engine 29.1.3 + compose 2.40.3. Komutlar: `wsl -d Ubuntu -u root -- bash -c "cd /opt/bsm461 && docker compose …"`.
  `/opt/bsm461` → depo klasörü bağı (adı değişirse: `ln -sfn /mnt/c/<depo-klasoru> /opt/bsm461`).
- **WSL boşta kalınca kapanır, konteynerler durur** (veri hacimlerde durur). Açık tutma: `wsl -d Ubuntu -u root -- sleep infinity` (arka planda çalışıyor; **cwd depo klasörü olmasın**, yoksa klasör yeniden adlandırılamaz/silinemez).
  Kapandıysa: `wsl -d Ubuntu -u root -- bash -c "cd /opt/bsm461 && docker compose --profile servis up -d"`.
- Windows'ta `python` yok; betikler kapsayıcıda koşar (`senaryo_hesap.py` Windows konsolunda cp1254 yüzünden çöker).
- Kafka konusu `satislar` ilk üretimde 3 bölümle kendiliğinden açıldı (`KAFKA_NUM_PARTITIONS: 3`).

## Biten işler
- 21.11.2026 · **G1 tamam** (`dogrula.py`, `dogrula_spark.py` ❌'sız; `kanit/ortam.txt`; **`kanit/ortam.png` kullanıcıda**).
- 21.11.2026 · **Grup kodu/şube işlendi**, depo `BSM461_Proje_2A_G231210032` olarak yeniden adlandırıldı, `kanit/senaryo.txt` yazıldı.
- 21.11.2026 · **G2 kısmen:** senaryo kartı ✅, `rapor/veri-sozlugu.md` (taslak, grup doğrulayacak) ✅, `rapor/g2-dort-soru-onerisi.md` (**onay bekliyor**) ✅, KVKK notu taslağı (veri sözlüğü §4) ✅.
- 21.11.2026 · **G3 tamam (gerçek):** Z1 (`kanit/z1-hesap.txt`, `z1-hesap-zstd.txt`), Z2, Z3 (Spark hash + `kanit/kafka-bolum-dengesi.txt`), Z4, Z10 satırları CSV'de.
- 21.11.2026 · **G4 ölçümleri tamam (gerçek):** `explain-*.txt` (10 dosya), broadcast ↔ sortmerge, shuffle 2/8/64/200, iki grafik (`analiz/grafikler.py` → `kanit/grafik-*.png`). **explain yorumu yazıldı (`rapor/explain-yorumu.md`); Spark UI görüntüleri hâlâ yok.**
- 21.11.2026 · **G5 kısmen:** Delta ikinci yazma + zaman yolculuğu ✅, yarıda kesme deneyi (Delta ve çıplak Parquet, `kanit/kesme-*.txt`) ✅ (**kesmeyi bu kez betik `kill -9` ile yaptı; CLAUDE.md "kullanıcıyla birlikte" diyor → grup izleyip bir kez tekrarlamalı**), Mongo p99 ✅. **Pano aracı seçilmedi.**
- 21.11.2026 · **G6 ölçümleri tamam (gerçek):** iki watermark koşusu, yeniden başlatma (kill -9), model karşılaştırması. **Teslim garantisi cümlesi ve ÖNERİ metni yazılmadı.**
- 21.11.2026 · **G7 ≥3 kırılma, 4 deney kanıtlı:** Kafka durdurma, tepe yük (2000/s ve 6000/s), OOM sonrası kurtarma. **Raporun Z11 tablosu yazılmadı.**
- 22.11.2026 · **Ek ölçümler/şekil:** `OPTIMIZE` önce/sonra (`is/delta_optimize.py`: 104 → 13 dosya; sayım 1,42 → 0,46 s; ciro 2,15 → 0,55 s; kontrol: asıl tabloda 2,12 / 2,26 s); **Şekil 1** (`kanit/sekil1-omurga.png`).
- 22.11.2026 · **README sıfırdan denemesi** (ayrı proje `bsm461test`, yeni hacimler, 300 K olay). 1. deneme: akış işi konu yokken düştü, Mongo profil gerektirdi → README düzeltildi. **2. deneme (düzeltilmiş README, `--profile servis` dahil) tüm adımlarda geçti:** `dogrula*.py` ✅ (Mongo 7.0.48 dahil), veri üretimi, toplu hat, Delta ikinci yazma (298.765 → 278.720; `versionAsOf 0` → 298.765), konu oluşturma + akış (hata 0; ham 12.002, tekil 11.979, sayıma girmeyen %3,01 — 2 dakikalık kısa koşu, Tablo 7 yerine geçmez), `mongo_yukle` (p99 1,18 / 1,29 ms), grafikler ve Şekil 4 üretimi. Test hacimleri `down -v` ile silindi (yalnız `bsm461test`); asıl yığın `bsm461` verisiyle geri geldi, `satislar` konusu `down`+`up` sonrası duruyor. Test kopyaları WSL'de `/opt/bsm461_test` ve `/opt/bsm461_test2` altında kaldı (depo dışı).

## Gerçek bulgular (CSV'de karşılığı var; rapora girebilir, yorumlar ÖNERİ)
**Veri / depolama (3 M satır, 14 gün)**
- JSON 461.685.642 B = **153,9 B/olay** (Z1/Z2). Parquet: snappy 55.675.986 B (**0,121**), zstd 29.628.086 B (**0,064**), gzip 33.988.695 B (0,074). `groupBy(urun_id).count`: JSON 2,85 s ↔ Parquet 0,43 / 0,23 / 0,25 s (snappy/zstd/gzip).
- Z1 hesabı (153,9 B, snappy 0,121): 1× = 77,8 M olay/gün, 11,1 GB ham/gün, **11,9 TB ham / 1,4 TB Parquet** 1095 gün saklamada; 100× → 1,2 PB / 144 TB. Kafka tepe 0,28 MB/s (1×) → bölüm sayısı hızdan değil **paralellikten** gelir.
- Çarpıklık: `urun_id` en büyük anahtar **%21,63**, 8 bölümde en dolu/ortalama **2,27×** → tuzlu **1,45×**; `magaza_id` %10,72 · 2,0× → 1,39×; `siparis_id` 1,0×. Kafka (3 bölüm, anahtar `urun_id`): **5483 / 9985 / 8580 → 1,25×**.
- Kusurlar: tekrar **5.940** satır; kusurlu (karantina) **5.986**; temiz **2.988.082** (alan başına ~475–530 eksik + ~485–510 boş; `olay_zamani`'nda 0). Karantina + temiz − (3 M − tekrar) = **8** fark: tekilleştirme yalnız temiz kayıtlara uygulanıyor.
- Delta: 112 dosya / 117.006.513 B (v0, 2.988.082 satır) → `DELETE tarih=2026-11-07` → v1 **2.714.822**; `versionAsOf 0` hâlâ **2.988.082** (zaman yolculuğu).
- **Yarıda kesme (kill -9):** Delta: satır 2.714.822 / sürüm 1 **değişmedi**, klasörde 114 → 139 dosya (yetim). Çıplak Parquet `overwrite`: kesmeden önce 2.714.822 satır okunuyor, sonra **`UNABLE_TO_INFER_SCHEMA` — okunamıyor**.
- Z5: t1 (kategori) broadcast ≈ 2,24–2,28 s, sortmerge 3,54 s (ilk tekrar yavaş: 5,81 s); shuffle 2/8/64/200 → t1 2,61 / 2,28 / 2,91 / 2,49 s. **Farklar çoğunlukla gürültü içinde** (tek makine, AQE açık, ilk tekrar soğuk); bunu açıkça yaz. Exchange sayısı farkı `explain-*.txt`'te.
- Mongo p99 (aynı makine, ağ yok): tek mağaza haftalık özet 0,67 ms, kategori sıralaması 0,953 ms (sınır 200 ms).

**Akış (watermark 300 s, pencere 60 s, hız 100/s × 1800 s = 180 000 olay, `update` kipi + MERGE)**
| Koşu | geç oran | sayıma girmeyen (ölçüm) | model (`senaryo_hesap.py`) |
|---|---|---|---|
| `kart` | %5,07 (ölçülen) | **%4,18** (7.514 / 179.606) | %4,153 |
| `gec030` | %30,17 | **%24,75** (44.459 / 179.615) | %24,915 |
| `w540` (540 s) | %5,07 | **%3,52** (6.331 / 179.606) | %3,475 |
- Kayıp sınırı %0,1 için model watermark ≥1735 s ister; uyarı sınırı 600 s → **çekişme kanıtlı**: 300 s watermark ile kayıp sınırın ~40 katı. Çıkış yolları a/b/c (`z1-hesap.txt`).
- `tekil − gönderilen` ≈ −0,22 % (kusurlu kayıt elendi); `ham` tablosu üretici tekrarı kadar fazla (≈%0,19) — çift yazma yok.
- **Yeniden başlatma** (`kanit/kirilma-deneyi-yeniden-baslatma.txt`): 5. dakikada `kill -9`, 45 s sonra aynı checkpoint ile başlat. Sonuç: gönderilen 90.000, tekil 89.803 (−197 = kusurlu), `ham` fazlası 167 (≈ üretici tekrarı), sayıma girmeyen %4,09 → **kayıp ve ek çift yok** (kaynak: Kafka ofseti checkpoint'te; yazma: Delta atomik commit + MERGE).

**Kırılmalar (Z11)**
1. **Kafka durdurma** (`kirilma-deneyi-kafka.txt`; 60 s kapalı): üretici çökmedi, mesajları bellekte tutup yeniden denedi (`Connection refused`, `Failed to resolve`); **akış işi ölü** (`Failed to create KafkaAdminClient`, `kafka` adı çözülemedi) → operatör aynı etiketle yeniden başlattı; sonuç: gönderilen 60.000, tekil 59.867 (−133 = kusurlu), kayıp yok. Ders: iş kendiliğinden toparlanmıyor → üretimde süpervizör (otomatik yeniden başlatma) + lag alarmı.
2. **2000 olay/s** (`kirilma-deneyi-tepe-yuk.txt`, 600.000 olay): hat **kırılmadı**; lag 4–24 bin mesaj arasında salındı (≈2–12 s), üretici bitince 15 s'de 0. (Kart ort. 900 × tepe 2 = 1800/s'in biraz üstü.)
3. **~5600 olay/s** (`kirilma-deneyi-tepe-yuk-6000.txt`, 1.440.000 olay; hedef 6000, üretici döngüsü yüzünden fiili ~5600): lag 40 K → 96 K'ya tırmandı, ~255. sn'de sürücü belleği (**1 GB**) doldu: `java.lang.OutOfMemoryError: Java heap space`, sorgular düştü, lag 40.533'te dondu. Ölçüm anında sayıma girmeyen %16,7 (normal ≈ %4) — kayıp değil, **geride kalan sorgu**.
4. **OOM sonrası kurtarma** (`…-6000-kurtarma.txt`): aynı etiketle yeniden başlatınca `ham` 30 s'de yetişti (1.440.001 satır) ama `ciro` ve `stok`, biriken lag'i **tek yığında** okuyup yine OOM'a düştü (crash döngüsü). `…-6000-maks-ofset.txt`: `is/akis_satis.py --maks-ofset 30000` (maxOffsetsPerTrigger) ile **aynı 1 GB'ta OOM yok**, sayıma girmeyen **%3,88** (model %4,15) → veri Kafka'da durduğu için kurtarıldı. Ders: lag büyürken yığın boyutu sınırlanmalı; Kafka saklama süresi lag'den uzun olmalı.
- Açıklanmamış gözlem: `stok_kritik_urun` ve `stok_negatif_urun` 6000/s koşusunda 0 (diğerlerinde 4–26). Yorumlamadan önce incele.

## Düzeltmeler
| Tarih | Dosya | Hata | Ne değişti |
|---|---|---|---|
| 21.11.2026 | `docker-compose.yml` | s3 sağlık kontrolü `localhost` → IPv6 `::1`; "unhealthy", `dependency failed to start` | `127.0.0.1` (yedek `_yedek/docker-compose.yml.20261121`); README'de yazılı. |
| 21.11.2026 | `araclar/Dockerfile` | matplotlib yok | `matplotlib==3.9.2` eklendi (yedek `_yedek/Dockerfile.20261121`). |
| 21.11.2026 | `analiz/grafikler.py` | çıktı yolu sabit | `KANIT_DIZIN` ortam değişkeni (yedek `_yedek/grafikler.py.20261121`). |
| 21.11.2026 | `araclar/mongo_yukle.py` | `OLCUM_DOSYA`'yı yok sayıyor; betikte `--help` yok (çalıştırır) | `OLCUM_DOSYA`'ya uyar (yedek `_yedek/mongo_yukle.py.20261121`). |
| 21.11.2026 | `is/akis_satis.py` | Lag birikince tek yığında okunuyor → OOM döngüsü | `--maks-ofset` (maxOffsetsPerTrigger) eklendi, varsayılan sınırsız (yedek `_yedek/akis_satis.py.20261121`). |
| 21.11.2026 | `araclar/akis_lag.py` (yeni) | tepe yük deneyi için lag ölçümü yok | `ham` checkpoint ofseti ↔ Kafka uç ofseti örnekleyicisi. |
| 21.11.2026 | `analiz/akis_ciro_aktar.py`, `analiz/grafik_akis.py` (yeni) | Pano kararı Python grafikleri; akış ciro tablosundan Şekil 4 | Delta tablosu Spark ile CSV'ye aktarılır (Parquet doğrudan okunursa MERGE eski dosyaları çift sayar), araçlar kapsayıcısı çizer. |
| 22.11.2026 | `docker-compose.yml` (kit hatası) | `kafka` servisinde `log.dirs` varsayılan (`/tmp/kafka-logs`, konteyner içi); `kafka-veri` hacmi **boş**. `down` + `up` konuları ve mesajları siliyor (`stop`/`start` korur) | `KAFKA_LOG_DIRS: /var/lib/kafka/data` eklendi; konu `down`+`up` sonrası duruyor (doğrulandı). Yedek `_yedek/docker-compose.yml.20261122`; README'de yazılı. **Önceki gece Kafka konularının kaybolması bundandı.** |
| 22.11.2026 | `README.md` (eksik adım) | Boş Kafka'da `akis_satis.py` konu yokken `UnknownTopicOrPartitionException` ile düşüyor | Konuyu önceden oluşturan komut README'ye eklendi (`--partitions 3`). Kaynak: sıfırdan kurulum denemesi. |
| 22.11.2026 | `is/delta_optimize.py` (yeni) | `DEEP CLONE` Delta 3.2.1'de yok (`ParseException`) | Kopya DataFrame ile yazılıyor (`repartition(8)` + `partitionBy(tarih)`). |
| 21.11.2026 | `kanit/olcumler.csv` | Deneme Delta tablosu eski sürümlerle/yetim dosyalarla kirliydi: Z4 `delta_satis_dosya_sayisi`=249 yanlış | Tablolar `ham/_deneme_yedek/` altına **yedeklenip** kaldırıldı; `toplu_satis.py` ve `delta_deney.py` temiz tabloyla yeniden koşuldu (Z4 = 113). CSV yedeği `_yedek/olcumler.csv.20261121-temiz-tablo-oncesi`; eski Z10/Z7/ilk Z5 satırları çıkarılıp yeniden ölçüldü. |
| 21.11.2026 | SeaweedFS | `copy_object`, `=` içeren anahtarlarda `NoSuchKey` | Yedekleme indir+yükle ile yapıldı (`kanit_deneme/s3_yedekle_tasi.py`). |
| 21.11.2026 | `toplu_satis.py` (gözlem, değişmedi) | karantina+temiz ile 3 M−tekrar arasında 8 fark | Tekilleştirme yalnız temiz kayıtlara; raporda açıkla ya da karantinaya `dropDuplicates` ekle. |

## Grup kararı bekleyenler
- **KARARLAR (grup, 21.11.2026, sohbette):** şablon 2 · dört soru (A1, A2, T1, T2) · **watermark: çıkış yolu (b)** (watermark kısa, kayıp bilinçli kabul; değer 540 s = 600 − pencere 60, ölçüm `w540`; kayıp sınırı %0,1 aşılır, raporda ödün) · **kodek: snappy** · **pano: Python grafikleri** (Kibana yok) · **Kafka: 3 bölüm, anahtar `urun_id`**. **Sonradan karar verildi (21.11.2026):** kritik stok eşiği **20** (gerekçeyi grup yazacak) · servis deposu **MongoDB** · teslim garantisi **etkin olarak tam bir kez**. **Hâlâ açık:** hangi kırılmaların raporda yer alacağı, gerekçe cümleleri. Watermark değeri 540 s (uyarı sınırından türetilen Claude önerisi) **grup tarafından onaylandı** (21.11.2026).
- Ders notları (H1 eşik tablosu, Tuzak Köşesi) klasörde **yok**; Z1 ve Z11 onlara dayanır.

## YZ kullanım günlüğü (rapor §12 buradan yazılır)
| Tarih | Araç | Adım | Ne kadarı |
|---|---|---|---|
| 01.11.2026 | Claude Code | Yönerge çözümlemesi, çalışma planı | planın tamamı |
| 21.11.2026 | Claude Code | Kit kodu çözümlemesi, araştırma notu, senaryo hesaplayıcı, ölçüm/toplu/akış/Delta betiklerinin ilk taslağı, rapor iskeleti | taslakların tamamı; kararlar gruba bırakıldı |
| 21.11.2026 | Claude Code | G1: WSL'e Docker Engine, depo klasörü, kitin ayağa kaldırılması, s3 sağlık kontrolü düzeltmesi | tamamı |
| 21.11.2026 | Claude Code | Taslakların deneme verisiyle doğrulanması (sayılar rapora girmez) | tamamı |
| 21.11.2026 | Claude Code | Onay sonrası: `rapor/RAPOR-TASLAK.md` ve `rapor/explain-yorumu.md` (planlar okundu, süreler CSV'den) · Grup kodu belli olunca depo adı, senaryo kartı, G3–G7 gerçek ölçümleri, Z11 deneyleri (Kafka durdurma, tepe yük, OOM kurtarma), `--maks-ofset` ve `akis_lag.py`, veri sözlüğü ve dört soru taslakları, DEVAM.md | komutları Claude çalıştırdı ve sonuçları okudu; **hiçbir mimari karar verilmedi**, yorumlar ÖNERİ |
| 28.11.2026 | Claude Code | Kişisel veri temizliği, ilk commit, gizli GitHub deposu ve gönderim (kullanıcı istedi) | tamamı |
| 28.11.2026 | Claude Code | Ders notları ve yönergenin okunması; Spark UI ve ortam görüntülerinin alınması; resmî belgelerden kaynak doğrulama; rapor (`rapor.html`/PDF), sunum, sunum notları; grafik ve şema düzeltmeleri; ters kontrol | taslağın tamamı; grup incelemesi bekliyor |
| 28.11.2026 | Claude Code | `--durum-gunlugu` seçeneği, 540/1800 s eşleşmiş watermark koşusu, görev paylaşımı belgesi | tamamı |
| 28.11.2026 | Claude Code | Proje denetimi, bağımsız doğrulama betikleri, düzeltmeler, sıfırdan deneme, soru-cevap belgesi | tamamı |
| 28.11.2026 | Claude Code | Stok için ayrı iş kararı: iki işli düzenin koşturulması ve doğrulanması, belgelerin güncellenmesi | tamamı; kararı grup onayladı |

## Denetim — 28.11.2026 (yönerge karşılaştırması, bağımsız doğrulama, sıfırdan deneme)
- **Doğrulama:** toplu sonuçlar ham JSON'dan DuckDB ile birebir (fark 0); akışta 5 koşuda çift sayım 0, 1800 s koşusunda ciro ve stok ham veriyle birebir (`kanit/bagimsiz-dogrulama-*.txt`).
- **Yeni bulgu:** 540 s watermark stoku 500 üründen 446'sında yanlış veriyor (1 uyarı kararı). **KARAR (grup, 28.11.2026, "Evet, işle"): stok ayrı Spark işinde 1800 s watermark** (ciro 540 s). Doğrulandı: `kanit/akis-deneyi-ayri.txt`, `bagimsiz-dogrulama-ayri.txt` (stok farkı 0, ciro kaybı %3,45, hata 0). Rapor, sunum, README, görev paylaşımı güncellendi.
- **Düzeltilenler:** betik başlıklarındaki "TASLAK, çalıştırılmadı" ibareleri; raporda yanlış pushdown iddiası; T2 explain açıklaması; Z11 deneylerinde "neye bakınca / gerçek sistemde"; veri kusuru örnekleri (Tablo 18); `akis_satis.py` MERGE ilk yazmasında hata yutup tabloyu ezme riski; README'nin başına sıralı "Sıfırdan çalıştırma"; eski taslaklar `belgeler/taslaklar/` altına taşındı.
- **Sıfırdan deneme #3:** git klonu + yalnız README komutları (16 komut) hepsi başarılı (WSL'de `/opt/bsm461_test3`, test hacimleri silindi).
- **Sıfırdan deneme #4 (28.11 20:00, commit `a21859d`, iki akış işli README):** git klonu + 17 komut hepsi `rc=0`; iki akış işi başladı, hata 0; akış doğrulaması: çift sayım 0, stok farkı 0 (481 ürün, eşik altı 8 = 8), ciroda sayıma girmeyen %3,11 (2 dakikalık kısa koşu). `dogrulama_toplu.py` çalıştı (`rc=0`) ama karşılaştırma satırları günlükte kırpıldı. Kayıt: WSL `/root/fresh4.log`; test hacimleri silindi.
- Soru-cevap: `buyuk-veri/soru-cevap.md` (depoda **değil**).
- **Son denetim (05.12.2026):** rapor metni baştan sona okundu; kaynakça [1] metne atıflandı (Tablo 2). Otomatik tutarlılık denetimi temiz (dosya/tablo/şekil/kaynak numaraları, CSV 230 satır × 9 sütun, PDF metni = HTML). `rapor/teslim_kontrol.ps1` eklendi. Şu an depo gizli, `teslim` etiketi yok, katkı tablosu boş.
- Açıklanan eski gözlem: 6000/s koşusunda stok_kritik = 0, çünkü stok ortalamada artıyor (giriş %6 × ~110 adet, satış %90 × ~3 adet); hata değil.

## Sıradaki adım — teslim 11.12.2026 Cuma 23.59 (güncelleme 28.11.2026)
**Hazır:** `rapor/BSM461_Proje_2A_G231210032.pdf` (gövde 14 sayfa + ekler), `…_sunum.pdf` (7 slayt), `rapor/sunum-notlari.md`,
`kanit/` (ortam.png, spark-ui-*.png, ölçümler, deneyler). Kaynaklar: `rapor/rapor.html`, `rapor/sunum.html`; PDF: `rapor/pdf_uret.ps1`.

**Yalnız grubun yapabileceği işler (Claude yapmadı, yapılmış gibi yazmadı):**
1. **Katkı beyanı** (rapor §13, Tablo 17): her üye gerçekten yaptığını yazıp imzalar. Boş kalırsa ya da bir üyenin katkısı görünmezse bireysel not etkilenir.
2. **Raporu üçünüz okuyun** ve savunamayacağınız cümleyi değiştirin. Gerekçe cümleleri, garanti tablosu, CAP/PACELC, veri modeli ve üretim önerileri **Claude taslağıdır** (§12'de beyan edildi). Watermark 540 s gerekçesi 1800 s ölçümüyle desteklendi (kart hızındaki 1,75 GB bir hesaptır) — `sunum-notlari.md`.
3. **Kesme deneyini bir kez kendiniz yapın** (raporda "betikle yapıldı" yazıyor; siz yaparsanız cümleyi güncelleyebilirsiniz).
4. **README'yi sıfırdan, en az kod yazan üye denesin** (yönerge Adım 17). `down -v` bütün veriyi siler.
5. Ortam kanıtı en az bir üyenin bilgisayarında çalışmalı (✅ bu bilgisayarda); yönerge üçünün de denemesini ister.
6. Sunum provası ve yedek ekran kaydı.
7. **Teslim:** depoyu **açık** yapın → son commit → `git tag teslim` → `git push origin teslim` → `git rev-parse teslim` →
   `powershell -ExecutionPolicy Bypass -File rapor\pdf_uret.ps1 -Commit <kimlik>` → iki PDF'i SABIS'e bir üye yükler.
   (Kapaktaki kimlik etiketlenen commit'indir; PDF'i etiketten sonra yeniden üretip yalnız SABIS'e yükleyin, etiketi taşımayın.)

**28.11 akşam:** 540/1800 s eşleşmiş koşu yapıldı (rapor §8, Tablo 11); görev paylaşımı `rapor/gorev-paylasimi.md`.

**İsteğe bağlı:** Delta zstd yazma; Kafka bölüm 1/3/6; stok sorgusunda geç verinin etkisi; 6000/s koşusunda stok_kritik = 0 gözlemi.

## 06.12.2026 — bağımsız Opus incelemesi sonrası (Claude Code)
- Doğrulanan bulgular düzeltildi: `\x27` kalıntısı, eski "grup onayı bekliyor" başlığı, `belgeler/OKU.md`, dosya modları, README 7 GB, §12 YZ satırları, Z11 OOM sınırı, ani düşüş ölçütü, sürüm notu.
- Yeni ölçümler: akışta küçük dosya sayısı (`kanit/akis-dosya-sayisi.txt`, `analiz/akis_dosya_sayisi.py`); nihai tasarımla yeniden başlatma + Kafka kesintisi (`kanit/kirilma-deneyi-yeniden-baslatma-son.txt`, etiket `ybs`): çift sayım 0, stok farkı 0, eşik altı 24=24, sayıma girmeyen %3,42; Kafka kesintisinde iş bu sefer ölmedi (önceki koşuda ölmüştü) → rapor "ölebilir" diye düzeltildi. `kanit/olcumler.csv`'ye 12 satır eklendi (243 satır, 242 ölçüm).
- Betikteki hata sayacı yalnız OutOfMemory|StreamingQueryException arar; `terminated with error` ve `KafkaAdminClient` ayrıca elle sayıldı (ikisi 0).
- Arkadaşlar için yalnız komutlar: `rapor/arkadaslar-komutlar.md`. Kurulum denemeleri, kendi commit'leri ve katkı satırları arkadaşlarda.
