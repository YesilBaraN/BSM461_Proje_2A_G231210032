# BSM 461 — Araştırma Notu (kit çözümlemesi + teknik hazırlık)

Yazıldığı gün: 21 Kasım 2026. Yazıldığı yer: Docker **olmayan** iş sunucusu.
Kaynaklar: `büyük veri.pdf` (yönerge, 27 s.), kit deposu `kit/` (commit `11d3993`, 6 Ekim 2026), Maven Central sürüm listeleri.

**Bu notun güven düzeyleri** — her iddia şu üçünden biridir:
- **[KOD]** Kit kaynak kodundan okundu. Kesin.
- **[BENZETİM]** Üreticinin saf Python kısmı burada bellekte çalıştırıldı (Kafka/S3 yok). Yön gösterir; **rapora yazılamaz**, PC'de kendi verinizde yeniden ölçülür.
- **[BİLGİ]** Spark / Kafka / Delta'nın bilinen davranışı; burada denenmedi. PC'de ilk koşuda doğrulanır.

---

## 1. Ortam ve sürümler [KOD]

| Bileşen | Sürüm / ayar | Kitteki sadeleştirme |
|---|---|---|
| Kafka | `apache/kafka:4.0.0`, KRaft (ZooKeeper yok), tek düğüm hem broker hem controller | RF=1, `min.insync.replicas` fiilen 1, yığın 512 MB, yeni konu varsayılan **3 bölüm** |
| Nesne deposu | SeaweedFS 4.48, S3 arayüzü `:8333`, kovalar `ham` · `islenmis` · `tablolar` | tek düğüm, tek kopya, anahtarlar düz metin |
| Spark | 3.5.3 (Scala 2.12, Java 17, Python 3), **local kip**, sürücü belleği **1 GB**, `shuffle.partitions = 8` | küme yok; "kapsayıcı" yalnızca `sleep infinity` bekleyen bir tezgâh |
| Delta Lake | `delta-spark_2.12:3.2.1` | — |
| Kafka bağlayıcısı | `spark-sql-kafka-0-10_2.12:3.5.3` | — |
| Elasticsearch / Kibana | 8.15.3, tek düğüm, güvenlik kapalı, yığın 768 MB | profil `arama` / `pano` |
| MongoDB | 7.0, tek düğüm | profil `servis` |
| Araçlar imajı | Python 3.12: confluent-kafka 2.6.1, boto3, pandas 2.2.3, pyarrow 18, duckdb 1.1.3 (+httpfs), elasticsearch 8.15.1, pymongo 4.10.1 | **matplotlib yok** |

Bellek: kullanıcının bilgisayarı 16 GB, kullanılabilir 12 GB → Docker'a 7 GB ayrılabilir; dört şablon da bellek açısından mümkün.
Windows: `%UserProfile%\.wslconfig` içine `[wsl2]` ve `memory=7GB`, sonra `wsl --shutdown`.

Eksik olanlar (kendiniz ekler, README'de belirtirsiniz):
- Spark'tan MongoDB'ye yazmak için: `org.mongodb.spark:mongo-spark-connector_2.12:10.4.1` (Maven'da var: 10.3.0 … 10.7.0).
- Spark'tan Elasticsearch'e yazmak için: `org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3` (Maven'da var).
- İkisi de `spark-defaults.conf` → `spark.jars.packages` satırına virgülle eklenir. Taslaklar bağlayıcı **gerektirmeyen** yolu kullanır (`araclar/mongo_yukle.py`).
- Grafik için matplotlib (bkz. `taslak/analiz/grafikler.py` başlığı).

---

## 2. Grup kodu — ÖNCE BU ÇÖZÜLMELİ

Yönerge: "grup kodu, üç üyenin öğrenci numaralarından en küçüğüdür". BSM 429 grubundaki numaralar:
`ADAY-KOD-A`, `G231210078`, `ADAY-UYE-C`.

Sorun: harf dahil sıralamada en küçük **ADAY-KOD-A**; yalnız rakamlara bakılırsa en küçük **G231210078**.
Ayrıca yönerge "grubun aynı şubede olması gerekir" diyor; B ve G önekleri farklı öğretim/şube olabilir.
BSM 461 grubunun bu üç kişi olup olmadığı da bu notu yazan tarafından bilinmiyor.

**Yapılacak:** grup üyelerini ve şubeyi netleştirin; numaralar farklı harfle başlıyorsa hocaya tek satırlık e-posta ile
hangi kodun geçerli olduğunu sorun. Yanlış kodla alınan her ölçüm çöpe gider.

Aday senaryo kartları [KOD — `grup.senaryo()` saf fonksiyon; burada çalıştırıldı, sonuç kesindir]:

| Kod | Şablon | Hız (olay/s) | Tepe | Uyarı | Geç veri | Kayıp sınırı | Saklama | Servis p99 |
|---|---|---:|---:|---:|---|---|---:|---:|
| ADAY-KOD-A | log | 80.000 | 8× | 5 s | %15, ≤2 dk | hiç | 1095 gün | 2000 ms |
| ADAY-KOD-A | **satis** | 200 | 2× | 30 s | %15, ≤10 dk | ≤%1 | 1095 gün | 200 ms |
| ADAY-KOD-A | iot | 200 | 8× | 120 s | %1, ≤10 dk | ≤%1 | 30 gün | 200 ms |
| ADAY-KOD-A | haber | 2.500 | 2× | 30 s | %15, ≤30 dk | hiç | 30 gün | 200 ms |
| G231210078 | log | 80.000 | 8× | 30 s | %5, ≤10 dk | hiç | 1095 gün | 200 ms |
| G231210078 | **satis** | 200 | 4× | 120 s | %1, ≤2 dk | ≤%1 | 30 gün | 2000 ms |
| G231210078 | iot | 200 | 2× | 600 s | %5, ≤10 dk | ≤%0,1 | 365 gün | 50 ms |
| G231210078 | haber | 600 | 2× | 600 s | %5, ≤2 dk | ≤%0,1 | 30 gün | 50 ms |

Kartın şablon seçimine etkisi:
- **log, iki kodda da 80.000 olay/s** ve "hiçbir olay kaybolmamalı". Z1 hesabı en dramatik olan bu, ama gerekçelendirmesi en zor olan da bu (B kodunda 5 s uyarı + sıfır kayıp).
- **satis + B kodu:** 30 s uyarı ile "kayıp ≤ %1" çekişiyor (bkz. §8.2); Z8'de tartışacak gerçek bir ödünleşim var. İyi malzeme.
- **satis + G kodu:** her sınır gevşek; hat kolay kurulur ama "neden böyle" kısmında yazacak daha az şey var.
- Kart kesinleşince: `python araclar/senaryo_hesap.py --grup <kod> --sablon <şablon>` (Docker gerekmez).

---

## 3. Üreticinin çözümlemesi (`araclar/uretici.py`, `araclar/grup.py`) [KOD]

### 3.1 İki kip, önemli farklar
| | Toplu (`--toplu N --gun G`) | Akış (varsayılan) |
|---|---|---|
| Hedef | `s3://ham/<şablon>/tarih=YYYY-MM-DD/parca-<8 hex>.jsonl` — **gün başına tek dosya** | Kafka konusu |
| Zaman | Geçmiş G gün (bugün hariç), saat ağırlıklı (TR saati) | şimdi |
| Geç olay | **Yok** | Var: `olay_zamani = şimdi − Düzgün(30 s, gec_en_fazla_dk)` |
| Tekrar | Aynı satır hemen ardına bir kez daha yazılır (%0,2) | Aynı mesaj aynı anahtarla iki kez üretilir (%0,2); "gönderilen" sayacına **girmez** |
| Kirli | %0,2: `olay_zamani` dışında rastgele **bir** alan ya silinir ya `null` olur | aynı |
| Yeniden çalıştırma | Eski ham veriyi **siler** (`--ekle` ile üstüne yazar) | — |
| Yan ürün | boyut tabloları `s3://ham/boyut/<şablon>/`; satışta `s3://ham/satis_baslangic_stok.csv` | — |

Sonuçları:
- `tarih=` klasörü **UTC** günüdür; "günün saati" soruları için `from_utc_timestamp(…, 'Europe/Istanbul')` gerekir. Saat desenleri TR saatine göre üretilmiştir.
- 14 gün → ham tarafta 14 JSON dosyası. Küçük dosya sorunu ham veride **yoktur**; Spark'ın yazdığı tarafta (gün × shuffle bölümü) ve akış çıktısında (her mikro-yığın) ortaya çıkar. Z4'te ölçülecek yer orası.
- Geç olayı toplu veride arayan grup bulamaz: "geç olay" kusurunun örneği **akıştan** gösterilir (`islem_zamani − olay_zamani`).
- Kirli kayıtta anahtar alanı (ör. `urun_id`) silinmişse Kafka mesajının anahtarı boş olur. confluent-kafka'nın varsayılan bölümleyicisi boş anahtarı rastgele bölüme atar [BİLGİ]; o olay için anahtar başına sıra garantisi yoktur.
- Kafka anahtarı şablona göre sabittir: log → `ip`, satis → `urun_id`, iot → `sensor_id`, haber → `kaynak`. Başka anahtar istiyorsanız üreticiyi değiştirirsiniz (yönerge izin veriyor; `uretici/` klasörüne koyup README'de yazın) ya da gerekçesiyle kabul edersiniz.

### 3.2 Şablon 2 (satış) alanları ve tuzaklar
- Alanlar: `olay_zamani, siparis_id, magaza_id (1–20), urun_id (1–500), adet, birim_fiyat, tur`.
- `tur`: satış %90 (adet 1–5), iade %4 (adet 1–5), stok girişi %6 (adet 20–200).
- `birim_fiyat` ürün başına sabit; `birim_maliyet` fiyatın %45–80'i → brüt kâr hesaplanabilir.
- 🔴 **`siparis_id` tek başına benzersiz DEĞİL.** Üretici her başlatıldığında `S000000001`'den sayar. İki akış koşusu, ya da `--ekle` ile iki toplu koşu aynı kimlikleri üretir. Tekilleştirme anahtarı `(siparis_id, olay_zamani)` olmalı. Bunu fark edip raporda yazmak Z3 idempotentlik için güçlü bir bulgudur.
- İade ve stok girişi de `siparis_id` taşır; iade bir satışa bağlanmaz (hangi satışın iadesi olduğu bilinmez).
- Satış saatleri TR 09–22 arası; gece olay yok.

### 3.3 Her şablonda veride gizli desen türleri
Yönerge: "desenleri üreticinin kodunda değil, verinizde gösterin." Aşağısı **hangi sorguyu yazacağınızı** söyler; sayıları sorgu verir. Değerler grup koduna göre değişir.
- **log:** iki yol diğerlerinden yavaş · günde bir saat, saatin ilk 10–20 dakikasında 5xx patlaması + her 10 dakikanın ilk dakikasında küçük patlama · ilk 15 IP veri merkezi ve trafiğin büyük kısmı · bot ajanları yalnız `/urun/N` tarar · `/urun/{1..500}` ve `/api/stok/{…}` yüksek kardinalite (gruplamadan önce yol şablonuna indirgenmeli).
- **satis:** ürünler Zipf dağılımlı (birkaç ürün satışın çoğu) · 2 büyük + 4 orta mağaza · haftanın günü deseni · saat deseni · ürün başına stok seyri.
- **iot:** bir grup sensör her saat 5 dakika susar · bir grup mesajlarının %20–40'ını kaybeder · ardışık 10 sensör (aynı model) günde bir saat anomali üretir · bölge sıcaklık farkı · gün içi sinüs. `sensor_id` **düzgün** dağılır: bu şablonda çarpık anahtar zayıftır.
- **haber:** 6 kaynak Zipf (anahtar `kaynak` → 3 bölümde ciddi çarpıklık) · 3–6 saatlik bloklarda iki "gündem" konusu 6 kat sık · bazı kaynakların tercih ettiği kategori · metinde ekli Türkçe sözcükler (analizör sınaması).

### 3.4 Satış şablonu için ön izleme [BENZETİM — 400.000 olay, bellekte; rapora YAZILMAZ]
| | ADAY-KOD-A | G231210078 |
|---|---|---|
| Olay başına JSON | ≈154 bayt | ≈154 bayt |
| En büyük ürünün payı | ≈%24 (ilk üç: %24 / %10 / %6) | ≈%19 (%19 / %9 / %6) |
| En büyük iki mağaza | ≈%11'er | ≈%11'er |
| Bir an bile **eksi stoğa** düşen ürün | 58 / 500 | 72 / 500 |
| Stoğu 20'nin altını gören ürün | 89 | 117 |
| En çok satan ürünün son stoğu | yüz binler (sürekli artıyor) | yüz binler |

Çıkarımlar (hepsi PC'de ölçülerek doğrulanacak):
1. **Sıcak nokta gerçek ve Kafka anahtarının tam üstünde:** `urun_id = 1` olayların yaklaşık dörtte biri. 3 bölümlü konuda bir bölüm belirgin dolu olur → Z3'ün "en dolu ÷ ortalama" ölçümü ve Z8'in konu tasarımı için hazır malzeme. `magaza_id` çok daha dengeli bir aday; ama stok sorusu **ürün başına sıra** ister. Bu çekişmeyi yazmak tam puanlık "alternatif tartışması"dır.
2. **Eksi stok:** veri, stokta olmayan ürünü satıyor. "Kritik eşik" sorusu anlamlı (onlarca ürün eşiği görüyor). Eksi stok bir veri kalitesi bulgusudur: sistem bunu reddetmeli mi, alarm mı vermeli? Z10/Z11'e girer.
3. **Çok satan ürünün stoğu sınırsız büyüyor:** her ürün aynı oranda stok girişi alıyor; üretici gerçekçi bir ikmal modeli değil. "Verinin sınırı" olarak not edilir; bulgu diye sunulmaz.
4. Z1 hesabı için ≈154 bayt ile: 200 olay/s → günde ≈2,7 GB ham (B kodu, 1095 gün → ≈2,9 TB ham). **Bu sayı benzetimdir; `olcum_bicim.py` çıktısındaki `olay_basina_json_bayt` ile değiştirin.**

---

## 4. Şablon kararı — güncel öneri

Bellek engeli kalktı, dört şablon da açık. Öneri yine **Şablon 2 (satış/stok)**; kart ve benzetim bunu güçlendirdi:
- Hız 200 olay/s: kitte gerçek hızın kendisi denenebilir (`--hiz 200`, tepe `--hiz 400` ya da `800`). Log şablonunda kart 80.000 olay/s ister; kitte ancak küçültülmüş örneği koşar.
- Sıcak anahtar, tekrar, eksi stok, `siparis_id` tuzağı: Z3, Z8, Z10, Z11 için dört somut bulgu adayı.
- Elasticsearch zorunlu değil; pano Python grafikleriyle ya da Kibana ile karşılanır (tercih).
- Öne çıkan ders H9, 23–27 Kasım haftasında işleniyor.

Taslak kodlar (`taslak/is/toplu_satis.py`, `akis_satis.py`, `akis_olc.py`, `araclar/mongo_yukle.py`, `analiz/grafikler.py`) Şablon 2 içindir.
`olcum_bicim.py`, `olcum_carpiklik.py`, `delta_deney.py`, `senaryo_hesap.py` dört şablonda da çalışır.
Grup başka şablon seçerse Şablon 2 dosyaları örnek olarak kalır; aynı kalıp yeni şablona uyarlanır.

---

## 5. Toplu hat notları (Z2, Z4, Z5, Z7, Z10)

**Şema [BİLGİ].** `spark.read.json` şema çıkarımı için veriyi bir kez fazladan okur; şemayı elle verince bu okuma kalkar. Önce/sonra süresi ölçülürse ucuz bir "ölçümlü karar" olur.

**Eksik alan ile boş değer.** Şema verilince ikisi de `null` görünür. Ayırmak için ham metin sayılır: satırda `"alan"` hiç geçmiyorsa eksik, `"alan": null` geçiyorsa boş (`toplu_satis.py` §1 böyle sayar).

**Join stratejisi (Z5'in en anlatılabilir kararı) [BİLGİ].** Boyut tabloları 20 ve 500 satır; Spark varsayılan eşikte (10 MB) bunları kendiliğinden yayınlar (BroadcastHashJoin). Karşılaştırma için `spark.sql.autoBroadcastJoinThreshold = -1` ile yayın kapatılır → SortMergeJoin ve iki ek Exchange. `toplu_satis.py --join sortmerge --yalniz-olcum` bunu yapar; iki `explain` dosyası yan yana konur. Dürüst sonuç "fark küçük" de çıkabilir (veri küçük, tek makine); o zaman bunu yazın ve nedenini açıklayın, sayıyı büyütmeyin.

**Öteki performans adayları.** `spark.sql.shuffle.partitions` (kit 8; 2 / 8 / 64 / 200 deneyin: küçük veride 200 bölüm görev yükü yüzünden yavaşlar) · AQE'nin (uyarlanır sorgu yürütme) plana etkisi (`AdaptiveSparkPlan`, `isFinalPlan`) · çarpık anahtarda tuzlu iki aşamalı toplama.

**explain okuma.** Yönergenin Adım 8 kutusu örnek veriyor. Delta okurken tarama düğümü `Scan parquet` olarak görünür; `PartitionFilters` (tarih budaması) ile `PushedFilters` (sütun istatistiğiyle blok atlama) ayrı satırlardır, ikisini ayrı açıklayın.

**Spark UI.** Yalnızca iş çalışırken `localhost:4040`'ta açıktır; iş bitince kapanır. Ekran görüntüsünü ölçüm döngüsü sırasında alın (taslak T1 ve T2'yi 3'er kez koşar, zaman kalır). İki iş aynı anda çalışırsa ikincisi kapsayıcı içinde 4041'e düşer ve dışarıdan görünmez.

**Bölümleme ve küçük dosya (Z4) [BİLGİ].** `partitionBy("tarih")` + 8 shuffle bölümü → gün başına en çok 8 dosya, 14 günde ≈112 dosya; her biri birkaç MB. Üretimdeki hedef dosya boyutu yüzlerce MB'tır. Seçenekler: yazmadan önce `repartition("tarih")` (gün başına tek dosya) ya da Delta `OPTIMIZE`. Önce/sonra dosya sayısı ve aynı sorgunun süresi ölçülür.

**Delta (Z7) [BİLGİ].** Her yazma `_delta_log/` altına numaralı bir JSON commit ekler; okuyucu yalnız commit'te adı geçen dosyaları görür. Yarıda kesilen iş commit yazamaz → dosyaları yetim kalır, tablo eski sürümde okunur. Çıplak Parquet'te `overwrite` eski dosyaları **önce siler**; kesilirse klasör boş ya da eksik kalır. Nesne deposunda atomik yeniden adlandırma olmadığı için bu fark HDFS'tekinden de serttir (Z4 ↔ Z7 bağı). Deney reçetesi: `delta_deney.py` başlığı.

**Sürücü belleği 1 GB.** 3 milyon satırda `collect()`, büyük `toPandas()` ve geniş `cache()` belleği doldurur. Sonuçları küçültüp alın. Bellek hatası bir Z11 kırılma adayıdır (belirti: `java.lang.OutOfMemoryError`, çözüm: `spark.driver.memory`, üretimde yürütücülere dağıtma).

---

## 6. Kafka komutları (PowerShell'de tek satır yazın; `\` satır devamı bash içindir)

```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 6
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic satislar --from-beginning --max-messages 20 --property print.key=true --property print.partition=true
```
- `kafka-get-offsets.sh` bölüm başına son ofseti verir → konu baştan doluyken **bölüm başına mesaj sayısı** = Kafka tarafındaki "en dolu bölüm ÷ ortalama" ölçümü (Z3, Z8). Komutun Kafka 4.0 imajındaki adını ilk kullanımda doğrulayın [BİLGİ].
- Konuyu silip yeniden oluşturunca eski checkpoint'ler geçersizleşir; akış işini **yeni `--etiket`** ile başlatın.
- Bölüm sayısı sonradan artırılabilir, azaltılamaz; artırınca anahtar → bölüm eşlemesi değişir ve anahtar başına sıra o an bozulur (Z8'de bir cümle).
- Tek düğümde RF en çok 1 olabilir. `acks=all`, tek kopyada "lider yazdı" demektir: **dayanıklılık açısından `acks=1` ile aynıdır**; fark ancak RF ≥ 3 ve `min.insync.replicas ≥ 2` ile ortaya çıkar. Yönergenin "bu ayarların sağladığı ve bedeli" sorusunun kitteki dürüst cevabı budur.
- İdempotent üretici yalnız **üreticinin kendi yeniden denemelerinden** doğan tekrarı önler. Kitin bilerek iki kez gönderdiği olaylar uygulama düzeyinde tekrardır; onları Kafka ayıklamaz.

---

## 7. Servis deposu ve pano (Z6, Z9)

- Karar erişim deseninden çıkar: "kim, hangi sorguyu, ne sıklıkla, kaç ms'de". Sınır kartta (B kodu satış: p99 ≤ 200 ms).
- MongoDB adayı için model önerisi ve p99 ölçümü: `taslak/araclar/mongo_yukle.py`. Ölçüm aynı makineden yapılır, ağ gecikmesi içermez; raporda bunu açıkça yazın.
- Alternatif tartışması için bir cümlelik karşılaştırmalar [BİLGİ]: Redis (anahtar-değer, bellek içi, en düşük gecikme; ikincil sorgu zayıf) · Cassandra (yazma ağırlıklı, bölüm anahtarıyla okuma; esnek sorgu yok) · PostgreSQL (SQL ve join; yatay ölçekleme zor) · Elasticsearch (arama + toplama; birincil depo olarak tutarlılık zayıf).
- Shard anahtarı: zaman damgası ya da artan sayaç gibi **monoton** anahtar bütün yeni yazmaları son parçaya yollar (yazma sıcak noktası). `urun_id` hash'i yazmayı dağıtır ama aralık sorgusunu bütün parçalara yayar.
- Pano (Şablon 2 ve 3): en ucuz yol Python grafikleri (akış çıktısı Delta tablosundan periyodik okunur). Kibana seçilirse sonuçlar Elasticsearch'e **de** yazılmalı; iki ek servis ve 7 GB bellek demektir. Yönerge panonun üç şeyini soruyor: ne gösteriyor, ne sıklıkla güncelleniyor, verisini nereden alıyor.

---

## 8. Akış hattı (Z8) — en riskli bölüm

### 8.1 Kitin iskeleti ne yapıyor [KOD]
`akis_iskelet.py`: `startingOffsets = latest`, watermark 2 dk, 1 dk sabit pencere, anahtar başına sayım.
`--cikti konsol` → `update` kipi, checkpoint **yok**. `--cikti s3` → `append` kipi, Parquet, checkpoint `s3a://islenmis/_checkpoint/<şablon>/`.
İskelette tekilleştirme yok: tekrar eden olaylar sayımı şişirir.
İskeletteki yorum "olayların ~%5'i 1–10 dakika geç" der; gerçek oran ve süre **kartınızdan** gelir.

### 8.2 Watermark ↔ uyarı süresi ↔ kayıp [KOD + hesap]
Geç olayın gecikmesi Düzgün(30 s, en fazla) dağılır. Sabit pencerede kayıp oranı modellenebilir; `senaryo_hesap.py` bunu hesaplar. Örnek (B kodu, satış, 60 s pencere): watermark 120 s → kayıp ≈%11,8; 300 s → ≈%7,1; kayıp ≤ %1 için watermark ≥ **533 s**. Uyarı sınırı ise 30 s.

Bu çekişmenin anahtarı çıktı kipidir [BİLGİ]:
- `append`: pencere, bitişi watermark'ın gerisinde kalınca **bir kez** yazılır. Gecikme ≈ pencere + watermark + tetik. 533 s watermark ile uyarı 9–10 dakikada çıkar.
- `update`: pencerenin o anki değeri **her tetikte** yazılır; geç olay geldikçe aynı satır güncellenir. Uyarı tetik aralığı kadar gecikir (ör. 10 s); watermark yalnızca "ne kadar geç olayı hâlâ kabul ederim" ve "durumu ne kadar bellekte tutarım" sorusunu belirler.
- Sonuç: **uzun watermark + `update` kipi + anahtara göre üzerine yazan hedef** iki sınırı birlikte karşılayabilir. Bedeli: erken çıkan sayı kesin değildir (sonradan artar) ve durum belleği büyür. `append` ile kesin sayı ayrı bir tabloya geç yazılabilir. Hangisini seçtiğinizi ve nedenini yazın; modelin öngördüğü kaybı deneyde ölçtüğünüzle aynı tabloya koyun.

### 8.3 Teslim garantisi [BİLGİ]
- Checkpoint Kafka ofsetlerini ve durum deposunu saklar → çökme sonrası aynı yığın yeniden işlenir = **en az bir kez**.
- Delta akış hedefi yığın kimliğini commit'e yazar; aynı yığın ikinci kez gelirse atlar → hedefte **tam bir kez**.
- `foreachBatch` kendi başına en az bir kezdir; içindeki yazma idempotent olmalı (anahtara göre `MERGE`).
- Kitin Parquet dosya hedefi de kendi `_spark_metadata` günlüğüyle tam bir kez sağlar; ama o klasörü Spark dışı bir araç okursa yarım dosyaları da görür.
- Uçtan uca "tam bir kez" için üreticinin bilerek gönderdiği tekrarlar da ayıklanmalı: `dropDuplicatesWithinWatermark(["siparis_id", "olay_zamani"])`.
- Checkpoint silinirse ya da `--etiket` değişirse iş `startingOffsets`'e döner: `earliest` → her şey yeniden işlenir (üzerine yazan hedefte zararsız, ekleyen hedefte çift sayım); `latest` → aradaki olaylar kaybolur.

### 8.4 🔴 PC'de ilk doğrulanacak belirsizlik
`akis_satis.py` tekilleştirme (durum tutan) + toplama (durum tutan) zincirini `update` kipinde kuruyor. Spark 3.5'in bu zinciri `update` kipinde kabul edip etmediğinden bu notu yazan **emin değil**; Spark, desteklemediği birleşimi iş başlarken açık bir `AnalysisException` ile reddeder. Reddederse sırayla denenecekler:
1. `--tekil yazarken`: tekilleştirme akıştan çıkar; `ham` tablosu `(siparis_id, olay_zamani)` ile sonradan tekilleştirilir, ciro/stok tekrarı içerir. Farkı ölçüp rapora yazın (bu da bir bulgudur).
2. Tekilleştirmeyi `foreachBatch` içine alın: yığın içi `dropDuplicates` + hedefte `(siparis_id, olay_zamani)` anahtarlı `MERGE` ile ham tablo; ciro ve stok bu tablodan kısa aralıklı toplu işle üretilir.
3. `ciro` sorgusunu `append` kipine alın (zincir `append`'te desteklenir), uyarıyı ayrı ve tekilleştirmesiz bir `update` sorgusundan verin.

### 8.5 Deney reçeteleri
**Watermark deneyi (zorunlu).** İki koşu, aynı `--hiz` ve `--sure`, farklı `--etiket`:
```
# terminal 1
docker compose exec spark spark-submit is/akis_satis.py --etiket kart --watermark-s <W> --pencere-s 60
# terminal 2
docker compose exec araclar python araclar/uretici.py --grup <kod> --sablon satis --hiz 100 --sure 900
# üretici bitince son pencere kapansın diye 2–3 tetik bekleyin, akış işini durdurun, sonra:
docker compose exec spark spark-submit is/akis_olc.py --etiket kart --gonderilen <N> --watermark-s <W> --pencere-s 60
```
İkinci koşu: `--etiket gec030` ve üreticide `--gec-orani 0.3`. Koşu süresi geç olayın en fazla gecikmesinden **uzun** olmalı (10 dk gecikme → en az 15 dk), yoksa watermark'ın attığı olay görülmez.
Tuzak: üretici durunca yeni olay gelmez, watermark ilerlemez, son pencereler kapanmaz. `update` kipinde bu sayımı etkilemez; `append` kipinde son pencereler çıktıya **hiç düşmez** ve "kayıp" gibi görünür. Ölçümde bunu ayırın.

**Yeniden başlatma deneyi (zorunlu).** Üretici çalışırken akış işini `Ctrl+C` ile durdurun, 30–60 s bekleyin, **aynı `--etiket`** ile yeniden başlatın. Sonunda `akis_olc.py`: tekil olay = üreticinin gönderdiği − kusurlu mu? Çift var mı? Sonuç teslim garantisi cümlenizin kanıtıdır.

**Kafka'yı durdurma (Z11).** `docker compose stop kafka` → üretici ve akış işinin günlüklerini kaydedin (üretici ne zaman hata veriyor, bellekte biriktiriyor mu, `start` sonrası kaybolan olay var mı). Kanıt: iki terminalin çıktısı `kanit/kirilma-deneyi-kafka.txt`.

**Tepe yük (Z11).** `--hiz` = kart hızı × tepe çarpanı (B kodu satış: 400). Spark UI → Structured Streaming sekmesinde "Input Rate" ile "Process Rate" ve yığın süresi; yığın süresi tetik aralığını aşıyorsa hat geri kalıyor demektir. Asıl kırılmayı görmek için hızı 2000–5000'e çıkarın.

---

## 9. Z0 için hazır malzeme: kitin sadeleştirmeleri ve üretim karşılığı [KOD + BİLGİ]

| Kitte | Üretimde olması gereken | Neden |
|---|---|---|
| Tek Kafka düğümü (broker + controller birlikte) | ≥3 broker, ayrı controller çoğunluğu | düğüm ölünce yazma ve okuma durur |
| RF = 1, min ISR = 1 | RF = 3, `min.insync.replicas = 2`, `acks=all` | tek disk kaybında veri gider |
| Dinleyiciler PLAINTEXT | TLS + kimlik doğrulama + ACL | herkes okur/yazar |
| Tek SeaweedFS düğümü, tek kopya | çoklu düğüm / silme kodlaması ya da bulut S3 | disk kaybı = ham veri kaybı |
| S3 anahtarı dosyada düz metin | gizli anahtar yönetimi | — |
| Spark local kip, sürücü 1 GB | küme (sürücü + yürütücüler), dinamik kaynak | tek süreç ölünce iş ölür; bellek tavanı |
| Checkpoint aynı tek düğümlü depoda | kalıcı, kopyalı depoda | checkpoint kaybı = garanti kaybı |
| ES tek shard, 0 kopya, güvenlik kapalı | ≥3 düğüm, ≥1 kopya, güvenlik açık | — |
| Tek MongoDB | replika kümesi (3), gerekiyorsa shard | — |
| Hepsi tek makinede | bileşenler ayrı makinelerde | ortak arıza noktası: bir bellek taşması hepsini götürür |

---

## 10. Hocaya / gruba sorulacaklar
1. Grup kodu: numaralar farklı harfle başlıyorsa "en küçük" hangisi? (§2)
2. Grup üyeleri aynı şubede mi; depo adındaki `<şube>` ne?
3. Hafta tarihleri (plan, 12. hafta = 7–11 Aralık varsayımıyla kuruldu) akademik takvimle uyuşuyor mu?
4. H1 "eşik tablosu" ve haftalık "Tuzak Köşesi" tabloları ders notlarındadır; bu klasörde **yok**. Z1 ve Z11 onlara dayanmak zorunda: notları klasöre koyun, Claude oradan okusun.

## 11. Bu notta doğrulanmamış olanlar (özet)
- Taslak Spark işlerinin hiçbiri çalıştırılmadı; yalnız Python sözdizimi denetlendi. `senaryo_hesap.py` çalıştırıldı.
- §3.4 sayıları benzetimdir.
- §8.4 zincirinin `update` kipinde kabulü belirsiz.
- `kafka-get-offsets.sh` adının Kafka 4.0 imajında bulunduğu denenmedi.
- Hafta tarihleri akademik takvimle teyit edilmedi.
