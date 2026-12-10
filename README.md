# BSM 461 Dönem Projesi — Gerçek zamanlı satış ve stok takibi (grup G231210032, 2A)

Üretici → Apache Kafka → Spark (akış ve toplu) → S3 uyumlu depoda Delta Lake / Parquet → MongoDB → Python grafikleri.
Rapor ve sunum PDF'leri SABIS'e yüklenir, depoda tutulmaz (teslim commit kimliğini kapakta taşıyan PDF kendi commit'ine giremez). Kaynakları: `rapor/rapor.html` ve `rapor/sunum.html`; PDF üretimi: `rapor/pdf_uret.ps1` · Ölçümler: `kanit/`

## Sıfırdan çalıştırma

**Gereken:** Docker Desktop (ya da Docker Engine + Compose), Docker'a en az 5 GB bellek (öneri 7 GB; akış adımı için 7 GB gerekir), 20 GB boş disk,
ilk kurulumda internet. Python kurmanız gerekmez. Komutlar depo klasöründe, sırayla çalıştırılır (PowerShell ya da bash).
İlk `spark-submit` Maven kütüphanelerini indirir (denememizde ~8 dakika).
Docker Desktop'sız Windows (WSL içinde Docker Engine) için komutları WSL kabuğunda çalıştırın.

`MAKINE=benim-pc` ölçümün alındığı bilgisayarın adıdır. Bu komutlar `kanit/` altındaki ölçüm ve grafik dosyalarını
günceller; rapordaki özgün ölçümleri korumak için işiniz bitince `git checkout -- kanit/` yazın.

<!-- SIFIRDAN:BASLA -->
**1. Ortamı kaldır ve doğrula** (çıktıda ❌ olmamalı)
```bash
docker compose --profile servis up -d --build
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

**2. Toplu veri üret** (3 milyon olay, 14 gün; aynı grup kodu aynı veriyi üretir)
```bash
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --toplu 3000000 --gun 14
```

**3. Depolama ölçümleri** (Z2, Z3, Z4)
```bash
docker compose exec -e MAKINE=benim-pc spark spark-submit is/olcum_bicim.py --sablon satis
docker compose exec -e MAKINE=benim-pc spark spark-submit is/olcum_carpiklik.py --sablon satis --adaylar urun_id magaza_id siparis_id
```

**4. Toplu hat, tablo biçimi, servis deposu ve grafikler** (Z5, Z7, Z6, Z9, Z10) — bu sırayla
```bash
docker compose exec -e MAKINE=benim-pc spark spark-submit is/toplu_satis.py --join broadcast
docker compose exec -e MAKINE=benim-pc spark spark-submit is/delta_deney.py --sablon satis --adim ikinci-yazma
docker compose exec -e MAKINE=benim-pc araclar python araclar/mongo_yukle.py
docker compose exec araclar python analiz/grafikler.py
docker compose exec araclar python analiz/dogrulama_toplu.py
```

**5. Akış hattı** (Z8). Önce konu oluşturulur; boş Kafka'da konu yokken akış işi başlamaz.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3 --replication-factor 1
```
Akış **iki ayrı iş** olarak çalışır (aynı etiket, ayrı checkpoint): `ham` + `ciro` watermark 540 s ile (uyarı süresi), `stok`
watermark 1800 s ile (stok birikimli olduğu için geç olay atılmamalı; 1800 s kartın en büyük gecikmesidir).

**Birinci terminal** — ham ve ciro (açık kalır; Spark UI: http://localhost:4040):
```bash
docker compose exec spark spark-submit is/akis_satis.py --etiket demo --sorgular ham ciro --watermark-s 540 --pencere-s 60 --baslangic latest
```
**İkinci terminal** — stok (sürücü belleği 2 GB; kart hızında durum büyür):
```bash
docker compose exec spark spark-submit --driver-memory 2g --conf spark.ui.enabled=false is/akis_satis.py --etiket demo --sorgular stok --watermark-s 1800 --baslangic latest
```
**Üçüncü terminal** — iki iş başladıktan ~60 sn sonra üretici:
```bash
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 120
```
Üretici bitince ~60 sn bekleyin, akış terminallerinde `Ctrl+C` yapın (işler sürüyorsa: `docker compose exec spark pkill -f akis_satis`), sonra sayın ve doğrulayın:
```bash
docker compose exec -e MAKINE=benim-pc spark spark-submit is/akis_olc.py --etiket demo --gonderilen 12000 --watermark-s 540 --pencere-s 60
docker compose exec spark spark-submit analiz/dogrulama_akis.py --etiketler demo
```
<!-- SIFIRDAN:BITIR -->

Not: `--etiket demo` daha önce kullanıldıysa yeni bir etiket verin (checkpoint eski koşudan devam eder).
Deney komutları (watermark, yeniden başlatma, kırılma, `OPTIMIZE`) aşağıdaki “Bu grubun deneyleri” bölümündedir.
Durdurma: `docker compose --profile servis down` (veri kalır). `down -v` **bütün veriyi siler**.

---

_Aşağısı dersin başlangıç kitinin özgün README'si ve grubun eklediği notlardır._

# BSM 461 Dönem Projesi — Başlangıç Kiti

Bu kit, dönem projesinde kullanacağınız bütün altyapıyı **tek komutla** bilgisayarınızda ayağa kaldırır:
olay günlüğü (Kafka), nesne deposu (S3), toplu ve akış işleme (Spark), arama (Elasticsearch), pano (Kibana)
ve servis deposu örneği (MongoDB).
Ayrıca dört proje şablonu için **sahte veri üreten** bir üretici ve **doldurmanız gereken iskelet işler** içerir.

> ⚠️ **Kit projenin iskeleti değil, zeminidir.** "Ortam kurulamadı" mazeretini ortadan kaldırmak için verilir.
> Mimari kararlar, bileşen seçimi, bölümleme, garanti tasarımı ve analiz **sizindir** ve notlanan da odur.

---

## 1. Gereksinimler

| | En az | Önerilen |
|---|---|---|
| Bellek (RAM) | 8 GB (yalnızca çekirdek kit) | 16 GB |
| Docker'a ayrılan bellek | **5 GB** (çekirdek kit) | **7 GB** (Elasticsearch, Kibana ve MongoDB ile) |
| Boş disk | 10 GB | 20 GB |
| Yazılım | Docker Desktop (Windows / macOS) ya da Docker Engine + Compose (Linux) | — |
| İnternet | İlk kurulumda imajlar (~3 GB) ve Spark kütüphaneleri (~300 MB) indirilir | — |

**Docker'a ayrılan bellek** Docker Desktop → *Settings* → *Resources* → *Memory* bölümünden ayarlanır.
Windows'ta (WSL 2) bu ayar yoktur; WSL varsayılan olarak bilgisayar belleğinin yarısını kullanır — 8 GB'lık bir
bilgisayarda 4 GB yetmez. `%UserProfile%\.wslconfig` dosyasına şunu yazıp `wsl --shutdown` ile yeniden başlatın:

```ini
[wsl2]
memory=5GB
```

**Ölçülen bellek kullanımı** (aynı anda, tepe değer; Apple M4, 2026-10-05):

| Durum | Kafka | S3 | Spark | Elasticsearch | Kibana | MongoDB | **Toplam** |
|---|---|---|---|---|---|---|---|
| Çekirdek, boşta | 0,5 GB | 0,1 GB | — | | | | **0,7 GB** |
| Çekirdek, yük altında ¹ | 0,6 GB | 0,4 GB | 2,6 GB | | | | **3,5 GB** |
| Hepsi açık, boşta | 0,6 GB | 0,2 GB | — | 1,3 GB | 1,0 GB | 0,2 GB | **3,3 GB** |
| Hepsi açık, yük altında ² | 0,6 GB | 0,4 GB | 2,3 GB | 1,3 GB | 0,9 GB | 0,2 GB | **5,3 GB** |

¹ Üretici saniyede 500 olay + akış işi + aynı anda bir toplu iş. ² Buna ek olarak arama örneği 20.000 haber indeksliyor.

Docker'ın kendisi de yaklaşık 0,5 GB kullanır; önerilen değerler bu yüzden toplamın biraz üstündedir.
**En çok belleği Spark yer** — her `spark-submit` yaklaşık 1–1,3 GB'lık ayrı bir süreç açar. Belleğiniz azsa
aynı anda **tek** Spark işi çalıştırın ve kullanmadığınız Kibana'yı kapatın (`docker compose stop kibana`, 1 GB kazandırır).

**Windows:** Docker Desktop'ı **WSL 2** arka ucuyla kurun. Komutları **PowerShell** ya da **WSL terminali**nde
çalıştırın. `dogrula.sh` yalnızca WSL ya da Git Bash içinde çalışır; PowerShell'de 4. adımdaki
`docker compose exec araclar python araclar/dogrula.py` komutunu kullanın.

---

## 2. Kurulum — beş adım

```bash
# 1) Kit klasörüne girin
cd kit

# 2) Çekirdeği başlatın (ilk seferde imajlar indirilir: 5–15 dakika)
docker compose up -d

# 3) Kapsayıcıların durumuna bakın — kafka ve s3 "healthy" olmalı
docker compose ps

# 4) Doğrulayın (≈10 saniye)
./dogrula.sh

# 5) Spark tarafını da doğrulayın (ilk seferde kütüphaneler indirilir: 3–7 dakika)
./dogrula.sh --tam
```

Beklenen çıktı:

```
  ✅  Kafka  · yaz → oku                             yazılan mesaj geri okundu
  ✅  S3     · kovalar ve yaz → oku                  kovalar: ham, islenmis, tablolar · yaz/oku çalışıyor
  ✅  DuckDB · s3:// üzerinden Parquet               DuckDB s3:// üzerinden Parquet yazdı ve okudu (1 satır)
  ➖  Elasticsearch (yalnızca --profile arama ile)   kapalı — açmak için: docker compose --profile arama up -d
  ➖  MongoDB (yalnızca --profile servis ile)        kapalı — açmak için: docker compose --profile servis up -d

  🎉 Çekirdek kit çalışıyor.

✅ Spark → S3 Parquet yazdı ve okudu (1000 satır)
✅ Delta Lake: 2 sürüm · zaman yolculuğu (sürüm 0) 1000 satır
✅ Spark → Kafka okudu ('kit-dogrulama' konusunda 1 mesaj)
🎉 Spark tarafı çalışıyor.
```

🔴 **Bu çıktının ekran görüntüsü, proje raporunuzun ekinde istenir** ("Ek: ortam kanıtı").

---

## 3. Kitte ne var?

| Servis | Ne işe yarar | Bilgisayarınızdan adresi | Hafta |
|---|---|---|---|
| `kafka` | Olay günlüğü — Kafka 4.0, ZooKeeper'sız (KRaft), tek düğüm | `localhost:9092` | H10 |
| `s3` | S3 uyumlu nesne deposu (SeaweedFS); kovalar `ham`, `islenmis`, `tablolar` | `http://localhost:8333` | H4 |
| `spark` | Spark 3.5 tezgâhı: toplu ve akış işleri buradan çalışır; Kafka, S3 ve Delta Lake hazır | Spark UI: `http://localhost:4040` (iş çalışırken) | H6, H7, H9, H11 |
| `araclar` | Python araçları: veri üretici, doğrulama, DuckDB, arama örneği | — | — |
| `elasticsearch` | Arama ve log analitiği (`--profile arama`) | `http://localhost:9200` | H8 |
| `kibana` | Pano (`--profile pano`, isteğe bağlı; Elasticsearch'i de açar — Kibana yalnızca oradaki veriyi gösterir) | `http://localhost:5601` | H8 |
| `mongo` | Servis deposu örneği: MongoDB 7 (`--profile servis`, isteğe bağlı) | `mongodb://localhost:27017` | H8 |

**S3 erişim bilgileri** (yalnızca yerel geliştirme için): anahtar `bsm461`, gizli anahtar `bsm461-gizli`.

### Dosyalar

```
kit/
├── docker-compose.yml        bütün servisler
├── spark-defaults.conf       Spark'ın Kafka / S3 / Delta ayarları (her işe kendiliğinden uygulanır)
├── log4j2.properties         Spark'ın ekrana yazdığı günlükleri kısar
├── dogrula.sh                ortam denetimi
├── bin/spark-submit          spark-submit'in sessiz hâli: kütüphane yükleme iletilerini gizler (süzülmemiş çıktı: /opt/spark/bin/spark-submit)
├── araclar/
│   ├── uretici.py            ⭐ dört şablon için sahte veri — akış (Kafka) ya da toplu (S3)
│   ├── senaryo.py            grubunuzun senaryo kartı (gerçek sistem koşulları)
│   ├── grup.py               grup kodundan veri ayarlarını ve senaryoyu türetir
│   ├── arama_ornek.py        Elasticsearch: Türkçe analizörlü indeks + arama + toplama
│   ├── dogrula.py            dogrula.sh'nin çalıştırdığı denemeler
│   ├── kova_kur.py           S3 kovalarını oluşturur (kendiliğinden çalışır)
│   ├── ortak.py              adresler ve şablon tanımları
│   └── Dockerfile, s3.json   araç imajı ve S3 kimlik bilgileri
└── is/
    ├── toplu_is.py           ⭐ TOPLU HAT İSKELETİ — ham JSON → Parquet → Delta → sorgu + explain()
    ├── akis_iskelet.py       ⭐ AKIŞ HATTI İSKELETİ — Kafka → pencere + watermark → çıktı
    └── dogrula_spark.py      Spark denemesi (dogrula.sh --tam)
```

⭐ işaretli dosyalar **çalışır hâlde** gelir, ama içlerindeki `TODO` satırları sizin işinizdir.

---

## 4. Veri üretici

> 🔑 **Önce grup kodunuz:** üç üyenin öğrenci numaralarından **en küçüğü** (ör. `B231210001`). Üreticiyi her zaman
> `--grup <kodunuz>` ile çalıştırın: veriniz ve senaryonuz bu koddan türetilir, başka gruplarınkinden farklıdır.
> Aynı kod her seferinde **aynı veriyi** üretir. `--grup` vermezseniz yalnızca deneme amaçlı ÖRNEK veri üretilir.
>
> ```bash
> docker compose exec araclar python araclar/senaryo.py --grup <kodunuz> --sablon <şablon>   # senaryo kartınız
> ```

Dört şablonun her biri için gerçekçi olaylar üretir. **Bilerek kusurlu** veri üretir; çünkü gerçek veri öyledir
ve raporunuzda bu kusurları ele almanız beklenir.
Ayrıca veride gerçek sistemlerdeki gibi **desenler** vardır (saate ve güne bağlı değişimler, ani olaylar);
bunları kodda değil, **verinizde** gösterin — her bulgu bir sorgu ve bir ölçümle desteklenmeli. Satış şablonunda toplu üretim, ürünlerin başlangıç stoğunu
`s3://ham/satis_baslangic_stok.csv` dosyasına da yazar.

**Boyut tabloları.** Toplu üretim, olaylarla birleştirmeniz (join) için küçük tabloları da yazar:

| Şablon | Dosya (`s3://ham/boyut/<şablon>/`) | Join anahtarı | Sütunlar |
|---|---|---|---|
| `log` | `ip_bilgisi.csv` (2.000 satır) | `ip` | ulke, kurum_turu |
| `satis` | `urunler.csv` (500) · `magazalar.csv` (20) | `urun_id` · `magaza_id` | kategori, marka, birim_maliyet · sehir, metrekare |
| `iot` | `sensorler.csv` (200) | `sensor_id` | bolge, model, kurulum_yili |
| `haber` | `kaynaklar.csv` (6) | `kaynak` | tur, sehir, kurulus_yili |

**Üretici ayarları (akış).** Varsayılan `acks=all` ve idempotent üreticidir. Denemek için `--acks 0|1|all` ve
`--idempotent-kapali` (idempotent üretici yalnızca `acks=all` ile çalışır; başka değerde kendiliğinden kapanır).

```bash
# Akış: Kafka'ya sürekli olay (Ctrl+C ile durur)
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon iot --hiz 200 --sure 120

# Toplu: S3'e geçmiş günlerin verisi (o şablonun eski ham verisi önce silinir; üstüne eklemek için --ekle)
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon satis --toplu 2000000 --gun 14

# Tüm seçenekler
docker compose exec araclar python araclar/uretici.py --help
```

| Şablon | Kafka konusu | Anahtar | Alanlar |
|---|---|---|---|
| `log` | `web-loglari` | `ip` | olay_zamani, ip, yontem, yol, durum, bayt, sure_ms, ajan |
| `satis` | `satislar` | `urun_id` | olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur |
| `iot` | `sensorler` | `sensor_id` | olay_zamani, sensor_id, bolge, sicaklik, nem, titresim |
| `haber` | `haberler` | `kaynak` | olay_zamani, haber_id, kaynak, kategori, baslik, metin |

**Bilerek konan kusurlar:**

| Kusur | Varsayılan | Değiştirmek için | Hangi haftayla ilgili |
|---|---|---|---|
| **Çarpık anahtar:** birkaç anahtar olayların çoğunu üretir | hep açık | — | H3 sıcak nokta, H7 çarpıklık |
| **Geç olay** (yalnızca akışta): `olay_zamani` gönderildiği andan birkaç dakika önce | senaryo kartınızdaki oran ve gecikme | `--gec-orani 0.2` · `--gec-en-fazla-dk 10` | H11 watermark |
| **Tekrar:** aynı olay iki kez gönderilir (akışta) ya da yazılır (toplu) | %0,2 | `--tekrar-orani` | H10–H11 teslim garantisi, H3 idempotentlik |
| **Kirli kayıt:** eksik alan ya da boş değer | %0,2 | `--kirli-orani` | H4–H7 temizleme (Z10) |

Aynı grup kodu her çalıştırmada **aynı** veriyi üretir; ölçümlerinizi karşılaştırmak için ayrıca bir şey yapmanız gerekmez.

> ℹ️ Akışta üreticinin yazdığı "gönderilen" sayısına tekrar eden olaylar **dahil değildir**; Kafka'daki ve
> çıktınızdaki olay sayısı bu yüzden biraz fazla çıkabilir.

---

## 5. İşleri çalıştırmak

```bash
# Toplu hat (önce toplu veri üretin)
docker compose exec spark spark-submit is/toplu_is.py --sablon log

# Akış hattı (iki ayrı terminal)
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon iot --hiz 50
docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot
#   çıktıyı S3'e yazmak için:  ... akis_iskelet.py --sablon iot --cikti s3

# Arama (şablon 1 ve 4)
docker compose --profile arama up -d
docker compose exec araclar python araclar/arama_ornek.py --sorgu "ihracatımızdan"

# Servis deposu örneği (MongoDB) — Python'dan pymongo ile: mongodb://mongo:27017
docker compose --profile servis up -d

# DuckDB ile S3'teki Parquet'i sorgulamak (araclar kapsayıcısında Python)
docker compose exec araclar python -c "import duckdb; c=duckdb.connect(); c.execute(\"INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'\"); print(c.sql(\"SELECT durum, count(*) FROM 's3://islenmis/log/*/*.parquet' GROUP BY 1 ORDER BY 2 DESC\"))"
```

Kendi dosyalarınızı `kit/is/` ya da `kit/` altındaki herhangi bir klasöre koyun; kapsayıcılar `kit/` klasörünü
`/kit` olarak görür. Bilgisayarınızda düzenlediğiniz dosya anında kapsayıcının içinde de değişir.

**Spark UI:** bir iş çalışırken `http://localhost:4040` adresini açın. Aşama, görev süresi dağılımı ve shuffle
boyutu burada görünür (H7). İş bitince arayüz de kapanır.

---

## 6. Durdurmak ve temizlemek

```bash
docker compose stop                                   # durdur, sonra "docker compose start" ile devam
docker compose --profile arama --profile pano --profile servis down      # kapsayıcıları kaldır — VERİ DURUR
docker compose --profile arama --profile pano --profile servis down -v   # kapsayıcıları ve BÜTÜN VERİYİ sil (geri alınamaz)
```

---

## 7. Sık karşılaşılan sorunlar

| Belirti | Neden | Çözüm |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop kapalı | Docker Desktop'ı açın, simgesi "running" olana kadar bekleyin |
| `port is already allocated` (9092, 8333, 9200, 5601, 4040, 27017) | Bilgisayarınızda başka bir program o portu kullanıyor | O programı kapatın ya da `docker-compose.yml`'de `"9092:9092"` gibi satırların **sol** tarafını değiştirin |
| Kafka ya da Elasticsearch hemen kapanıyor, günlükte `SIGILL` | Apple **M4** işlemcili Mac'lerde Docker içindeki Java'nın bilinen sorunu | Kit bu sorunu `-XX:UseSVE=0` ayarıyla zaten çözüyor. `docker-compose.yml`'deki `JAVA_TOOL_OPTIONS` / `CLI_JAVA_OPTS` satırlarını silmeyin |
| Elasticsearch `exited (137)` | Docker'a ayrılan bellek yetmiyor | Docker'ın belleğini 7 GB'a çıkarın ya da Kibana'yı açmayın |
| `dogrula.sh: /bin/bash^M: bad interpreter` | Dosya Windows satır sonlarıyla kaydedilmiş | Dosyayı LF satır sonuyla kaydedin, ya da `docker compose exec araclar python araclar/dogrula.py` kullanın |
| Spark ilk çalıştırmada uzun süre bekliyor | Kütüphaneler indiriliyor (~300 MB) | Bir kez olur; sonra önbellekten gelir |
| Spark: `No writable volumes` / `Status Code: 500` S3 hatası | S3 diski dolu | `docker system df` ile yer açın; gerekirse `down -v` (veri silinir) |
| Akış işi hiçbir şey yazmıyor | Üretici çalışmıyor ya da konu adı yanlış | Üreticinin çalıştığı terminale bakın; `--sablon` iki tarafta aynı olmalı |
| Pencere sonuçları "eksik" | Watermark geç olayları atıyor | Bu bir hata değil, **sizin karar vermeniz gereken** ödünleşim (H11) |


---

## 8. Bilinçli sadeleştirmeler — raporunuzda tartışın

Kit **tek bilgisayarda** çalışmak için sadeleştirildi. Gerçek bir sistemde bunların hepsi farklıdır, ve
"Bu sistem nerede kırılır?" bölümünüz için iyi başlangıç noktalarıdır:

- Kafka **tek düğüm, tek kopya** (`replication factor = 1`): düğüm ölürse veri gider. Üretimde 3 olur (H3, H10).
- S3 **tek düğüm**: çoğaltma yok (H3, H4).
- Spark `local[*]` kipinde: sürücü ve yürütücüler aynı süreçte; gerçek küme yok (H6).
- Elasticsearch **tek düğüm, replika 0**: küme sarı ya da yeşil görünür, ama kopyası yoktur (H8, H3).
- Güvenlik **kapalı**: şifre ve TLS yok. Asla internete açık bir makinede böyle çalıştırmayın.

---

## Bu depoda kitten farklar (BSM 461 grubunun değişiklikleri)

Başlangıç kiti commit `11d3993` üzerine kurulmuştur. Aşağıdakiler kitten **farklıdır**; değişmeden önceki hâlleri kitin `11d3993` commit'indedir.

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | `s3` sağlık kontrolü `http://localhost:9333/...` yerine `http://127.0.0.1:9333/...` | Docker Engine (WSL2 içinde, Docker Desktop'sız) kapsayıcıda `localhost`'u `::1`'e (IPv6) çözüyor; SeaweedFS yalnız IPv4'te dinliyor → s3 "unhealthy", bütün yığın ayağa kalkmıyordu. Docker Desktop'ta etkisi yok. |
| `araclar/Dockerfile` | pip listesine `matplotlib==3.9.2` | `analiz/grafikler.py` grafik çizer (kitte matplotlib yok). `docker compose build araclar` gerekir. |
| `docker-compose.yml` | `kafka` servisine `KAFKA_LOG_DIRS: /var/lib/kafka/data` | Kitte Kafka verisi `/tmp/kafka-logs` altına yazılıyor, `kafka-veri` hacmi (`/var/lib/kafka/data`) **boş kalıyordu**: `docker compose down` ardından `up` konuları ve mesajları siliyordu (`stop`/`start` korurdu). Düzeltme sonrası konu `down`+`up`'tan sağ çıkıyor (doğrulandı). |
| `is/`, `araclar/`, `analiz/`, `kanit/`, `rapor/` | gruba ait betikler eklendi (`toplu_satis.py`, `akis_satis.py`, `akis_olc.py`, `delta_deney.py`, `olcum*.py`, `mongo_yukle.py`, `senaryo_hesap.py`, `grafikler.py`) | Z2–Z10 ölçüm ve hat kodu |

Ölçüm betikleri ortam değişkenleri: `MAKINE` (ölçümün alındığı makine), `OLCUM_DOSYA` (varsayılan `/kit/kanit/olcumler.csv`),
`KANIT_DIZIN` (grafik çıktısı, varsayılan `/kit/kanit`).

Ek: `araclar/akis_lag.py` (tepe yük deneyinde Kafka lag'i örnekler) ve `is/akis_satis.py --maks-ofset N` (her tetikte en fazla N mesaj oku;
varsayılan sınırsız).

### Bu grubun deneyleri — komutlar (grup `G231210032`, şablon `satis`)
Windows'ta Docker Desktop yoksa her komutun başına `wsl -d Ubuntu -u root -- bash -c "cd /opt/bsm461 && …"` konur. `MAKINE` kendi makinenizin adı olmalı.
```bash
# veri (3 M olay, 14 gün) ve G3 ölçümleri
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --toplu 3000000 --gun 14
docker compose exec -e MAKINE=<ad> spark spark-submit is/olcum_bicim.py --sablon satis
docker compose exec -e MAKINE=<ad> spark spark-submit is/olcum_carpiklik.py --sablon satis --adaylar urun_id magaza_id siparis_id --bolum 8 --tuz 8
# toplu hat ve Delta
docker compose exec -e MAKINE=<ad> spark spark-submit is/toplu_satis.py --join broadcast
docker compose exec -e MAKINE=<ad> spark spark-submit is/toplu_satis.py --join sortmerge --yalniz-olcum
docker compose exec -e MAKINE=<ad> spark spark-submit is/delta_deney.py --sablon satis --adim ikinci-yazma
# akış, watermark deneyi (iki terminal; ikinci koşu: etiket gec030 ve üreticiye --gec-orani 0.3)
docker compose exec spark spark-submit is/akis_satis.py --etiket kart --watermark-s 300 --pencere-s 60 --baslangic latest
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 1800
docker compose exec -e MAKINE=<ad> spark spark-submit is/akis_olc.py --etiket kart --gonderilen <N> --watermark-s 300 --pencere-s 60
```
Kırılma deneyleri: çıktılar `kanit/kirilma-deneyi-*.txt` ve `kanit/akis-deneyi-*.txt`; yeniden başlatma için akış işi `kill -9` ile öldürülüp
**aynı `--etiket`** ile yeniden başlatılır; Kafka durdurma için `docker compose stop kafka` / `start kafka`; tepe yük için üretici `--hiz 2000` ve `6000`.

Akış sonucu grafiği (Şekil 5): `docker compose exec spark spark-submit analiz/akis_ciro_aktar.py --etiket w540` ardından
`docker compose exec araclar python analiz/grafik_akis.py --etiket w540` (`kanit/grafik-akis-ciro-w540.png`).
Anlık stok grafiği (Şekil 5b): `docker compose exec spark spark-submit analiz/akis_stok_aktar.py --etiket ayri` ardından `docker compose exec araclar python analiz/grafik_akis_stok.py --etiket ayri --esik 20` (`kanit/grafik-akis-stok-ayri.png`).

Mağaza başına dakikalık ciro özeti (A1; yalnız CSV okur, Docker gerekmez): `python3 analiz/akis_ciro_magaza.py > kanit/akis-ciro-magaza-ozet.txt` (girdi: `kanit/akis-ciro-w540.csv`).
Veri desenlerinin veriden ölçümü: `docker compose exec araclar python analiz/veri_desen.py` (`kanit/veri-desen.txt`).
Watermark 540 s koşusu: `--etiket w540 --watermark-s 540` (aynı reçete, `kanit/akis-deneyi-w540.txt`).

### Sıfırdan kurulumda dikkat (README'yi boş klasörde izleme denemesinden, 22.11.2026)
_İkinci denemede (düzeltilmiş README, `--profile servis` açık) kurulumdan Mongo ve grafiklere kadar bütün adımlar hatasız geçti._
- **Akış işini başlatmadan önce `satislar` konusu var olmalı.** Boş Kafka'da konu yalnız ilk üretimde açılır; konu yokken `akis_satis.py --baslangic latest`
  `UnknownTopicOrPartitionException` ile düşer. Önce konuyu (3 bölümle) oluşturun:
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3 --replication-factor 1
  ```
- MongoDB yalnız `docker compose --profile servis up -d` ile açılır (`mongo_yukle.py` öncesi).
- İlk `spark-submit` (örn. `is/dogrula_spark.py`) Maven kütüphanelerini indirir; denemede bu ağda **~8 dakika** sürdü (yalnız `aws-java-sdk-bundle` ~354 s). `spark-ivy` hacmi silinmezse sonraki koşular hızlıdır.
- Veri üretimi: README 3 M olay der; deneme hızlı olsun diye 300 K ile yapıldı, aynı komutlar çalıştı.

Ek ölçüm ve şekil komutları: `docker compose exec -e MAKINE=<ad> spark spark-submit is/delta_optimize.py --sablon satis` (Delta `OPTIMIZE` önce/sonra,
asıl tabloya dokunmaz; `--yalniz-kontrol` ile aynı sorgular asıl tabloda yeniden ölçülür) ve
`docker compose exec araclar python analiz/sekil_omurga.py` (Şekil 1, `kanit/sekil1-omurga.png`).

## Rapor, sunum ve kanıt görüntüleri
- Rapor kaynağı `rapor/rapor.html`, sunum `rapor/sunum.html`. PDF üretimi (Windows + Microsoft Edge):
  `powershell -ExecutionPolicy Bypass -File rapor\pdf_uret.ps1 -Commit <teslim-commit-kimligi>`
- Ters kontrol (raporda olup kanıtta olmayan sayı): `bash analiz/ters_kontrol.sh rapor/rapor.html`
- Spark UI görüntüleri (`kanit/spark-ui-*.png`) iş çalışırken `http://localhost:4040` sayfalarından alınmıştır; sayılar `kanit/spark-ui-ozet.txt`.
Ek ölçüm: `is/akis_satis.py --durum-gunlugu 60` her 60 s sorgu başına durum satırı ve belleğini yazar. Eşleşmiş watermark koşusu (540 ve 1800 s aynı anda): ikinci işe `--conf spark.ui.enabled=false` verilir; çıktı `kanit/akis-deneyi-es540.txt`, `es1800.txt`.

Kararın doğrulaması (iki işli akış): `kanit/akis-deneyi-ayri.txt`, `kanit/bagimsiz-dogrulama-ayri.txt`, `kanit/a2-stok-ayri.txt`.

## Deney betikleri (`araclar/deney/`)

Rapordaki kırılma ve kesme deneylerinde kullanılan betikler **olduğu gibi** konmuştur; yollar yazarın WSL kopyasına göre yazılmıştır (`/opt/bsm461`, ya da depoyu `/mnt/c/...` altında bulan `cd`), kendi makinenizde ilk satırlardaki `cd` yolunu değiştirin.
Yalnız bu betikler depoda vardır; 21–28 Kasım koşularının (tepe yük, watermark, ilk yeniden başlatma, Kafka kesintisi) kendi betikleri kaydedilmedi, bu deneylerin komutları rapordaki tabloda ve `kanit/kirilma-deneyi-*.txt` başlıklarındadır.

| Betik | Ne yapar | Kanıt dosyası |
|---|---|---|
| `kesme_tam.sh` (`kesme.sh`, `kontrol.sh`, `s3_listele.py` kullanır) | `delta_deney.py` yazarken `kill -9` ile keser, ardından tabloyu okur (Delta ve çıplak Parquet) | `kanit/kesme-delta.txt`, `kanit/kesme-parquet.txt` (21 Kasım), `kanit/kesme-10aralik.txt` (10 Aralık, S3 dosya listeleriyle) |
| `yeniden_baslatma_ybs.sh` | Nihai tasarımla (ham+ciro 540 s, stok 1800 s) `kill -9`, aynı checkpoint ile yeniden başlatma ve Kafka 60 s kesintisi | `kanit/kirilma-deneyi-yeniden-baslatma-son.txt` |
| `oom_tekrar.sh` | 6000 olay/s tepe yükü yeniden koşar ve sürücü günlüğündeki `OutOfMemoryError` satırlarını kayda alır | `kanit/kirilma-deneyi-oom-gunluk.txt` |