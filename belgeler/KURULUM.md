# KURULUM — kendi bilgisayarında ne indirilecek, ne kurulacak

Hedef bilgisayar: Windows, 16 GB RAM (12 GB kullanılabilir). Sırayla yapın; her adımın sonunda bir denetim komutu var.
Bu liste kit README'sinden ve `docker-compose.yml`'den çıkarıldı; bu ortamda **denenmedi**.

## 1. Elle kurulacak programlar

| # | Program | Nereden | Neden | Denetim |
|---|---|---|---|---|
| 1 | **WSL2** | PowerShell (yönetici): `wsl --install`, sonra yeniden başlat | Docker Desktop'ın Windows'taki altyapısı | `wsl --status` |
| 2 | **Docker Desktop** | https://www.docker.com/products/docker-desktop/ | Kitin tamamı kapsayıcılarda çalışır | `docker version` ve `docker compose version` |
| 3 | **Git for Windows** | https://git-scm.com/download/win | Depo, teslim etiketi; Git Bash ile `dogrula.sh` | `git --version` |
| 4 | **Claude Code** | https://claude.com/claude-code (masaüstü uygulaması ya da CLI) | Geliştirmeye devam | uygulama açılıyor |
| 5 | GitHub hesabı (3 üye) | https://github.com | Açık depo `BSM461_Proje_<şube>_<grupkodu>` | — |

Bilgisayara **Python, Java, Spark, Kafka kurmanız gerekmez**: hepsi kapsayıcıların içinde.
İsteğe bağlı: Python 3.10+ (yalnız `senaryo_hesap.py`'yi Docker'sız çalıştırmak için; kapsayıcıda da çalışır).

## 2. Docker belleği (zorunlu ayar)

`%UserProfile%\.wslconfig` dosyasını oluşturun (yoksa) ve şunu yazın:
```
[wsl2]
memory=7GB
```
Sonra PowerShell'de `wsl --shutdown`, Docker Desktop'ı yeniden açın.
Çekirdek (Kafka + S3 + Spark) için 5 GB yeter; Elasticsearch, Kibana, MongoDB ile 7 GB gerekir.
Denetim: `docker info` çıktısında "Total Memory" ≈ 7 GiB.

## 3. Kendiliğinden inenler (ilk `docker compose up` ve ilk Spark işi)

İnternet gerekir; toplamı birkaç GB tutar, bir kez iner. Disk yeri ayırın (10 GB boş alan rahat eder).

| Ne zaman | İnen | Hangi iş için |
|---|---|---|
| `docker compose up -d` | `apache/kafka:4.0.0` | olay günlüğü |
| | `chrislusf/seaweedfs:4.48` | S3 nesne deposu |
| | `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` | toplu ve akış işleme |
| | `python:3.12-slim` + pip paketleri (confluent-kafka, boto3, pandas, pyarrow, duckdb, elasticsearch, pymongo) | `araclar` imajı (yerelde derlenir) |
| ilk `spark-submit` | Maven'dan ~300 MB: Kafka bağlayıcısı, hadoop-aws, Delta Lake 3.2.1 | birkaç dakika sürer, donmuş sanmayın |
| `--profile servis` | `mongo:7.0` | servis deposu (Z6) |
| `--profile arama` | `elasticsearch:8.15.3` | yalnız Şablon 1 / 4 ya da Kibana panosu seçilirse |
| `--profile pano` | `kibana:8.15.3` | yalnız Kibana seçilirse |

Sonradan elle eklenecek tek şey: grafikler için **matplotlib** (`taslak/analiz/grafikler.py` başlığındaki iki yoldan biri).
İsteğe bağlı bağlayıcılar (yalnız Spark'tan doğrudan Mongo / Elasticsearch'e yazmak isterseniz): `ARASTIRMA.md` §1.

## 4. İlk çalıştırma (PowerShell, proje klasöründe)

```
docker compose up -d
docker compose ps
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```
`docker compose ps` çıktısında kafka ve s3 "healthy" olmalı. İki doğrulama komutunda ❌ çıkmamalı.
`./dogrula.sh --tam` yalnız Git Bash ya da WSL'de çalışır; PowerShell'de yukarıdaki iki komut aynı işi görür.
Çıktının ekran görüntüsü → `kanit/ortam.png` (yönergenin istediği ilk kanıt).

## 5. Kullanılan portlar (başka program kullanıyorsa çakışır)

9092 Kafka · 8333 S3 · 4040 Spark UI · 27017 MongoDB · 9200 Elasticsearch · 5601 Kibana

## 6. Sık sorunlar (kit README §7)

- "Cannot connect to the Docker daemon" → Docker Desktop kapalı.
- "port is already allocated" → o portu kullanan programı kapatın.
- Elasticsearch `exited (137)` → bellek yetmiyor; §2'yi 7 GB yapın ya da Kibana'yı açmayın.
- `dogrula.sh: /bin/bash^M` → Windows satır sonu; `dogrula.py` kullanın.
- Spark "No writable volumes" / 500 → S3 diski dolu; `docker system df`.
- Akış işi yazmıyor → üretici çalışmıyor ya da `--sablon` iki tarafta farklı.

## 7. Bu paketi nasıl kullanacaksınız

1. Zip'i veri madenciliği klasörünün **dışında** bir yere açın.
2. Claude Code'u açılan `buyuk-veri` klasöründe başlatın ve şunu yazın: "CLAUDE.md'yi oku ve G0'dan başla".
3. Claude önce grup kodu, şube ve şablonu soracak (`ARASTIRMA.md` §2 ve §4'e bakın).
4. Ders notlarını (H1 eşik tablosu, haftalık Tuzak Köşesi tabloları) `ders-notlari/` adıyla klasöre koyun.
