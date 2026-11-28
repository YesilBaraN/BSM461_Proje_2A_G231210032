# -*- coding: utf-8 -*-
"""Z7 DENEYLERİ — ikinci yazma, sürüm geçmişi, zaman yolculuğu, yarıda kesme (atomik yazma).

Bütün şablonlarda çalışır (tablo: s3a://tablolar/<şablon>, toplu iş yazmış olmalı).

  # 1) İkinci yazma + geçmiş + zaman yolculuğu (tek komut):
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim ikinci-yazma

  # 2) Yarıda kesme deneyi — İKİ terminal:
  #    a) Önce durumu kaydet:
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim kontrol
  #    b) Büyük yazmayı başlat ve "YAZIYOR" satırını görünce Ctrl+C (ya da öteki terminalden:
  #       docker compose exec spark pkill -9 -f delta_deney ):
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim yavas-yaz --bicim delta
  #    c) Tablo bozuldu mu?
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim kontrol
  #    d) Aynısını çıplak Parquet klasörüyle tekrarlayın:  --bicim parquet   (a–c)

Beklenen (ÖLÇMEDEN yazmayın): Delta'da yarım iş commit olmaz; sürüm ve satır sayısı (a) ile aynı kalır,
geride yalnızca kimsenin okumadığı yetim Parquet dosyaları kalır. Çıplak Parquet'te `overwrite` önce eski
dosyaları siler; yarıda kesilince klasör boş ya da eksik kalır, _SUCCESS yoktur.
TASLAK: bu ortamda (Docker yok) çalıştırılmadı.
"""
import argparse
from pyspark.sql import SparkSession, functions as F
import olcum

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--adim", required=True, choices=["ikinci-yazma", "kontrol", "yavas-yaz"])
ap.add_argument("--bicim", default="delta", choices=["delta", "parquet"])
ap.add_argument("--kat", type=int, default=4, help="yavas-yaz: veriyi kaç kez çoğaltıp yazsın (yazma uzasın diye)")
a = ap.parse_args()

TABLO = f"s3a://tablolar/{a.sablon}"
CIPLAK = f"s3a://islenmis/_deney/{a.sablon}_ciplak_parquet/"
spark = SparkSession.builder.appName(f"delta-deney-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def gecmis():
    return spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation", "operationMetrics")


if a.adim == "ikinci-yazma":
    onceki = spark.read.format("delta").load(TABLO)
    n0 = onceki.count()
    surum0 = gecmis().agg(F.max("version")).first()[0]
    en_eski = onceki.agg(F.min("tarih")).first()[0]
    # İkinci yazma: en eski günü sil ("saklama süresi doldu" işlemi). Grup isterse bunu düzeltme (UPDATE)
    # ya da yeni gün ekleme (append) ile değiştirir — hangisini neden seçtiğinizi yazın.
    spark.sql(f"DELETE FROM delta.`{TABLO}` WHERE tarih = DATE'{en_eski}'")
    n1 = spark.read.format("delta").load(TABLO).count()
    eski = spark.read.format("delta").option("versionAsOf", surum0).load(TABLO).count()
    gecmis().show(truncate=False)
    olcum.yaz("Z7", "ikinci_yazma_oncesi_satir", n0, "satır", notu=f"sürüm {surum0}")
    olcum.yaz("Z7", "ikinci_yazma_sonrasi_satir", n1, "satır", notu=f"DELETE tarih={en_eski}")
    olcum.yaz("Z7", "zaman_yolculugu_eski_surum_satir", eski, "satır", notu=f"versionAsOf {surum0}; n0 ile eşit olmalı")
    print(f"önce {n0} · sonra {n1} · versionAsOf {surum0} → {eski}  (eski sürüm hâlâ okunuyor: {eski == n0})")

elif a.adim == "kontrol":
    try:
        n = spark.read.format("delta").load(TABLO).count()
        s = gecmis().agg(F.max("version")).first()[0]
        bayt, dosya = olcum.klasor_ozeti(spark, TABLO)
        print(f"DELTA  okunuyor · satır {n} · son sürüm {s} · klasörde {dosya} dosya / {bayt} bayt")
        olcum.yaz("Z7", "kontrol_delta_satir", n, "satır", notu=f"sürüm {s} · {dosya} dosya (yetim dosyalar dahil)")
    except Exception as hata:                                    # noqa: BLE001
        print("DELTA  OKUNAMADI:", type(hata).__name__, str(hata)[:300])
    try:
        n = spark.read.parquet(CIPLAK).count()
        bayt, dosya = olcum.klasor_ozeti(spark, CIPLAK)
        print(f"PARQUET okunuyor · satır {n} · {dosya} dosya / {bayt} bayt")
        olcum.yaz("Z7", "kontrol_ciplak_parquet_satir", n, "satır", notu=f"{dosya} dosya")
    except Exception as hata:                                    # noqa: BLE001
        print("PARQUET OKUNAMADI ya da henüz yok:", type(hata).__name__, str(hata)[:300])
        olcum.yaz("Z7", "kontrol_ciplak_parquet_satir", "OKUNAMADI", "-", notu=type(hata).__name__)

elif a.adim == "yavas-yaz":
    kaynak = spark.read.format("delta").load(TABLO)
    buyuk = kaynak
    for _ in range(a.kat - 1):
        buyuk = buyuk.unionByName(kaynak)
    if a.bicim == "parquet" :
        try:
            spark.read.parquet(CIPLAK).limit(1).count()
        except Exception:                                        # noqa: BLE001  ilk kez: önce sağlam bir kopya oluştur
            kaynak.write.mode("overwrite").parquet(CIPLAK)
            print("Çıplak Parquet kopyası oluşturuldu. Şimdi 'kontrol' çalıştırıp bu komutu YENİDEN verin ve kesin.")
            spark.stop()
            raise SystemExit(0)
    print(f">>> YAZIYOR ({a.bicim}, {a.kat} kat veri) — ŞİMDİ KESİN (Ctrl+C) <<<", flush=True)
    if a.bicim == "delta":
        buyuk.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
    else:
        buyuk.write.mode("overwrite").parquet(CIPLAK)
    print("Yazma BİTTİ — kesemediniz. --kat değerini büyütüp yeniden deneyin. "
          "(Delta tablosu şimdi çoğaltılmış veriyle; toplu işi yeniden çalıştırıp eski hâline getirin.)")

spark.stop()
