# -*- coding: utf-8 -*-
"""Z4 / Z5 ikinci performans adayı: küçük dosya sorunu ve Delta OPTIMIZE (önce / sonra).

Asıl tabloya DOKUNMAZ: s3a://tablolar/<şablon> tablosunun kopyasını s3a://tablolar/_deney_optimize/<şablon>
altında oluşturur, OPTIMIZE'ı kopyada çalıştırır. Aynı iki sorgu önce ve sonra 3'er kez ölçülür.

  docker compose exec -e MAKINE=<ad> spark spark-submit is/delta_optimize.py --sablon satis

Ölçülenler (kanit/olcumler.csv): dosya sayısı ve ortalama boyut (önce/sonra), iki sorgunun süresi (önce/sonra),
OPTIMIZE'ın kendi süresi. Sonucu önceden varsaymayın: veri küçük (3 M satır) olduğu için fark küçük çıkabilir.
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F
import olcum

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--yalniz-kontrol", action="store_true",
                help="OPTIMIZE yok: aynı iki sorguyu ASIL (optimize edilmemiş) tabloda yeniden ölçer (ısınma/önbellek etkisini ayırmak için)")
a = ap.parse_args()

KAYNAK = f"s3a://tablolar/{a.sablon}"
KOPYA = f"s3a://tablolar/_deney_optimize/{a.sablon}"
spark = SparkSession.builder.appName("delta-optimize").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
B, BOYUT = "Z4", "3000000 satır (kopya)"

# 1) kopya (varsa yeniden kullan: ikinci koşuda önce/sonra farkı bozulmasın diye yalnız yoksa oluştur)
try:
    spark.read.format("delta").load(KOPYA).limit(1).collect()
    print("kopya zaten var, yeniden kullanılıyor (OPTIMIZE daha önce çalıştıysa 'önce' değerleri bozulur: tabloyu elle sil)")
except Exception:
    # DEEP CLONE Delta 3.2.1 SQL sözdiziminde YOK (ParseException). Kopya DataFrame ile, asıl tablonun yazılışına benzer
    # biçimde üretilir: 8 bölüm x tarih bölümü = çok sayıda küçük dosya.
    (spark.read.format("delta").load(KAYNAK).repartition(8)
     .write.format("delta").partitionBy("tarih").mode("overwrite").save(KOPYA))
    print("kopya yazıldı")


HEDEF = KOPYA


def detay():
    d = spark.sql(f"DESCRIBE DETAIL delta.`{HEDEF}`").first()
    return d["numFiles"], d["sizeInBytes"]


def sorgu_1():   # sütun budamalı toplama (urun bazlı sayım)
    olcum.noop(spark.read.format("delta").load(HEDEF).groupBy("urun_id").count())


def sorgu_2():   # T2'ye benzer: yalnız satış satırları, mağaza × gün ciro
    d = spark.read.format("delta").load(HEDEF)
    olcum.noop(d.filter(F.col("tur") == "satis").groupBy("magaza_id", "tarih")
               .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")))


def olc(etiket):
    n, bayt = detay()
    olcum.yaz(B, f"optimize_{etiket}_dosya_sayisi", n, "dosya", 1, BOYUT, f"{bayt} bayt · ort {bayt / n / 1e6:.2f} MB")
    for ad, f in (("sayim_urun", sorgu_1), ("ciro_magaza_gun", sorgu_2)):
        ort, enk, ts = olcum.sure_olc(f, a.tekrar)
        olcum.yaz("Z5", f"optimize_{etiket}_sorgu_{ad}", ort, "s", a.tekrar, BOYUT, f"en kötü {enk} · {ts}")


if a.yalniz_kontrol:
    HEDEF = KAYNAK
    BOYUT = "3000000 satır (asıl tablo, optimize edilmemiş)"
    olc("kontrol_asil")
    raise SystemExit(0)
olc("once")
t0 = time.time()
sonuc = spark.sql(f"OPTIMIZE delta.`{KOPYA}`").first()
sure = round(time.time() - t0, 2)
olcum.yaz(B, "optimize_suresi", sure, "s", 1, BOYUT, f"metrikler: {sonuc['metrics']}")
olc("sonra")
