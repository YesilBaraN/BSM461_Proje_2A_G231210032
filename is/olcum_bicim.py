# -*- coding: utf-8 -*-
"""Z2 + Z4 ÖLÇÜMÜ — JSON ↔ Parquet boyutu, üç kodek, aynı sorgunun süresi, dosya sayısı.

Bütün şablonlarda çalışır. Önce toplu veri üretin (Adım 6), sonra:
  docker compose exec -e MAKINE=<ad> spark spark-submit is/olcum_bicim.py --sablon satis

Ne ölçer (hepsi kanit/olcumler.csv'ye yazılır):
  • ham JSON: toplam bayt, dosya sayısı, satır sayısı, olay başına bayt  (Z1 hesabının girdisi)
  • snappy / zstd / gzip Parquet: toplam bayt, dosya sayısı, yazma süresi, sıkıştırma oranı
  • aynı sorgu (anahtara göre say) JSON'da ve her Parquet'te, 3'er kez: ortalama ve en kötü süre
Parquet kopyaları s3a://islenmis/_olcum/<şablon>/<kodek>/ altına yazılır (asıl tablonuza dokunmaz).
TASLAK: bu ortamda (Docker yok) çalıştırılmadı.
"""
import argparse, time
from pyspark.sql import SparkSession
import olcum

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()

ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]
HAM = f"s3a://ham/{a.sablon}/"

spark = SparkSession.builder.appName(f"olcum-bicim-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

ham = spark.read.json(HAM)
n = ham.count()
veri = f"{n} satır"
ham_bayt, ham_dosya = olcum.klasor_ozeti(spark, HAM)
olcum.yaz("Z2", "json_toplam_boyut", ham_bayt, "bayt", veri_boyutu=veri, notu=HAM)
olcum.yaz("Z4", "json_dosya_sayisi", ham_dosya, "dosya", veri_boyutu=veri)
olcum.yaz("Z1", "olay_basina_json_bayt", round(ham_bayt / n, 1), "bayt/olay", veri_boyutu=veri,
          notu="toplam bayt ÷ satır (satır sonu dahil)")


def sorgu(df):
    return df.groupBy(ANAHTAR).count()


ort, kotu, hepsi = olcum.sure_olc(lambda: olcum.noop(sorgu(spark.read.json(HAM))), a.tekrar)
olcum.yaz("Z2", "sorgu_suresi_json", ort, "s", a.tekrar, veri, f"groupBy({ANAHTAR}).count · en kötü {kotu} · {hepsi}")

for kodek in ("snappy", "zstd", "gzip"):
    yol = f"s3a://islenmis/_olcum/{a.sablon}/{kodek}/"
    t0 = time.time()
    ham.write.mode("overwrite").option("compression", kodek).parquet(yol)
    yazma = round(time.time() - t0, 2)
    bayt, dosya = olcum.klasor_ozeti(spark, yol)
    olcum.yaz("Z2", f"parquet_{kodek}_boyut", bayt, "bayt", veri_boyutu=veri, notu=f"oran {bayt / ham_bayt:.3f} (÷ JSON)")
    olcum.yaz("Z2", f"parquet_{kodek}_yazma_suresi", yazma, "s", 1, veri)
    olcum.yaz("Z4", f"parquet_{kodek}_dosya_sayisi", dosya, "dosya", veri_boyutu=veri,
              notu=f"ortalama {bayt / max(dosya, 1) / 1e6:.2f} MB/dosya (_SUCCESS dahil)")
    ort, kotu, hepsi = olcum.sure_olc(lambda: olcum.noop(sorgu(spark.read.parquet(yol))), a.tekrar)
    olcum.yaz("Z2", f"sorgu_suresi_parquet_{kodek}", ort, "s", a.tekrar, veri, f"en kötü {kotu} · {hepsi}")

print("\nBitti. Kararınızı (hangi kodek, neden) bu sayılara dayandırın; alternatifi de bir cümleyle tartışın.")
spark.stop()
