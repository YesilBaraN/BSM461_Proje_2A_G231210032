# -*- coding: utf-8 -*-
"""Z9 yardımcı — akış hattının 'stok' Delta tablosunu (A2) küçük bir CSV'ye aktarır; grafik_akis_stok.py bunu çizer.
Delta tablosu okunur (Parquet klasörü doğrudan okunmaz: MERGE ile değişmiş eski dosyalar çift sayılır).

  docker compose exec spark spark-submit analiz/akis_stok_aktar.py --etiket ayri
"""
import argparse, csv, os
from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
a = ap.parse_args()
KANIT = os.environ.get("KANIT_DIZIN", "/kit/kanit")
spark = SparkSession.builder.appName("akis-stok-aktar").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
satirlar = spark.read.format("delta").load(f"s3a://tablolar/akis_satis/{a.etiket}/stok").orderBy("urun_id").collect()
yol = os.path.join(KANIT, f"akis-stok-{a.etiket}.csv")
with open(yol, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["urun_id", "stok", "kritik", "hareket"])
    for s in satirlar:
        w.writerow([s["urun_id"], s["stok"], str(bool(s["kritik"])).lower(), s["hareket"]])
print(f"{len(satirlar)} satır → {yol}")
