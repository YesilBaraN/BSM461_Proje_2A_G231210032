# -*- coding: utf-8 -*-
"""Z9 yardımcı — akış hattının 'ciro' Delta tablosunu (A1) küçük bir CSV'ye aktarır; grafik_akis.py bunu çizer.
Neden ayrı: Delta tablosunun MERGE ile değişmiş eski Parquet dosyaları klasörde durur; doğrudan Parquet okumak çift sayar.

  docker compose exec spark spark-submit analiz/akis_ciro_aktar.py --etiket w540
"""
import argparse, csv, os
from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
a = ap.parse_args()
KANIT = os.environ.get("KANIT_DIZIN", "/kit/kanit")
spark = SparkSession.builder.appName("akis-ciro-aktar").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
satirlar = (spark.read.format("delta").load(f"s3a://tablolar/akis_satis/{a.etiket}/ciro")
            .orderBy("pencere_bas", "magaza_id").collect())
yol = os.path.join(KANIT, f"akis-ciro-{a.etiket}.csv")
with open(yol, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["pencere_bas", "magaza_id", "ciro", "olay_sayisi"])
    for s in satirlar:
        w.writerow([s["pencere_bas"], s["magaza_id"], s["ciro"], s["olay_sayisi"]])
print(f"{len(satirlar)} satır → {yol}")
