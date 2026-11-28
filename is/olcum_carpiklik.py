# -*- coding: utf-8 -*-
"""Z3 ÖLÇÜMÜ — aday bölüm anahtarlarının dengesi ve tuzlamanın önce/sonra etkisi.

Bütün şablonlarda çalışır:
  docker compose exec -e MAKINE=<ad> spark spark-submit is/olcum_carpiklik.py --sablon satis \
      --adaylar urun_id magaza_id siparis_id --bolum 8 --tuz 8

Her aday anahtar için:
  • farklı değer sayısı, en büyük anahtarın toplamdaki payı (%)
  • 8 bölüme hash ile dağıtınca: en dolu bölüm ÷ ortalama   (1,00 = kusursuz denge)
  • aynı ölçü, anahtara 0..tuz-1 arası rastgele tuz eklenince   (önce / sonra)
Not: Spark'ın hash'i ile Kafka üreticisinin bölümleyicisi aynı değildir; Kafka konusundaki dengeyi
ayrıca bölüm başına ofsetle ölçün (ARASTIRMA.md §6, kafka-get-offsets.sh).
TASLAK: bu ortamda (Docker yok) çalıştırılmadı.
"""
import argparse
from pyspark.sql import SparkSession, functions as F
import olcum

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--adaylar", nargs="+", required=True)
ap.add_argument("--bolum", type=int, default=8)
ap.add_argument("--tuz", type=int, default=8)
ap.add_argument("--kaynak", default=None, help="varsayılan: s3a://ham/<şablon>/ (JSON)")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"olcum-carpiklik-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.json(a.kaynak or f"s3a://ham/{a.sablon}/").cache()
n = df.count()
veri = f"{n} satır"


def denge(d, *sutunlar):
    """en dolu bölüm ÷ ortalama (boş bölümler de ortalamaya girer)."""
    sayim = (d.repartition(a.bolum, *sutunlar).groupBy(F.spark_partition_id().alias("b")).count().collect())
    return round(max(s["count"] for s in sayim) / (n / a.bolum), 2)


for aday in a.adaylar:
    dolu = df.filter(F.col(aday).isNotNull())
    tepe = dolu.groupBy(aday).count().orderBy(F.desc("count")).limit(3).collect()
    farkli = dolu.select(aday).distinct().count()
    olcum.yaz("Z3", f"{aday}_farkli_deger", farkli, "adet", veri_boyutu=veri)
    olcum.yaz("Z3", f"{aday}_en_buyuk_anahtar_payi", round(100 * tepe[0]["count"] / n, 2), "%", veri_boyutu=veri,
              notu=f"ilk üç: {[(t[aday], t['count']) for t in tepe]}")
    once = denge(df, F.col(aday))
    sonra = denge(df.withColumn("_tuz", (F.rand(461) * a.tuz).cast("int")), F.col(aday), F.col("_tuz"))
    olcum.yaz("Z3", f"{aday}_en_dolu_bolum_bolu_ortalama", once, "kat", veri_boyutu=veri, notu=f"{a.bolum} bölüm, tuzsuz")
    olcum.yaz("Z3", f"{aday}_tuzlu_en_dolu_bolum_bolu_ortalama", sonra, "kat", veri_boyutu=veri,
              notu=f"{a.bolum} bölüm, tuz 0..{a.tuz - 1}")

print("\nYorum ipucu: tuzlama dengeyi düzeltir ama aynı anahtarın satırlarını farklı bölümlere dağıtır;\n"
      "anahtar başına sıra garantisi ve tek adımda groupBy kaybolur (iki aşamalı toplama gerekir). Bedelini yazın.")
spark.stop()
