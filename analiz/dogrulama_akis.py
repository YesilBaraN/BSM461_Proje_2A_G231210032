# -*- coding: utf-8 -*-
"""Bağımsız doğrulama (akış): ciro ve stok tablolarını, aynı koşunun 'ham' tablosundan toplu olarak yeniden
hesaplananla karşılaştırır. Çift sayım olsaydı bir pencerede ciro tablosu ham'daki TEKİL olay sayısını aşardı.

  docker compose exec spark spark-submit analiz/dogrulama_akis.py --etiketler es1800 es540 yb kd
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser(description="Akış çıktılarını ham tablodan yeniden hesaplayarak bağımsız doğrular.")
ap.add_argument("--etiketler", nargs="+", required=True, help="Doğrulanacak akış deneyi etiketleri")
a = ap.parse_args()
spark = SparkSession.builder.appName("dogrulama-akis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
baslangic = (spark.read.option("header", True).schema("urun_id INT, baslangic_stok INT")
             .csv("s3a://ham/satis_baslangic_stok.csv"))
print("BAĞIMSIZ DOĞRULAMA — akış (ham tablosundan toplu yeniden hesap ↔ akışın yazdığı ciro ve stok)")
for e in a.etiketler:
    kok = f"s3a://tablolar/akis_satis/{e}"
    # Referans veri: ham tablosundan (siparis_id, olay_zamani) anahtarıyla tekilleştirilmiş tüm olaylar
    tekil = spark.read.format("delta").load(f"{kok}/ham").dropDuplicates(["siparis_id", "olay_zamani"])
    # A1 ciro doğrulaması: 60 saniyelik pencerelerde akış çıktısı ile toplu yeniden hesabı karşılaştır
    bek = (tekil.groupBy(F.window("olay_ts", "60 seconds"), "magaza_id")
           .agg(F.count("*").alias("b_olay"),
                F.round(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0)), 2).alias("b_ciro"))
           .select(F.col("window.start").alias("pencere_bas"), "magaza_id", "b_olay", "b_ciro"))
    ciro = spark.read.format("delta").load(f"{kok}/ciro")
    j = bek.join(ciro, ["pencere_bas", "magaza_id"], "full")
    s = j.agg(F.count("*").alias("pencere"),
              F.sum((F.coalesce("olay_sayisi", F.lit(0)) > F.coalesce("b_olay", F.lit(0))).cast("int")).alias("fazla"),
              F.sum((F.coalesce("olay_sayisi", F.lit(0)) == F.coalesce("b_olay", F.lit(0))).cast("int")).alias("esit"),
              F.sum((F.abs(F.coalesce("ciro", F.lit(0.0)) - F.coalesce("b_ciro", F.lit(0.0))) > 0.05).cast("int")).alias("ciro_farkli"),
              F.sum("b_olay").alias("tekil"), F.sum("olay_sayisi").alias("sayilan")).first()
    # A2 stok doğrulaması: satış (-), iade/giriş (+) net değişimi ile başlangıç stoğunu birleştir
    d = F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))
    bstok = tekil.groupBy("urun_id").agg(F.sum(d).alias("b_net"))
    stok = spark.read.format("delta").load(f"{kok}/stok")
    k = (bstok.join(stok, "urun_id", "full").join(baslangic.withColumnRenamed("baslangic_stok", "b0"), "urun_id", "left")
         .withColumn("b_stok", F.col("b0") + F.col("b_net")))
    t = k.agg(F.count("*").alias("urun"),
              F.sum((~F.col("stok").eqNullSafe(F.col("b_stok"))).cast("int")).alias("farkli"),
              F.sum(F.abs(F.col("stok") - F.col("b_stok"))).alias("mutlak_fark"),
              F.sum((F.col("b_stok") < 20).cast("int")).alias("b_kritik"),
              F.sum((F.col("stok") < 20).cast("int")).alias("a_kritik"),
              F.sum(((F.col("b_stok") < 20) != (F.col("stok") < 20)).cast("int")).alias("karar_farki")).first()
    print(f"[{e}] ciro: pencere×mağaza {s['pencere']} · akış > ham (ÇİFT SAYIM) {s['fazla']} · olay sayısı eşit {s['esit']} "
          f"· ciro farklı {s['ciro_farkli']} · tekil {s['tekil']} · sayılan {s['sayilan']}")
    print(f"[{e}] stok: ürün {t['urun']} · akış ≠ ham hesabı {t['farkli']} ürün · toplam mutlak fark {t['mutlak_fark']} adet "
          f"· eşik(20) altı: ham hesabı {t['b_kritik']}, akış {t['a_kritik']} · kararı değişen ürün {t['karar_farki']}")
spark.stop()
