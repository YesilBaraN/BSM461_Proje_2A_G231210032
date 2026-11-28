# -*- coding: utf-8 -*-
"""ŞABLON 2 (satış/stok) TOPLU HAT TASLAĞI — Z5 + Z7 + Z10.

  ham JSON → kalite sayımı → karantina / temiz → boyut tablolarıyla join → iki toplu soru → Delta + Parquet

Çalıştırma:
  docker compose exec -e MAKINE=<ad> spark spark-submit is/toplu_satis.py --join broadcast
  docker compose exec -e MAKINE=<ad> spark spark-submit is/toplu_satis.py --join sortmerge --yalniz-olcum

İki toplu soru (grup değiştirebilir; ikisi birbirinin tekrarı değil — biri sıralama, öteki desen):
  T1  Kategori bazında satış: adet, ciro, iade oranı, brüt kâr  → en çok satan / en çok iade edilen
  T2  Mağaza × haftanın günü ciro, m² başına ciro               → mağaza karşılaştırması ve haftalık desen

--join broadcast | sortmerge : Z5'in "ölçümlü performans kararı". İki kipte de explain() kanit/ altına
yazılır ve T1 sorgusu --tekrar kez (varsayılan 3) ölçülür. Beklenti (ölçmeden yazmayın): broadcast,
join'in Exchange düğümlerini kaldırır.

TASLAK: bu ortamda (Docker yok) çalıştırılmadı. İlk koşuda hata beklenir; düzeltmeleri README'ye değil
DEVAM.md "Düzeltmeler" başlığına yazın.
"""
import argparse, contextlib, io, os
from pyspark.sql import SparkSession, functions as F
import olcum

ap = argparse.ArgumentParser()
ap.add_argument("--join", default="broadcast", choices=["broadcast", "sortmerge"])
ap.add_argument("--shuffle", type=int, default=None, help="spark.sql.shuffle.partitions (kitte 8)")
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--yalniz-olcum", action="store_true", help="tabloları yeniden yazma; yalnız explain + süre")
a = ap.parse_args()

HAM = "s3a://ham/satis/"
BOYUT = "s3a://ham/boyut/satis/"
TABLO = "s3a://tablolar/satis"                     # temiz olaylar (Delta, tarih'e göre bölümlü)
KARANTINA = "s3a://tablolar/satis_karantina"       # kusurlu kayıtlar (Delta) — atılmaz, ayrılır
SONUC = "s3a://islenmis/sonuc/satis/"              # T1, T2 — düz Parquet (analiz ve servis deposu okur)
ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = SparkSession.builder.appName(f"toplu-satis-{a.join}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
if a.join == "sortmerge":
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")      # yayın (broadcast) join'i kapat
if a.shuffle:
    spark.conf.set("spark.sql.shuffle.partitions", str(a.shuffle))
etiket = f"{a.join}-sp{spark.conf.get('spark.sql.shuffle.partitions')}"

# ── 1. Kalite sayımı (Z10) — ham METİN üzerinden: "alan hiç yok" ile "alan null" ayrı sayılır ──────
metin = spark.read.text(HAM)
olcut = [F.count("*").alias("toplam"), F.countDistinct("value").alias("tekil")]
for alan in ALANLAR:
    olcut.append(F.sum((~F.col("value").contains(f'"{alan}"')).cast("int")).alias(f"eksik_{alan}"))
    olcut.append(F.sum(F.col("value").contains(f'"{alan}": null').cast("int")).alias(f"bos_{alan}"))
k = metin.agg(*olcut).first().asDict()
veri = f"{k['toplam']} satır"
if not a.yalniz_olcum:
    olcum.yaz("Z10", "ham_satir", k["toplam"], "satır", veri_boyutu=veri)
    olcum.yaz("Z10", "tekrar_eden_satir", k["toplam"] - k["tekil"], "satır", veri_boyutu=veri, notu="toplam − farklı satır")
    for alan in ALANLAR:
        olcum.yaz("Z10", f"eksik_alan_{alan}", k[f"eksik_{alan}"], "satır", veri_boyutu=veri)
        olcum.yaz("Z10", f"bos_deger_{alan}", k[f"bos_{alan}"], "satır", veri_boyutu=veri)

# ── 2. Şemayı elle ver (H2: çıkarım veriyi bir kez fazladan okur), temizle, ayır ───────────────────
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_ts", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_ts")))
gecerli_mi = F.lit(True)
for alan in ALANLAR:
    gecerli_mi = gecerli_mi & F.col(alan).isNotNull()
gecerli_mi = gecerli_mi & F.col("olay_ts").isNotNull() & F.col("tur").isin("satis", "iade", "stok_girisi") & (F.col("adet") > 0)

kusurlu = ham.filter(~gecerli_mi)
temiz = (ham.filter(gecerli_mi).dropDuplicates(ALANLAR)          # birebir aynı olay bir kez sayılır (idempotentlik, H3)
         .withColumn("tr_ts", F.from_utc_timestamp("olay_ts", "Europe/Istanbul"))
         .withColumn("tutar", F.round(F.col("adet") * F.col("birim_fiyat"), 2)))

# ── 3. Yaz: temiz → Delta (tarih bölümlü), kusurlu → karantina ─────────────────────────────────────
if not a.yalniz_olcum:
    temiz.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(TABLO)
    kusurlu.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(KARANTINA)
    n_temiz = spark.read.format("delta").load(TABLO).count()
    n_kusur = spark.read.format("delta").load(KARANTINA).count()
    olcum.yaz("Z10", "temiz_satir", n_temiz, "satır", veri_boyutu=veri)
    olcum.yaz("Z10", "karantina_satir", n_kusur, "satır", veri_boyutu=veri, notu="eksik/boş/geçersiz; atılmadı, ayrıldı")
    bayt, dosya = olcum.klasor_ozeti(spark, TABLO)
    olcum.yaz("Z4", "delta_satis_dosya_sayisi", dosya, "dosya", veri_boyutu=veri,
              notu=f"{bayt} bayt · _delta_log dahil · ort {bayt / max(dosya, 1) / 1e6:.2f} MB")

# ── 4. Boyut tabloları (küçük) + iki toplu soru ────────────────────────────────────────────────────
olay = spark.read.format("delta").load(TABLO)
urun = spark.read.option("header", True).schema("urun_id INT, kategori STRING, marka STRING, birim_maliyet DOUBLE").csv(BOYUT + "urunler.csv")
magaza = spark.read.option("header", True).schema("magaza_id INT, sehir STRING, metrekare INT").csv(BOYUT + "magazalar.csv")

satis, iade = F.col("tur") == "satis", F.col("tur") == "iade"
t1 = (olay.filter(F.col("tur").isin("satis", "iade")).join(urun, "urun_id")
      .groupBy("kategori")
      .agg(F.sum(F.when(satis, F.col("adet"))).alias("satis_adet"),
           F.sum(F.when(iade, F.col("adet"))).alias("iade_adet"),
           F.round(F.sum(F.when(satis, F.col("tutar"))), 2).alias("ciro"),
           F.round(F.sum(F.when(satis, F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet")))), 2).alias("brut_kar"))
      .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satis_adet"), 4))
      .orderBy(F.desc("ciro")))

t2 = (olay.filter(satis).join(magaza, "magaza_id")
      .withColumn("gun_no", ((F.dayofweek("tr_ts") + 5) % 7) + 1)            # 1 = Pazartesi … 7 = Pazar
      .groupBy("magaza_id", "sehir", "metrekare", "gun_no")
      .agg(F.round(F.sum("tutar"), 2).alias("ciro"), F.countDistinct("tarih").alias("gun_sayisi"))
      .withColumn("gunluk_ort_ciro", F.round(F.col("ciro") / F.col("gun_sayisi"), 2))
      .withColumn("m2_basina_gunluk_ciro", F.round(F.col("gunluk_ort_ciro") / F.col("metrekare"), 2)))

# ── 5. explain() → kanit/  (rapor: her Exchange neden orada, PushedFilters, ReadSchema, join stratejisi)
os.makedirs("/kit/kanit", exist_ok=True)
for ad, df in (("t1", t1), ("t2", t2)):
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        df.explain(mode="formatted")
    plan = tampon.getvalue()
    with open(f"/kit/kanit/explain-{ad}-{etiket}.txt", "w", encoding="utf-8") as f:
        f.write(plan)
    print(f"{ad}: {plan.count('Exchange')} satırda 'Exchange' geçiyor · "
          f"{'BroadcastHashJoin' if 'BroadcastHashJoin' in plan else 'SortMergeJoin' if 'SortMergeJoin' in plan else 'join türü: plana bakın'}"
          f" → kanit/explain-{ad}-{etiket}.txt")

# ── 6. Performans ölçümü (Z5) — Spark UI görüntüsünü bu sırada alın: http://localhost:4040 ─────────
for ad, df in (("t1", t1), ("t2", t2)):
    ort, kotu, hepsi = olcum.sure_olc(lambda: olcum.noop(df), a.tekrar)
    olcum.yaz("Z5", f"sorgu_suresi_{ad}_{etiket}", ort, "s", a.tekrar, veri, f"en kötü {kotu} · {hepsi}")

# ── 7. Sonuçları yaz ───────────────────────────────────────────────────────────────────────────────
if not a.yalniz_olcum:
    t1.coalesce(1).write.mode("overwrite").parquet(SONUC + "t1_kategori/")
    t2.coalesce(1).write.mode("overwrite").parquet(SONUC + "t2_magaza_gun/")
    t1.show(20, truncate=False)
    t2.orderBy(F.desc("gunluk_ort_ciro")).show(10, truncate=False)
spark.stop()
