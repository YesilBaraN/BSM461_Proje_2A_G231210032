# -*- coding: utf-8 -*-
"""Z8 DENEY ÖLÇÜMÜ — akış koşusu bittikten sonra çıktı tablolarını sayar (toplu okuma).

  docker compose exec -e MAKINE=<ad> spark spark-submit is/akis_olc.py --etiket gec015 \
      --gonderilen 30000 --watermark-s 120 --pencere-s 60

--gonderilen : üreticinin son satırında yazdığı "✓ toplam N olay" (tekrarlar bu sayıya DAHİL DEĞİL).
Ölçtükleri (kanit/olcumler.csv):
  • ham tablosuna düşen olay, farklı (siparis_id, olay_zamani) sayısı → tekrar eden olay
  • üreticinin gönderdiğinden eksik/fazla (kusurlu kayıt + tekrar farkını açıklamak sizin işiniz)
  • gecikmesi 30 s'yi aşan ("geç") olay sayısı ve oranı; gecikmenin p50 / p95 / en büyüğü
  • ciro tablosundaki olay_sayisi toplamı → watermark yüzünden SAYIMA GİRMEYEN olay = tekil − sayılan
  • modelin öngördüğü kayıp (senaryo_hesap.py) ile karşılaştırmak için aynı satıra not
Watermark deneyi: aynı süre ve hızla iki koşu (--etiket farklı), biri kartınızdaki oranla, biri
--gec-orani 0.3 ile; ikisini de bu betikle ölçün.
TASLAK: bu ortamda (Docker yok) çalıştırılmadı.
"""
import argparse
from pyspark.sql import SparkSession, functions as F
import olcum

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--gonderilen", type=int, default=None)
ap.add_argument("--watermark-s", type=int, default=None)
ap.add_argument("--pencere-s", type=int, default=None)
a = ap.parse_args()

KOK = f"s3a://tablolar/akis_satis/{a.etiket}"
spark = SparkSession.builder.appName(f"akis-olc-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
B, kosu = "Z8", f"etiket={a.etiket} watermark={a.watermark_s}s pencere={a.pencere_s}s"

ham = spark.read.format("delta").load(f"{KOK}/ham")
o = ham.agg(F.count("*").alias("n"),
            F.countDistinct("siparis_id", "olay_zamani").alias("tekil"),
            F.sum((F.col("gecikme_s") > 30).cast("int")).alias("gec"),
            F.expr("percentile_approx(gecikme_s, 0.5)").alias("p50"),
            F.expr("percentile_approx(gecikme_s, 0.95)").alias("p95"),
            F.max("gecikme_s").alias("enb")).first()
olcum.yaz(B, "ham_gelen_olay", o["n"], "olay", notu=kosu)
olcum.yaz(B, "tekil_olay", o["tekil"], "olay", notu=kosu)
olcum.yaz(B, "tekrar_eden_olay", o["n"] - o["tekil"], "olay", notu=kosu)
olcum.yaz(B, "gec_olay", o["gec"], "olay", notu=f"gecikme > 30 s · oran {o['gec'] / max(o['n'], 1):.4f} · {kosu}")
olcum.yaz(B, "gecikme_p50_p95_enb", f"{o['p50']:.1f} / {o['p95']:.1f} / {o['enb']:.1f}", "s", notu=kosu)
if a.gonderilen is not None:
    olcum.yaz(B, "uretici_gonderilen", a.gonderilen, "olay", notu="üretici çıktısı; tekrarlar dahil değil")
    olcum.yaz(B, "tekil_eksi_gonderilen", o["tekil"] - a.gonderilen, "olay",
              notu="negatif: kusurlu kayıt elendi ya da olay kayboldu · pozitif: açıklayın")

try:
    sayilan = spark.read.format("delta").load(f"{KOK}/ciro").agg(F.sum("olay_sayisi")).first()[0] or 0
    kacan = o["tekil"] - sayilan
    olcum.yaz(B, "pencerede_sayilan_olay", sayilan, "olay", notu=kosu)
    olcum.yaz(B, "sayima_girmeyen_olay", kacan, "olay",
              notu=f"tekil − sayılan · oran {kacan / max(o['tekil'], 1):.4f} · kayıp sınırınızla karşılaştırın · {kosu}")
except Exception as hata:                                        # noqa: BLE001
    print("ciro tablosu okunamadı:", type(hata).__name__)

try:
    s = spark.read.format("delta").load(f"{KOK}/stok")
    olcum.yaz(B, "stok_izlenen_urun", s.count(), "ürün", notu=kosu)
    olcum.yaz(B, "stok_kritik_urun", s.filter("kritik").count(), "ürün", notu=kosu)
    olcum.yaz(B, "stok_negatif_urun", s.filter("stok < 0").count(), "ürün", notu="negatif stok: veri mi kusurlu, model mi? yazın")
except Exception as hata:                                        # noqa: BLE001
    print("stok tablosu okunamadı:", type(hata).__name__)
spark.stop()
