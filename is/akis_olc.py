# -*- coding: utf-8 -*-
"""Z8 DENEY ÖLÇÜMÜ — akış koşusu bittikten sonra çıktı tablolarını sayar (toplu okuma).

  docker compose exec -e MAKINE=<ad> spark spark-submit is/akis_olc.py --etiket kart \
      --gonderilen 180000 --watermark-s 300 --pencere-s 60

--gonderilen : üreticinin son satırında yazdığı "✓ toplam N olay" (tekrarlar bu sayıya dahil değil).
Ölçtükleri (kanit/olcumler.csv):
  • ham tablosuna düşen olay, farklı (siparis_id, olay_zamani) sayısı → tekrar eden olay
  • üreticinin gönderdiğinden eksik/fazla (kusurlu kayıt ve tekrar farkı)
  • gecikmesi 30 s'yi aşan ("geç") olay sayısı ve oranı; gecikmenin p50 / p95 / en büyüğü
  • ciro tablosundaki olay_sayisi toplamı → watermark yüzünden sayıma girmeyen olay = tekil − sayılan
Modelin öngördüğü kayıp: araclar/senaryo_hesap.py (kanit/z8-model-hesap.txt).
"""
import argparse
from pyspark.sql import SparkSession, functions as F
import olcum

ap = argparse.ArgumentParser(description="Z8 akış koşusu çıktı tablolarını (ham, ciro, stok) toplu okuyarak ölçer.")
ap.add_argument("--etiket", required=True, help="Ölçülecek akış deneyinin etiket adı")
ap.add_argument("--gonderilen", type=int, default=None, help="Üreticinin gönderdiği toplam benzersiz olay sayısı")
ap.add_argument("--watermark-s", type=int, default=None, help="Deneyde kullanılan watermark süresi (saniye)")
ap.add_argument("--pencere-s", type=int, default=None, help="Deneyde kullanılan ciro pencere süresi (saniye)")
a = ap.parse_args()

KOK = f"s3a://tablolar/akis_satis/{a.etiket}"
spark = SparkSession.builder.appName(f"akis-olc-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
B, kosu = "Z8", f"etiket={a.etiket} watermark={a.watermark_s}s pencere={a.pencere_s}s"

# 1) Ham tablo ölçümü: toplam olay, tekil olay, tekrar ve 30 sn üzeri gecikme dağılımı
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

# 2) A1 ciro tablosu: watermark nedeniyle pencere dışı kalarak sayıma girmeyen olay hesabı
try:
    sayilan = spark.read.format("delta").load(f"{KOK}/ciro").agg(F.sum("olay_sayisi")).first()[0] or 0
    kacan = o["tekil"] - sayilan
    olcum.yaz(B, "pencerede_sayilan_olay", sayilan, "olay", notu=kosu)
    olcum.yaz(B, "sayima_girmeyen_olay", kacan, "olay",
              notu=f"tekil − sayılan · oran {kacan / max(o['tekil'], 1):.4f} · kayıp sınırınızla karşılaştırın · {kosu}")
except Exception as hata:                                        # noqa: BLE001
    print("ciro tablosu okunamadı:", type(hata).__name__)

# 3) A2 stok tablosu: takip edilen, kritik eşik altı ve negatif stoklu ürün sayıları
try:
    s = spark.read.format("delta").load(f"{KOK}/stok")
    olcum.yaz(B, "stok_izlenen_urun", s.count(), "ürün", notu=kosu)
    olcum.yaz(B, "stok_kritik_urun", s.filter("kritik").count(), "ürün", notu=kosu)
    olcum.yaz(B, "stok_negatif_urun", s.filter("stok < 0").count(), "ürün", notu="negatif stok: veri mi kusurlu, model mi? yazın")
except Exception as hata:                                        # noqa: BLE001
    print("stok tablosu okunamadı:", type(hata).__name__)
spark.stop()
