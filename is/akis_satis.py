# -*- coding: utf-8 -*-
"""ŞABLON 2 (satış/stok) AKIŞ HATTI — Z8.

  Kafka 'satislar' → ayrıştır → kusurluyu ayır → tekilleştir → üç sorgu → Delta (S3)

Üç sorgu, üçünün de ayrı checkpoint'i var:
  ham    Her geçerli olayı olduğu gibi Delta'ya ekler (islem_zamani ile). Watermark'tan BAĞIMSIZ sayaç:
         "kaç olay geldi, kaçı geç geldi" buradan ölçülür (watermark deneyinin paydası). Tekrarlar durur.
  ciro   A1 · Mağaza başına pencereli ciro ve olay sayısı.
  stok   A2 · Ürün başına anlık stok = başlangıç + girişler + iadeler − satışlar; eşiğin altına düşenler.

Çalıştırma (konu önceden oluşturulmuş olmalı; üretici ayrı terminalde — bkz. README):
  docker compose exec spark spark-submit is/akis_satis.py --etiket demo --watermark-s 540 --pencere-s 60 --baslangic latest
  docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 300

Teslim garantisi (etkin olarak tam bir kez; kanıt: kanit/kirilma-deneyi-yeniden-baslatma.txt):
  • Kaynak: Kafka ofsetleri checkpoint'te → yeniden başlayınca kaldığı yerden (tek başına: en az bir kez).
  • Tekrar: üretici bazı olayları iki kez gönderir → (siparis_id, olay_zamani) ile watermark içinde ayıklanır.
    siparis_id tek başına anahtar olamaz: üretici her başlatıldığında S000000001'den yeniden sayar.
  • Yazma: 'ham' Delta'ya ekler (her mikro-yığın tek atomik commit). 'ciro' ve 'stok' foreachBatch içinde
    MERGE yapar: anahtara göre üzerine yazar → aynı yığın yeniden işlense de sonuç değişmez.

Sınır: tekilleştirme adımı watermark kullandığı için watermark'tan geç olaylar 'ciro' ve 'stok' sonuçlarına girmez.
Seçenekler: --maks-ofset (yığın sınırı), --durum-gunlugu (durum satırı ve belleği), --tekil yazarken.
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--watermark-s", type=int, default=120)
ap.add_argument("--pencere-s", type=int, default=60)
ap.add_argument("--tetik-s", type=int, default=10)
ap.add_argument("--esik", type=int, default=20, help="kritik stok eşiği (adet) — gerekçesini siz yazın")
ap.add_argument("--tekil", default="akis", choices=["akis", "yazarken"])
ap.add_argument("--sorgular", nargs="+", default=["ham", "ciro", "stok"], choices=["ham", "ciro", "stok"])
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"],
                help="yalnız İLK çalıştırmada geçerli; checkpoint varsa oradan devam eder")
ap.add_argument("--etiket", default="varsayilan", help="deney adı: çıktı ve checkpoint yolları buna göre ayrılır")
ap.add_argument("--maks-ofset", type=int, default=None,
                help="her tetikte en fazla bu kadar Kafka mesajı oku (maxOffsetsPerTrigger). Vermezsen sınırsız: "
                     "biriken lag tek yığında okunur → bellek yetmezse OOM (kanit/kirilma-deneyi-tepe-yuk-6000*.txt)")
ap.add_argument("--durum-gunlugu", type=int, default=0,
                help="saniye; >0 ise her bu kadar saniyede her sorgunun durum (state) satır sayısını ve belleğini yazar")
a = ap.parse_args()

KOK = f"s3a://tablolar/akis_satis/{a.etiket}"
CP = f"s3a://islenmis/_checkpoint/akis_satis/{a.etiket}"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = SparkSession.builder.appName(f"akis-satis-{a.etiket}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

_okuyucu = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", "satislar")
            .option("startingOffsets", a.baslangic)
            .option("failOnDataLoss", "true"))    # Kafka veriyi sildiyse sessizce atlama; dur ve haber ver
if a.maks_ofset:
    _okuyucu = _okuyucu.option("maxOffsetsPerTrigger", a.maks_ofset)
ham = _okuyucu.load()

# Kafka'dan gelen ham JSON yükünü şemaya göre ayrıştır ve olay gecikmesini hesapla
olay = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                   F.col("timestamp").alias("islem_zamani"), "partition", "offset")
        .select("o.*", "islem_zamani", "partition", "offset")
        .withColumn("olay_ts", F.to_timestamp("olay_zamani"))
        .withColumn("gecikme_s", F.col("islem_zamani").cast("double") - F.col("olay_ts").cast("double")))

gecerli = olay.filter(F.col("olay_ts").isNotNull() & F.col("siparis_id").isNotNull() & F.col("urun_id").isNotNull()
                      & F.col("magaza_id").isNotNull() & F.col("adet").isNotNull() & F.col("birim_fiyat").isNotNull()
                      & F.col("tur").isin("satis", "iade", "stok_girisi"))
# Kusurlu akış kayıtları sonuçlara alınmaz; sayıları üreticinin "gönderilen" sayısı ile ham tablosunun tekil
# olay sayısı farkından ölçülür (akis_olc.py: tekil_eksi_gonderilen). Ayrı bir akış karantinası tutulmaz.

# Geç gelen olay sınırını belirle ve watermark penceresi içinde mükerrer kayıtları ayıkla
su_isaretli = gecerli.withWatermark("olay_ts", f"{a.watermark_s} seconds")
tekil = su_isaretli.dropDuplicatesWithinWatermark(["siparis_id", "olay_zamani"]) if a.tekil == "akis" else su_isaretli


def merge_yazici(yol, anahtarlar):
    """foreachBatch: yığını hedef Delta tablosuna anahtara göre üzerine yazar (idempotent)."""
    kosul = " AND ".join(f"t.{k} <=> s.{k}" for k in anahtarlar)

    def yaz(yigin, yigin_no):
        if yigin.rdd.isEmpty():
            return
        # Tablo yalnız işlem günlüğü (_delta_log) GERÇEKTEN yoksa oluşturulur. Geçici bir okuma hatasında üzerine yazmak,
        # update kipinde yalnız değişen satırları taşıyan yığınla bütün tabloyu ezerdi; bu yüzden hata yutulmaz.
        s = yigin.sparkSession
        gunluk = s._jvm.org.apache.hadoop.fs.Path(yol + "/_delta_log")
        if not gunluk.getFileSystem(s._jsc.hadoopConfiguration()).exists(gunluk):
            yigin.write.format("delta").mode("overwrite").save(yol)
            return
        yigin.createOrReplaceTempView("_yigin")
        yigin.sparkSession.sql(f"MERGE INTO delta.`{yol}` t USING _yigin s ON {kosul} "
                               "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    return yaz


sorgular = []

if "ham" in a.sorgular:                                       # watermark'tan bağımsız sayaç ve arşiv
    sorgular.append(gecerli.writeStream.format("delta").outputMode("append")
                    .option("checkpointLocation", f"{CP}/ham").trigger(processingTime=f"{a.tetik_s} seconds")
                    .start(f"{KOK}/ham"))

if "ciro" in a.sorgular:                                      # A1
    ciro = (tekil.groupBy(F.window("olay_ts", f"{a.pencere_s} seconds"), "magaza_id")
            .agg(F.round(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0)), 2).alias("ciro"),
                 F.count("*").alias("olay_sayisi"))
            .select(F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"),
                    "magaza_id", "ciro", "olay_sayisi"))
    sorgular.append(ciro.writeStream.outputMode("update")     # update: uyarı beklemeden çıkar, sonra düzeltilir
                    .foreachBatch(merge_yazici(f"{KOK}/ciro", ["pencere_bas", "magaza_id"]))
                    .option("checkpointLocation", f"{CP}/ciro").trigger(processingTime=f"{a.tetik_s} seconds").start())

if "stok" in a.sorgular:                                      # A2
    baslangic = (spark.read.option("header", True).schema("urun_id INT, baslangic_stok INT")
                 .csv("s3a://ham/satis_baslangic_stok.csv"))
    degisim = F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))      # iade ve giriş: +
    hareket = (tekil.groupBy("urun_id")
               .agg(F.sum(degisim).alias("net_degisim"), F.max("olay_ts").alias("son_olay"), F.count("*").alias("hareket")))

    def stok_yaz(yigin, yigin_no):
        # Başlangıç stoğu küçük tablo olduğu için broadcast join ile dağıtılır
        durum = (yigin.join(F.broadcast(baslangic), "urun_id", "left")
                 .withColumn("stok", F.coalesce(F.col("baslangic_stok"), F.lit(0)) + F.col("net_degisim"))
                 .withColumn("kritik", F.col("stok") < a.esik))
        merge_yazici(f"{KOK}/stok", ["urun_id"])(durum, yigin_no)
        kritik = durum.filter("kritik").orderBy("stok").limit(10).collect()
        if kritik:
            print(f"[yığın {yigin_no}] eşik {a.esik} altı ürünler:", [(r['urun_id'], r['stok']) for r in kritik])

    sorgular.append(hareket.writeStream.outputMode("update").foreachBatch(stok_yaz)
                    .option("checkpointLocation", f"{CP}/stok").trigger(processingTime=f"{a.tetik_s} seconds").start())

print(f"çalışan sorgular: {a.sorgular} · watermark {a.watermark_s} s · pencere {a.pencere_s} s · tetik {a.tetik_s} s "
      f"· çıktı {KOK} · Spark UI: http://localhost:4040 (Structured Streaming sekmesi)")
if a.durum_gunlugu > 0:                                       # watermark büyüdükçe durum ne kadar büyüyor?
    import time
    adlar = [s for s in ("ham", "ciro", "stok") if s in a.sorgular]     # sorgular listesiyle aynı sıra
    baslama = time.time()
    while not spark.streams.awaitAnyTermination(a.durum_gunlugu):
        for ad, q in zip(adlar, sorgular):
            ilerleme = q.lastProgress
            islecler = (ilerleme or {}).get("stateOperators") or []
            if islecler:
                print(f"DURUM t={int(time.time() - baslama)} sorgu={ad} "
                      f"satir={sum(o['numRowsTotal'] for o in islecler)} "
                      f"bellek_bayt={sum(o['memoryUsedBytes'] for o in islecler)} "
                      f"watermark={ilerleme.get('eventTime', {}).get('watermark')}", flush=True)
else:
    spark.streams.awaitAnyTermination()
