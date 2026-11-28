# -*- coding: utf-8 -*-
"""Z6 — toplu sonuçları (S3'teki Parquet) MongoDB'ye yükler ve erişim desenlerinin gecikmesini ölçer.

  docker compose --profile servis up -d
  docker compose exec -e MAKINE=<ad> araclar python araclar/mongo_yukle.py

Neden Spark'tan değil buradan? Kitteki Spark'ta MongoDB bağlayıcısı yok; araçlar kapsayıcısında pymongo ve
DuckDB (S3 eklentisi gömülü) hazır. Toplu sonuç küçük olduğu için (onlarca-yüzlerce satır) bu yol yeterli.
Akış sonucunu doğrudan Mongo'ya yazmak isterseniz ARASTIRMA.md §7'deki bağlayıcı satırını
spark-defaults.conf'a ekleyin ve README'de belirtin.

Veri modeli (ÖNERİ — kararı grup verir, gerekçeyi erişim deseni tablosuna dayandırır):
  kategori_ozet   {_id: kategori, satis_adet, iade_adet, ciro, brut_kar, iade_orani}
  magaza_ozet     {_id: magaza_id, sehir, metrekare, gunler: [{gun_no, ciro, gunluk_ort_ciro, ...}]}   ← gömme
Mağaza panosu tek mağazanın 7 gününü birlikte okur → gömme tek okumada getirir; referans 7 okuma isterdi.
Yazma idempotent: _id'ye göre replace_one(upsert=True) → betik iki kez çalışsa da belge sayısı değişmez.
TASLAK: bu ortamda (Docker yok) çalıştırılmadı.
"""
import csv, datetime, os, sys, time

sys.path.insert(0, "/kit/araclar")
import duckdb
from pymongo import MongoClient, ReplaceOne
from ortak import MONGO_ADRES, S3_ANAHTAR, S3_GIZLI

SONUC = "s3://islenmis/sonuc/satis/"
vt = duckdb.connect()
vt.sql("LOAD httpfs")
vt.sql(f"SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
       f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1'")


def oku(alt):
    return vt.sql(f"SELECT * FROM read_parquet('{SONUC}{alt}/*.parquet')").df().to_dict("records")


db = MongoClient(MONGO_ADRES)["satis"]

t1 = oku("t1_kategori")
db.kategori_ozet.bulk_write([ReplaceOne({"_id": r["kategori"]}, {"_id": r["kategori"], **{k: v for k, v in r.items() if k != "kategori"}},
                                        upsert=True) for r in t1])

magazalar = {}
for r in oku("t2_magaza_gun"):
    m = magazalar.setdefault(int(r["magaza_id"]), {"_id": int(r["magaza_id"]), "sehir": r["sehir"],
                                                    "metrekare": int(r["metrekare"]), "gunler": []})
    m["gunler"].append({k: (float(v) if k != "gun_no" else int(v)) for k, v in r.items()
                        if k in ("gun_no", "ciro", "gun_sayisi", "gunluk_ort_ciro", "m2_basina_gunluk_ciro")})
db.magaza_ozet.bulk_write([ReplaceOne({"_id": k}, v, upsert=True) for k, v in magazalar.items()])
print(f"kategori_ozet: {db.kategori_ozet.count_documents({})} belge · magaza_ozet: {db.magaza_ozet.count_documents({})} belge")


# ── Erişim deseni gecikmesi: senaryo kartındaki "Servis sorgusu p99" sınırıyla karşılaştırın ────────
def p99(fonk, tekrar=1000):
    s = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fonk()
        s.append((time.perf_counter() - t0) * 1000)
    s.sort()
    return round(s[len(s) // 2], 3), round(s[int(len(s) * 0.99) - 1], 3)


ornek_magaza = next(iter(magazalar))
desenler = {
    "tek_magaza_haftalik_ozet": lambda: db.magaza_ozet.find_one({"_id": ornek_magaza}),
    "kategori_siralamasi_ciroya_gore": lambda: list(db.kategori_ozet.find().sort("ciro", -1)),
}
dosya = os.environ.get("OLCUM_DOSYA", "/kit/kanit/olcumler.csv")
os.makedirs(os.path.dirname(dosya), exist_ok=True)
yeni = not os.path.exists(dosya) or os.path.getsize(dosya) == 0
with open(dosya, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["tarih", "bilesen", "olcum", "deger", "birim", "tekrar", "veri_boyutu", "makine", "komut_veya_not"])
    for ad, fonk in desenler.items():
        p50, p_99 = p99(fonk)
        print(f"  {ad}: p50 {p50} ms · p99 {p_99} ms")
        w.writerow([datetime.datetime.now().isoformat(timespec="seconds"), "Z6", f"mongo_{ad}_p99", p_99, "ms", 1000,
                    f"{len(t1)} kategori / {len(magazalar)} mağaza", os.environ.get("MAKINE", "BELIRTILMEDI"),
                    f"p50 {p50} ms · aynı makineden, ağ gecikmesi yok — üretimi temsil etmez, raporda belirtin"])
