# -*- coding: utf-8 -*-
"""Bağımsız doğrulama (toplu): Spark'ın T1/T2 sonuçlarını ham JSON'dan DuckDB ile YENİDEN hesaplayıp karşılaştırır.
Aynı temizleme kuralı: yedi alan dolu, olay_zamani geçerli, tur geçerli, adet > 0; birebir tekrar bir kez sayılır.

  docker compose exec araclar python analiz/dogrulama_toplu.py
"""
import sys
sys.path.insert(0, "/kit/araclar")
import duckdb
from ortak import S3_ANAHTAR, S3_GIZLI

vt = duckdb.connect()
vt.sql("LOAD httpfs")
vt.sql(f"SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
       f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1'")
vt.sql("SET memory_limit='3GB'")
vt.sql("""CREATE TABLE ham AS SELECT * FROM read_json('s3://ham/satis/*/*.jsonl', format='newline_delimited',
  columns={olay_zamani:'VARCHAR', siparis_id:'VARCHAR', magaza_id:'INTEGER', urun_id:'INTEGER', adet:'INTEGER',
           birim_fiyat:'DOUBLE', tur:'VARCHAR'})""")
GECERLI = ("olay_zamani IS NOT NULL AND siparis_id IS NOT NULL AND magaza_id IS NOT NULL AND urun_id IS NOT NULL "
           "AND adet IS NOT NULL AND birim_fiyat IS NOT NULL AND tur IN ('satis','iade','stok_girisi') AND adet > 0")
vt.sql(f"CREATE TABLE temiz AS SELECT DISTINCT * FROM ham WHERE {GECERLI}")
n_ham = vt.sql("SELECT count(*) FROM ham").fetchone()[0]
n_temiz = vt.sql("SELECT count(*) FROM temiz").fetchone()[0]
n_kusur = vt.sql(f"SELECT count(*) FROM ham WHERE NOT coalesce({GECERLI}, false)").fetchone()[0]
print("BAĞIMSIZ DOĞRULAMA — toplu hat (DuckDB, ham JSON'dan) ↔ Spark sonuçları")
print(f"ham {n_ham} · temiz {n_temiz} · kusurlu {n_kusur}   (Spark: 3000000 · 2988082 · 5986)")

vt.sql("CREATE TABLE urun AS SELECT * FROM read_csv('s3://ham/boyut/satis/urunler.csv', header=true)")
t1d = vt.sql("""SELECT u.kategori,
   sum(CASE WHEN tur='satis' THEN adet END) satis_adet, sum(CASE WHEN tur='iade' THEN adet END) iade_adet,
   sum(CASE WHEN tur='satis' THEN round(adet*birim_fiyat,2) END) ciro
 FROM temiz JOIN urun u USING (urun_id) WHERE tur IN ('satis','iade') GROUP BY 1""").df().set_index("kategori")
t1s = vt.sql("SELECT * FROM read_parquet('s3://islenmis/sonuc/satis/t1_kategori/*.parquet')").df().set_index("kategori")
fark_adet = int((t1d["satis_adet"].astype("int64") - t1s["satis_adet"].astype("int64")).abs().sum()
                + (t1d["iade_adet"].astype("int64") - t1s["iade_adet"].astype("int64")).abs().sum())
fark_ciro = float((t1d["ciro"] - t1s["ciro"]).abs().max())
print(f"T1: {len(t1s)} kategori · adet farkı toplamı {fark_adet} · en büyük ciro farkı {fark_ciro:.2f} TL")

t2d = vt.sql("""SELECT magaza_id, isodow(CAST(replace(olay_zamani,'Z','') AS TIMESTAMP) + INTERVAL 3 HOUR) gun_no,
   sum(round(adet*birim_fiyat,2)) ciro FROM temiz WHERE tur='satis' GROUP BY 1,2""").df().set_index(["magaza_id", "gun_no"]).sort_index()
t2s = vt.sql("SELECT magaza_id, gun_no, ciro FROM read_parquet('s3://islenmis/sonuc/satis/t2_magaza_gun/*.parquet')").df()
t2s = t2s.set_index(["magaza_id", "gun_no"]).sort_index()
print(f"T2: {len(t2s)} satır (DuckDB {len(t2d)}) · en büyük ciro farkı {float((t2d['ciro'] - t2s['ciro']).abs().max()):.2f} TL")

print("\nVERİ KUSURU ÖRNEKLERİ (ham veriden)")
for ad, sql in [("eksik/boş alan", f"SELECT * FROM ham WHERE NOT coalesce({GECERLI}, false) ORDER BY olay_zamani LIMIT 2"),
                ("tekrar (aynı olay iki kez)", "SELECT *, count(*) AS kopya FROM ham GROUP BY ALL HAVING count(*) > 1 ORDER BY olay_zamani LIMIT 2"),
                ("çarpık anahtar (en sık 3 ürün)", "SELECT urun_id, count(*) olay, round(100.0*count(*)/sum(count(*)) OVER (),2) yuzde FROM ham GROUP BY 1 ORDER BY 2 DESC LIMIT 3")]:
    print(f"-- {ad}")
    print(vt.sql(sql).df().to_string(index=False))
