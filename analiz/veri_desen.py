# -*- coding: utf-8 -*-
"""Veri sözlüğündeki ve stok eşiğindeki iddiaları VERİDEN doğrular (üretici kodundan değil): olay türü dağılımı ve tür başına adet aralığı.
Yalnız okur; temiz kayıtlar üzerinde (yedi alan dolu, tür geçerli, adet > 0; birebir tekrar bir kez).
Girdi: toplu üretimle S3'e yazılan ham JSON (s3://ham/satis/*/*.jsonl).

  docker compose exec araclar python analiz/veri_desen.py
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
n = vt.sql("SELECT count(*) FROM temiz").fetchone()[0]
print(f"VERİDEN DESEN — temiz satır: {n:,}")
print("tür · satır · oran · adet min / ortalama / maks")
for tur, c, mn, ort, mx in vt.sql("SELECT tur, count(*), min(adet), round(avg(adet), 2), max(adet) "
                                  "FROM temiz GROUP BY tur ORDER BY 2 DESC").fetchall():
    print(f"{tur} · {c:,} · %{100 * c / n:.2f} · {mn} / {ort} / {mx}")
