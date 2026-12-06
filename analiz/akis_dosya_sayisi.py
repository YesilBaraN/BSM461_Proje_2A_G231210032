# -*- coding: utf-8 -*-
"""Akış çıktısındaki küçük dosya ölçümü: her etiket ve tablo için veri (Parquet) dosyası sayısı, toplam boyut, ortalama boyut.
Yalnız S3'te listeleme yapar, hiçbir şey yazmaz ve silmez.

  docker compose exec araclar python analiz/akis_dosya_sayisi.py ayri es540 ybs
"""
import sys
import collections
sys.path.insert(0, "/kit/araclar")
from ortak import s3  # kitin S3 istemcisi

etiketler = sys.argv[1:] or ["ayri"]
c = s3()
print("etiket/tablo · parquet dosyası · toplam MB · ortalama KB · _delta_log dosyası")
for e in etiketler:
    for t in ("ham", "ciro", "stok"):
        n = b = log = 0
        for p in c.get_paginator("list_objects_v2").paginate(Bucket="tablolar", Prefix=f"akis_satis/{e}/{t}/"):
            for o in p.get("Contents", []):
                if "/_delta_log/" in o["Key"]:
                    log += 1
                elif o["Key"].endswith(".parquet"):
                    n += 1
                    b += o["Size"]
        if n or log:
            print(f"{e}/{t} · {n} · {b / 1e6:.1f} · {(b / n / 1e3) if n else 0:.1f} · {log}")
