# -*- coding: utf-8 -*-
"""Bir S3 önekindeki nesneleri listeler (yalnız okur): kesme deneyinden sonra klasörde ne kaldığını kanıtlamak için.
  docker compose exec araclar python araclar/deney/s3_listele.py islenmis _deney/satis_ciplak_parquet/
"""
import sys
sys.path.insert(0, "/kit/araclar")
from ortak import s3

kova, onek = sys.argv[1], sys.argv[2]
n = b = 0
for p in s3().get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
    for o in p.get("Contents", []):
        n += 1
        b += o["Size"]
        if n <= 15:
            print(f"  {o['Key']}  {o['Size']} bayt")
print(f"s3://{kova}/{onek} · nesne {n} · toplam {b} bayt" + (" · (ilk 15 gösterildi)" if n > 15 else ""))
