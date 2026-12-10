# -*- coding: utf-8 -*-
"""Z4: nesne deposunda bir öneki listelemenin süresi (yalnız okur). Dosya sayısı arttıkça LIST çağrıları artar.
  docker compose exec -T araclar python araclar/deney/s3_liste_suresi.py > kanit/z4-liste-suresi.txt
Her önek 5 kez listelenir; ortalama ve tek istekte en fazla 1000 nesne (S3 sınırı) nedeniyle gereken çağrı sayısı yazılır.
"""
import sys
import time
sys.path.insert(0, "/kit/araclar")
from ortak import s3

ONEKLER = [("ham", "satis/"), ("tablolar", "satis/"), ("tablolar", "satis/_delta_log/")]
TEKRAR = 5
c = s3()
print("Z4 liste süresi (tekrar: %d, makine: BARAN-16GB)" % TEKRAR)
for kova, onek in ONEKLER:
    sureler, nesne, cagri = [], 0, 0
    for _ in range(TEKRAR):
        t = time.perf_counter()
        n = k = 0
        for p in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
            k += 1
            n += len(p.get("Contents", []))
        sureler.append(time.perf_counter() - t)
        nesne, cagri = n, k
    ort = sum(sureler) / len(sureler) * 1000
    print(f"s3://{kova}/{onek}  nesne={nesne}  LIST_cagrisi={cagri}  ortalama_ms={ort:.1f}  en_az_ms={min(sureler)*1000:.1f}  en_cok_ms={max(sureler)*1000:.1f}")
