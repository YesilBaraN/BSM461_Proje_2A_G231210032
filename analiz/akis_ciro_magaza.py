# -*- coding: utf-8 -*-
"""A1 için mağaza başına dakikalık ciro özeti (yalnız CSV okur; Docker gerekmez).
  python3 analiz/akis_ciro_magaza.py > kanit/akis-ciro-magaza-ozet.txt
Girdi: kanit/akis-ciro-w540.csv (analiz/akis_ciro_aktar.py çıktısı). Kararlı dönem: 20:03-20:31 UTC, 29 pencere.
'Ani düşüş' ölçütü raporla aynı: bir önceki dakikaya göre %20'den fazla düşüş (bizim tanımımız).
"""
import collections
import csv
import statistics

BAS, BIT, ESIK = "20:03", "20:31", 20.0
d = collections.defaultdict(dict)
for x in csv.DictReader(open("kanit/akis-ciro-w540.csv", encoding="utf-8")):
    t = x["pencere_bas"][11:16]
    if BAS <= t <= BIT:
        d[int(x["magaza_id"])][t] = float(x["ciro"])
saat = sorted({t for m in d.values() for t in m})
print(f"A1 mağaza başına dakikalık ciro, kararlı dönem {BAS}-{BIT} UTC, pencere {len(saat)}, mağaza {len(d)}")
print(f"ani düşüş ölçütü: önceki dakikaya göre %{ESIK:.0f}'den fazla düşüş")
print("mağaza | ortalama TL/dk | en düşük | en yüksek | en büyük düşüş % | ölçütü aşan dakika")
ort_hepsi, toplam_asan, magaza_asan = [], 0, 0
for m in sorted(d):
    v = [d[m].get(t) for t in saat]
    s = [z for z in v if z is not None]
    dus = [(a - b) / a * 100 for a, b in zip(v, v[1:]) if a and b is not None and a > 0]
    asan = sum(1 for z in dus if z > ESIK)
    toplam_asan += asan
    magaza_asan += 1 if asan else 0
    ort = statistics.mean(s)
    ort_hepsi.append(ort)
    print(f"{m} | {ort:.0f} | {min(s):.0f} | {max(s):.0f} | {max(dus):.1f} | {asan}")
print(f"mağaza ortalamaları: en düşük {min(ort_hepsi):.0f}, en yüksek {max(ort_hepsi):.0f} TL/dk")
print(f"ölçütü aşan mağaza-dakika: {toplam_asan} / {len(d) * (len(saat) - 1)}; en az bir kez aşan mağaza: {magaza_asan} / {len(d)}")
