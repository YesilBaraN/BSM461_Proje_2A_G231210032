# -*- coding: utf-8 -*-
"""Şekil 4 — A1 akış sorusu: dakikalık ciro (tüm mağazalar) ve en yoğun 5 mağaza. Girdi: kanit/akis-ciro-<etiket>.csv
  docker compose exec araclar python analiz/grafik_akis.py --etiket w540
Bulgu cümlesi için betik sayıları ekrana basar.
"""
import argparse, csv, os, collections
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
a = ap.parse_args()
KANIT = os.environ.get("KANIT_DIZIN", "/kit/kanit")
toplam, magaza, olay = collections.defaultdict(float), collections.defaultdict(lambda: collections.defaultdict(float)), collections.defaultdict(int)
with open(os.path.join(KANIT, f"akis-ciro-{a.etiket}.csv"), encoding="utf-8") as f:
    for s in csv.DictReader(f):
        t = s["pencere_bas"][11:16]
        toplam[t] += float(s["ciro"]); olay[t] += int(s["olay_sayisi"]); magaza[s["magaza_id"]][t] += float(s["ciro"])
zamanlar = sorted(toplam)
ilk5 = sorted(magaza, key=lambda m: -sum(magaza[m].values()))[:5]
fig, (u, a2) = plt.subplots(2, 1, figsize=(9, 6), sharex=True)
u.plot(zamanlar, [toplam[t] for t in zamanlar], color="#1f77b4")
u.set_ylabel("Dakikalık ciro (TL)"); u.set_title(f"A1 · tüm mağazalar, {a.etiket} koşusu (60 s pencere)")
for m in ilk5:
    a2.plot(zamanlar, [magaza[m].get(t, 0) for t in zamanlar], label=f"mağaza {m}")
a2.set_ylabel("Dakikalık ciro (TL)"); a2.legend(ncol=5, fontsize=8); a2.set_xlabel("Pencere başı (UTC, SS:DD)")
a2.set_xticks(zamanlar[::max(1, len(zamanlar) // 10)])
plt.tight_layout()
yol = os.path.join(KANIT, f"grafik-akis-ciro-{a.etiket}.png"); plt.savefig(yol, dpi=130)
en = max(toplam, key=toplam.get)
print(f"pencere sayısı {len(zamanlar)} · dakikalık ciro ort {sum(toplam.values())/len(zamanlar):,.0f} TL · en yüksek {en} ({toplam[en]:,.0f} TL)")
print("ilk 5 mağaza (toplam ciro):", ", ".join(f"{m}: {sum(magaza[m].values()):,.0f} TL" for m in ilk5))
print("→", yol)
