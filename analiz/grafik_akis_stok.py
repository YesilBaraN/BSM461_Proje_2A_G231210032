# -*- coding: utf-8 -*-
"""A2 akış sorusu: anlık stok ve kritik (eşik altı) ürünler. Girdi: kanit/akis-stok-<etiket>.csv (akis_stok_aktar.py üretir)
  docker compose exec araclar python analiz/grafik_akis_stok.py --etiket ayri --esik 20
Bulgu cümlesi için betik sayıları ekrana basar.
"""
import argparse, csv, os, statistics
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--esik", type=int, default=20)
a = ap.parse_args()
KANIT = os.environ.get("KANIT_DIZIN", "/kit/kanit")
urunler = []
with open(os.path.join(KANIT, f"akis-stok-{a.etiket}.csv"), encoding="utf-8") as f:
    for s in csv.DictReader(f):
        urunler.append((int(s["urun_id"]), int(s["stok"])))
stoklar = [s for _, s in urunler]
alt = sorted([u for u in urunler if u[1] < a.esik], key=lambda u: u[1])
fig, (sol, sag) = plt.subplots(1, 2, figsize=(10, 4.2), gridspec_kw={"width_ratios": [3, 2]})
SINIR = 1500                     # birkaç sıcak ürünün stoğu çok büyük; histogramı onlar ezmesin
gorunen = [s for s in stoklar if s <= SINIR]
sol.hist(gorunen, bins=40, color="#9ecae1")
sol.axvline(a.esik, color="#d62728", linestyle="--", label=f"kritik eşik ({a.esik})")
sol.set_xlabel(f"Ürün başına stok (adet); {len(stoklar) - len(gorunen)} ürün > {SINIR} gösterilmedi"); sol.set_ylabel("Ürün sayısı"); sol.legend()
sol.set_title(f"A2 · {len(urunler)} ürünün stoğu ({a.etiket} koşusu)")
etiket = [f"ürün {u}" for u, _ in alt]
sag.barh(etiket[::-1], [s for _, s in alt][::-1], color="#d62728")
sag.axvline(a.esik, color="k", linestyle="--", linewidth=0.8)
sag.set_xlabel("Stok (adet)"); sag.set_title(f"Eşik altı {len(alt)} ürün")
sag.tick_params(axis="y", labelsize=6)
plt.tight_layout()
yol = os.path.join(KANIT, f"grafik-akis-stok-{a.etiket}.png"); plt.savefig(yol, dpi=130)
print(f"ürün {len(urunler)} · eşik ({a.esik}) altı {len(alt)} · negatif {sum(1 for s in stoklar if s < 0)} · "
      f"medyan {statistics.median(stoklar):,.0f} · en düşük {min(stoklar)} · en yüksek {max(stoklar)} · "
      f"histogramda gösterilmeyen (> {SINIR}): {len(stoklar) - len(gorunen)} ürün")
print("→", yol)
