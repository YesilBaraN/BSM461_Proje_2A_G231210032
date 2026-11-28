# -*- coding: utf-8 -*-
"""Z10 — iki toplu sorunun grafikleri (Şablon 2). Sonuç Parquet'lerini S3'ten okur, PNG'leri kanit/ altına yazar.

Araçlar kapsayıcısında matplotlib YOK. İki yoldan biri (hangisini seçtiyseniz README'ye yazın):
  a) kalıcı:  araclar/Dockerfile'daki pip satırına  matplotlib==3.9.2  ekleyin →  docker compose build araclar && docker compose up -d
  b) geçici:  docker compose exec araclar pip install matplotlib      (kapsayıcı yeniden oluşunca gider)
Sonra:
  docker compose exec araclar python analiz/grafikler.py

Her grafiğin altına rapora BİR CÜMLELİK bulgu yazılır; betik sayıları ekrana basar ki cümleyi sayıyla kurun.
Bulguyu üreticinin kodundan değil bu çıktıdan yazın.
TASLAK: bu ortamda (Docker yok) çalıştırılmadı.
"""
import os, sys
sys.path.insert(0, "/kit/araclar")
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from ortak import S3_ANAHTAR, S3_GIZLI

KANIT = os.environ.get("KANIT_DIZIN", "/kit/kanit")
SONUC = "s3://islenmis/sonuc/satis/"
vt = duckdb.connect()
vt.sql("LOAD httpfs")
vt.sql(f"SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
       f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'; SET s3_region='us-east-1'")
GUN = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]

# ── Grafik 1 · T1: kategori bazında ciro ve iade oranı ─────────────────────────────────────────────
t1 = vt.sql(f"SELECT * FROM read_parquet('{SONUC}t1_kategori/*.parquet') ORDER BY ciro DESC").df()
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.bar(t1["kategori"], t1["ciro"] / 1e6, color="#3b6ea5")
ax.set_ylabel("Ciro (milyon TL)")
ax.set_title("Şekil 6. Kategori bazında ciro (sütun) ve iade oranı (çizgi)")
ax2 = ax.twinx()
ax2.plot(t1["kategori"], t1["iade_orani"] * 100, color="#c0392b", marker="o")
ax2.set_ylabel("İade oranı (%)")
ax2.set_ylim(bottom=0)
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-t1-kategori.png"), dpi=160)
print(t1.to_string(index=False))
print(f"→ en yüksek ciro: {t1.iloc[0]['kategori']} · en yüksek iade oranı: "
      f"{t1.sort_values('iade_orani').iloc[-1]['kategori']} (%{t1['iade_orani'].max() * 100:.2f})\n")

# ── Grafik 2 · T2: haftanın gününe göre ortalama günlük ciro (bütün mağazalar) + mağaza sıralaması ─
t2 = vt.sql(f"SELECT * FROM read_parquet('{SONUC}t2_magaza_gun/*.parquet')").df()
gunluk = t2.groupby("gun_no")["gunluk_ort_ciro"].sum().reindex(range(1, 8))
magaza = (t2.groupby(["magaza_id", "sehir", "metrekare"])["ciro"].sum().reset_index().sort_values("ciro", ascending=False))
fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4.5))
a1.bar(GUN, gunluk.values / 1e6, color="#3b6ea5")
a1.set_ylabel("Ortalama günlük ciro (milyon TL)")
a1.set_title("Şekil 7-a. Haftanın gününe göre ciro")
a2.bar(magaza["magaza_id"].astype(str), magaza["ciro"] / 1e6, color="#6a9f58")
a2.set_xlabel("Mağaza")
a2.set_ylabel("Toplam ciro (milyon TL)")
a2.set_title("Şekil 7-b. Mağaza karşılaştırması")
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-t2-magaza-gun.png"), dpi=160)
print(gunluk.round(0).to_string())
print(f"→ en yoğun gün: {GUN[int(gunluk.idxmax()) - 1]} (hafta içi ortalamasının "
      f"{gunluk.max() / gunluk.loc[1:4].mean():.2f} katı)")
print(magaza.head(6).to_string(index=False))
print(f"→ ilk iki mağaza toplam cironun %{100 * magaza['ciro'].head(2).sum() / magaza['ciro'].sum():.1f}'i")
