# -*- coding: utf-8 -*-
"""Şekil 1 (Z0) — omurga şeması. Kutulardaki ürün/sürümler docker-compose.yml ve araclar/Dockerfile'dan alınmıştır.
Oklar üzerindeki numaralar rapordaki Tablo 1 (garanti tablosu) satırlarıdır.

  docker compose exec araclar python analiz/sekil_omurga.py        →  kanit/sekil1-omurga.png
"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

KANIT = os.environ.get("KANIT_DIZIN", "/kit/kanit")
fig, ax = plt.subplots(figsize=(14, 6.6))
ax.set_xlim(0, 14); ax.set_ylim(0, 6.6); ax.axis("off")

RENK = {"uretici": "#dbe9f6", "kafka": "#fde8cf", "spark": "#e6f2d9", "depo": "#efe0f3", "servis": "#f9dede", "pano": "#e9e9e9"}


def kutu(x, y, w, h, baslik, satirlar, renk):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.03,rounding_size=0.12", fc=RENK[renk], ec="#444", lw=1.2))
    ax.text(x + w / 2, y + h - 0.2, baslik, ha="center", va="top", fontsize=10.5, fontweight="bold")
    ax.text(x + w / 2, y + h - 0.55, "\n".join(satirlar), ha="center", va="top", fontsize=8.6, linespacing=1.35)


def ok(x1, y1, x2, y2, no, stil="-", ofset=(0, 0.14)):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="-|>", lw=1.6, color="#222", ls=stil))
    ax.text((x1 + x2) / 2 + ofset[0], (y1 + y2) / 2 + ofset[1], no, ha="center", va="bottom", fontsize=10, fontweight="bold",
            bbox=dict(boxstyle="circle,pad=0.12", fc="white", ec="#222", lw=0.9))


W, H = 2.35, 1.5
# AKIŞ şeridi (üst)
ax.text(0.2, 6.25, "AKIŞ HATTI (Z8)", fontsize=10, fontweight="bold", color="#555")
kutu(0.2, 4.3, W, H, "Üretici (akış)", ["uretici.py · Python 3.12", "confluent-kafka 2.6.1", "acks=all, idempotent", "olay: JSON"], "uretici")
kutu(3.1, 4.3, W, H, "Apache Kafka 4.0.0", ["KRaft, tek düğüm, RF=1", "konu: satislar", "3 bölüm · anahtar urun_id"], "kafka")
kutu(6.0, 4.3, W, H, "Spark 3.5.3", ["Structured Streaming (local)", "ham · ciro (60 s pencere)", "stok · watermark 540 s", "update + foreachBatch MERGE"], "spark")
ok(0.2 + W, 5.05, 3.1, 5.05, "①")
ok(3.1 + W, 5.05, 6.0, 5.05, "②")

# TOPLU şeridi (alt)
ax.text(0.2, 2.45, "TOPLU HAT (Z5)", fontsize=10, fontweight="bold", color="#555")
kutu(0.2, 0.55, W, H, "Üretici (toplu)", ["uretici.py --toplu", "3 M olay · 14 gün", "JSONL (~154 bayt/olay)"], "uretici")
kutu(3.1, 0.55, W, H, "SeaweedFS 4.48 (S3)", ["kova: ham", "satis/tarih=…/*.jsonl", "boyut/…csv (500 ürün, 20 mağaza)"], "depo")
kutu(6.0, 0.55, W, H, "Spark 3.5.3", ["batch (local, 1 GB sürücü)", "kalite → join → T1, T2", "broadcast join · shuffle 8"], "spark")
ok(0.2 + W, 1.3, 3.1, 1.3, "④")
ok(3.1 + W, 1.3, 6.0, 1.3, "⑤", ofset=(0, 0.14))

# DEPO (orta sağ)
kutu(8.95, 2.45, 2.5, 1.9, "SeaweedFS 4.48 (S3)", ["Delta Lake 3.2.1 / Parquet", "kova: tablolar · islenmis", "snappy · atomik commit", "(tek düğüm, çoğaltma yok)"], "depo")
ok(6.0 + W, 5.05, 9.9, 4.35, "③", ofset=(-0.25, 0.1))
ok(6.0 + W, 1.3, 9.9, 2.45, "⑤", ofset=(-0.2, -0.02))

# SERVİS ve PANO (sağ)
kutu(11.85, 3.85, 2.0, 1.5, "MongoDB 7.0", ["pymongo 4.10.1", "magaza_ozet (20)", "kategori_ozet (8)"], "servis")
kutu(11.85, 0.95, 2.0, 1.5, "Pano (Python)", ["matplotlib 3.9.2", "DuckDB 1.1.3 (S3 okur)", "kanit/grafik-*.png"], "pano")
ok(8.95 + 2.5, 3.7, 11.85, 4.4, "⑥", ofset=(-0.05, 0.1))
ok(12.85, 3.85, 12.85, 2.45, "⑦", ofset=(0.3, -0.1))
ax.annotate("", xy=(11.85, 1.7), xytext=(10.7, 2.45), arrowprops=dict(arrowstyle="-|>", lw=1.2, color="#666", ls="--"))
ax.text(10.55, 1.75, "okuma", fontsize=8, color="#555", ha="center")

ax.text(7.0, 0.1, "Tek bilgisayar, Docker Compose (proje bsm461) · numaralar rapordaki Tablo 1 satırlarıdır", ha="center", fontsize=8.5, color="#444")
plt.tight_layout()
yol = os.path.join(KANIT, "sekil1-omurga.png")
plt.savefig(yol, dpi=140)
print("→", yol)
