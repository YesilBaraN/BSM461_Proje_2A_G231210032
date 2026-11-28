# -*- coding: utf-8 -*-
"""SENARYO HESAPLAYICI — Z1 (ölçek) ve Z8 (watermark, bölüm sayısı) için zarf arkası hesap.

Yalnızca standart kütüphane kullanır; Docker gerektirmez.

  python araclar/senaryo_hesap.py --grup B231210001 --sablon satis --bayt 135 --parquet-oran 0.18
  python araclar/senaryo_hesap.py --grup B231210001 --sablon satis --watermark 30 120 300 540 600 --pencere 60

--bayt ve --parquet-oran SİZİN ölçtüğünüz sayılardır (Adım 4 ve Adım 6). Vermezseniz hesap o satırı atlar;
tahmini bir sayı uydurmaz. Çıktıdaki her sayı bir HESAPTIR, ölçüm değildir: rapora "hesap" diye yazın,
ölçümle (Adım 11 watermark deneyi) karşılaştırın.

Kayıp modeli (uretici.py'nin akış kipinden okunmuştur):
  geç olayın gecikmesi d ~ Düzgün(30 s, gec_en_fazla_dk × 60 s)
  Spark bir olayı, ait olduğu pencerenin bitişi ≤ (görülen en büyük olay zamanı − watermark) ise atar.
  Sabit pencerede olayın pencere bitişine uzaklığı u ~ Düzgün(0, pencere).  Atılır ⇔ d ≥ watermark + u.
  Watermark yalnızca tetikleme anlarında ilerlediği için gerçek kayıp bu hesabın biraz ALTINDA çıkar.
"""
import argparse, os, sys

BURASI = os.path.dirname(os.path.abspath(__file__))
for aday in (BURASI, "/kit/araclar"):
    if os.path.exists(os.path.join(aday, "grup.py")):
        sys.path.insert(0, aday)
        break
from grup import normalle, senaryo  # noqa: E402  (kitin kendi dosyası)


def kayip_orani(gec_orani, gec_en_fazla_s, watermark_s, pencere_s, adim=2000):
    """Sayıma girmeyen olayların TÜM olaylara oranı (modelden)."""
    alt, ust = 30.0, float(gec_en_fazla_s)
    if ust <= alt:
        return 0.0
    toplam = 0.0
    for i in range(adim):                       # u üzerinden sayısal ortalama
        u = (i + 0.5) / adim * pencere_s
        esik = watermark_s + u                  # d ≥ esik ise atılır
        p = (ust - esik) / (ust - alt)
        toplam += min(1.0, max(0.0, p))
    return gec_orani * toplam / adim


def en_kisa_watermark(gec_orani, gec_en_fazla_s, kayip_siniri, pencere_s):
    """Kayıp sınırını modelde sağlayan en kısa watermark (saniye)."""
    for w in range(0, int(gec_en_fazla_s) + 1):
        if kayip_orani(gec_orani, gec_en_fazla_s, w, pencere_s) <= kayip_siniri:
            return w
    return int(gec_en_fazla_s)


def boyut(b):
    for birim in ("B", "KB", "MB", "GB", "TB", "PB"):
        if b < 1024 or birim == "PB":
            return f"{b:,.1f} {birim}".replace(",", ".")
        b /= 1024


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--grup", required=True)
    ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
    ap.add_argument("--bayt", type=float, default=None, help="olay başına ortalama JSON baytı (ÖLÇÜN)")
    ap.add_argument("--parquet-oran", type=float, default=None, help="Parquet boyutu ÷ JSON boyutu (ÖLÇÜN)")
    ap.add_argument("--watermark", type=int, nargs="*", default=[0, 30, 60, 120, 300, 600], help="saniye")
    ap.add_argument("--pencere", type=int, default=60, help="sabit pencere boyu, saniye")
    ap.add_argument("--bolum-mb-s", type=float, default=10.0,
                    help="bölüm başına hedef yazma hızı, MB/s (VARSAYIM; dersin H10 notundaki sayıyla değiştirin)")
    a = ap.parse_args()

    s = senaryo(a.grup, a.sablon)
    print(f"grup {normalle(a.grup)} · şablon {a.sablon} · senaryo: {s}\n")

    print("Z1 — ÖLÇEK (hesap)")
    print(f"{'kat':>5} {'olay/s ort':>12} {'olay/s tepe':>12} {'olay/gün':>16} {'ham/gün':>12} {'ham/saklama':>14} {'parquet/saklama':>16}")
    for kat in (1, 10, 100):
        hiz = s["hiz"] * kat
        gunluk = hiz * 86_400
        ham_gun = gunluk * a.bayt if a.bayt else None
        ham_top = ham_gun * s["saklama_gun"] if ham_gun else None
        pq = ham_top * a.parquet_oran if (ham_top and a.parquet_oran) else None
        print(f"{kat:>4}x {hiz:>12,} {hiz * s['tepe_carpan']:>12,} {gunluk:>16,} "
              f"{boyut(ham_gun) if ham_gun else '--bayt yok':>12} {boyut(ham_top) if ham_top else '-':>14} "
              f"{boyut(pq) if pq else '-':>16}".replace(",", "."))

    if a.bayt:
        print("\nZ8 — KAFKA BÖLÜM SAYISI (hesap; hedef bölüm hızı bir VARSAYIMDIR)")
        for kat in (1, 10, 100):
            tepe_mb = s["hiz"] * kat * s["tepe_carpan"] * a.bayt / 1e6
            bolum = max(1, -(-tepe_mb // a.bolum_mb_s))
            print(f"{kat:>4}x  tepe {tepe_mb:,.2f} MB/s → en az {int(bolum)} bölüm "
                  f"({a.bolum_mb_s:g} MB/s/bölüm ile). Paralel tüketici sayısı da bölüm sayısını aşamaz.")

    gec_s = s["gec_en_fazla_dk"] * 60
    print(f"\nZ8 — WATERMARK ↔ KAYIP (model; pencere {a.pencere} s, geç oran {s['gec_orani']}, en fazla {gec_s} s)")
    print(f"{'watermark':>10} {'kayıp (tüm olayların)':>24} {'sınır ' + str(s['kayip_siniri']):>14}")
    for w in a.watermark:
        k = kayip_orani(s["gec_orani"], gec_s, w, a.pencere)
        print(f"{w:>8} s {k * 100:>22.3f} % {'UYAR' if k <= s['kayip_siniri'] else 'AŞAR':>14}")
    w_min = en_kisa_watermark(s["gec_orani"], gec_s, s["kayip_siniri"], a.pencere)
    print(f"\nKayıp sınırını modelde sağlayan en kısa watermark: {w_min} s")
    print(f"Uyarı süresi sınırı: {s['uyari_suresi_s']} s")
    if w_min > s["uyari_suresi_s"]:
        print("→ ÇEKİŞME: 'append' kipinde sonuç pencere bitişi + watermark kadar bekler; bu süre uyarı sınırını aşıyor.\n"
              "  Çıkış yolları (birini seçip gerekçelendirin):\n"
              "   a) uyarıyı 'update' kipiyle erken yayınla (sonuç sonradan düzeltilebilir), kesin sayımı 'append' ile geç yaz\n"
              "   b) watermark'ı kısalt, kaybı kabul et (kayıp sınırını aşar)\n"
              "   c) pencereyi küçült / uyarıyı ham olaydan (penceresiz) üret")
    else:
        print("→ Bu kartta watermark ile uyarı süresi çekişmiyor; yine de ölçümle doğrulayın.")
