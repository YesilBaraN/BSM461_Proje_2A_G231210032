# -*- coding: utf-8 -*-
"""Ölçüm yardımcıları — her ölçümü kanit/olcumler.csv dosyasına ekler.

Spark işleri /kit içinde çalışır ve bu klasör bilgisayarınıza bağlıdır; yazılan satır doğrudan
deponuzdaki kanit/olcumler.csv dosyasına düşer. spark-submit is/<iş>.py ile çalışan iş bu dosyayı
`import olcum` ile bulur (betiğin klasörü Python yolundadır).

MAKINE ortam değişkeni: ölçümün alındığı bilgisayar (yönerge her ölçümde makineyi ister).
Örnek:  docker compose exec -e MAKINE=<ad> spark spark-submit is/olcum_bicim.py --sablon satis
OLCUM_DOSYA ortam değişkeni verilirse satırlar o dosyaya yazılır (deneme koşuları için).
"""
import csv, datetime, os, time

DOSYA = os.environ.get("OLCUM_DOSYA", "/kit/kanit/olcumler.csv")
BASLIK = ["tarih", "bilesen", "olcum", "deger", "birim", "tekrar", "veri_boyutu", "makine", "komut_veya_not"]


def yaz(bilesen, olcum, deger, birim, tekrar=1, veri_boyutu="", notu=""):
    os.makedirs(os.path.dirname(DOSYA), exist_ok=True)
    yeni = not os.path.exists(DOSYA) or os.path.getsize(DOSYA) == 0
    with open(DOSYA, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(BASLIK)
        w.writerow([datetime.datetime.now().isoformat(timespec="seconds"), bilesen, olcum, deger, birim,
                    tekrar, veri_boyutu, os.environ.get("MAKINE", "BELIRTILMEDI"), notu])
    print(f"  [ölçüm] {bilesen} · {olcum} = {deger} {birim}  (tekrar {tekrar}) {notu}")


def sure_olc(is_fonk, tekrar=3):
    """is_fonk'u `tekrar` kez çalıştırır; (ortalama, en kötü, tek tek) saniye döndürür."""
    sureler = []
    for _ in range(tekrar):
        t0 = time.time()
        is_fonk()
        sureler.append(round(time.time() - t0, 2))
    return round(sum(sureler) / len(sureler), 2), max(sureler), sureler


def noop(df):
    """Sorguyu sonuna kadar çalıştırır ama hiçbir yere yazmaz: yalnız hesaplama süresi ölçülür."""
    df.write.format("noop").mode("overwrite").save()


def klasor_ozeti(spark, yol):
    """(toplam bayt, dosya sayısı) — S3 (s3a) yolundaki bütün dosyalar; _ ve . ile başlayanlar dahil."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    oz = fs.getContentSummary(p)
    return int(oz.getLength()), int(oz.getFileCount())
