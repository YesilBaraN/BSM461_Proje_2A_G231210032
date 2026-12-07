# -*- coding: utf-8 -*-
"""Z11 · tepe yük deneyi için gecikme (lag) örnekleyici.

Akış işinin 'ham' sorgusunun checkpoint'indeki SON TAMAMLANAN yığının ofsetini (commits/N varsa offsets/N)
Kafka'nın uç ofsetiyle karşılaştırır: lag = Kafka'daki toplam − işlenmiş toplam (mesaj sayısı).
Lag sürekli büyüyorsa hat girişe yetişemiyor demektir.

  docker compose exec araclar python araclar/akis_lag.py --etiket tepe --sure 600 --aralik 15
Çıktı satırı: <saniye>  kafka=<N>  islenen=<N>  lag=<N>
"""
import argparse, json, sys, time

sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA, s3  # noqa: E402
from confluent_kafka import Consumer, TopicPartition  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--konu", default="satislar")
ap.add_argument("--sure", type=int, default=600)
ap.add_argument("--aralik", type=int, default=15)
a = ap.parse_args()

istemci = s3()
tuketici = Consumer({"bootstrap.servers": KAFKA, "group.id": "lag-olcer", "enable.auto.commit": False})
CP = f"_checkpoint/akis_satis/{a.etiket}/ham/"


def numaralar(onek):
    """Checkpoint dizinindeki sayısal yığın (batch) numaralarını listeler."""
    n = []
    for p in istemci.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix=CP + onek):
        for o in p.get("Contents", []):
            ad = o["Key"].rsplit("/", 1)[-1]
            if ad.isdigit():
                n.append(int(ad))
    return n


def islenen():
    """En son tamamlanan (commit edilen) yığındaki toplam işlenmiş ofset sayısını döndürür."""
    tamam = numaralar("commits/")
    if not tamam:
        return 0
    govde = istemci.get_object(Bucket="islenmis", Key=f"{CP}offsets/{max(tamam)}")["Body"].read().decode()
    # Spark offset dosyasının son satırı bölüm bazlı JSON ofset haritasını içerir
    ofsetler = json.loads(govde.strip().splitlines()[-1])[a.konu]
    return sum(ofsetler.values())


def kafka_uc():
    """Konudaki tüm bölümlerin high-watermark ofsetlerini toplayarak üretilen toplam mesajı verir."""
    meta = tuketici.list_topics(a.konu, timeout=10).topics[a.konu]
    toplam = 0
    for p in meta.partitions:
        _, hi = tuketici.get_watermark_offsets(TopicPartition(a.konu, p), timeout=10)
        toplam += hi
    return toplam


bas = time.time()
while time.time() - bas < a.sure:
    try:
        k, i = kafka_uc(), islenen()
        print(f"{int(time.time() - bas):5d} s  kafka={k}  islenen={i}  lag={k - i}", flush=True)
    except Exception as e:  # Kafka kapalıyken de örneklemeye devam et
        print(f"{int(time.time() - bas):5d} s  HATA {type(e).__name__}: {str(e)[:80]}", flush=True)
    time.sleep(a.aralik)
