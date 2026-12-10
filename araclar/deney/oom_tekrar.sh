#!/bin/bash
# Tepe yuk deneyinin (kanit/kirilma-deneyi-tepe-yuk-6000.txt) tekrari: AYNI duzen (tek is, uc sorgu, watermark 300 s,
# 1 GB surucu), amac OutOfMemoryError satirinin HAM gunluk alintisini kanit dosyasina almak.
# Kullanim (WSL, depo kokunde): bash araclar/deney/oom_tekrar.sh
# Cikti: kanit/kirilma-deneyi-oom-gunluk.txt   (etiket tepe6kb; mevcut etiketlere dokunmaz)
cd "$(dirname "$0")/../.." || exit 1
export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-bsm461}
E=tepe6kb
LOG=kanit/kirilma-deneyi-oom-gunluk.txt
say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }
: > "$LOG"
say "OOM tekrar kosusu: etiket=$E, hiz=6000, sure=240, watermark=300 s, ham+ciro+stok tek is, 1 GB surucu"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3 >/dev/null 2>&1
nohup docker compose exec -T spark spark-submit is/akis_satis.py --etiket $E --watermark-s 300 --baslangic latest > /tmp/oom_is.log 2>&1 &
say "akis isi baslatildi; ayaga kalkmasi icin 100 s bekleniyor"
sleep 100
say "uretici basliyor (6000 olay/s hedef, 240 s)"
docker compose exec -T araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 6000 --sure 240 > /tmp/oom_uretici.log 2>&1
say "uretici bitti: $(grep -o 'toplam [0-9.]* olay' /tmp/oom_uretici.log | tail -1)"
sleep 150
say "### isin durumu (surec satiri sayisi, 0 = dusmus): $(docker compose exec -T spark bash -c "ps aux | grep -c '[e]tiket $E'" 2>/dev/null | tr -d '\r')"
say "### gunlukte OutOfMemory|StreamingQueryException|terminated with error satir sayisi: $(grep -c -E 'OutOfMemory|StreamingQueryException|terminated with error' /tmp/oom_is.log)"
say "### ham gunluk alintisi (ilk 12 eslesen satir, 240 karakterle kisaltildi)"
grep -n -E 'OutOfMemoryError|StreamingQueryException|terminated with error' /tmp/oom_is.log | cut -c1-240 | head -12 | tee -a "$LOG"
docker compose exec -T spark pkill -f akis_satis >/dev/null 2>&1
say "BITTI"
