#!/bin/bash
# Yeniden baslatma + Kafka kesintisi, NIHAI tasarimla: is1 = ham+ciro (W=540), is2 = stok (W=1800, 2 GB surucu), etiket=ybs
cd /mnt/c/Users/Baran*/Desktop/BSM461-buyuk-veri-paket/buyuk-veri/BSM461_Proje_2A_G231210032 || exit 1
export COMPOSE_PROJECT_NAME=bsm461
E=ybs
LOG=kanit/kirilma-deneyi-yeniden-baslatma-son.txt
say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }
: > "$LOG"
SP="docker compose exec -T spark"
J1="spark-submit is/akis_satis.py --etiket $E --sorgular ham ciro --watermark-s 540 --baslangic latest --durum-gunlugu 60"
J2="spark-submit --driver-memory 2g --conf spark.ui.enabled=false is/akis_satis.py --etiket $E --sorgular stok --watermark-s 1800 --baslangic latest --durum-gunlugu 60"
canli() { $SP bash -c "ps aux | grep -c '[s]orgular $1'" 2>/dev/null | tr -d '\r'; }

say "B: yeniden baslatma + Kafka kesintisi, nihai tasarim (is1 ham+ciro W=540, is2 stok W=1800 2g), etiket=$E, hiz=100, sure=900"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3 >/dev/null 2>&1
nohup $SP $J1 > /tmp/ybs_is1.log 2>&1 &
nohup $SP $J2 > /tmp/ybs_is2.log 2>&1 &
say "iki akis isi baslatildi; Spark'in ayaga kalkmasi icin 100 s bekleniyor"
sleep 100
say "isler canli: is1=$(canli ham) is2=$(canli stok) (surec satiri sayisi)"
nohup docker compose exec -T araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 900 > /tmp/ybs_uretici.log 2>&1 &
UP=$!
say "uretici basladi (T0)"
sleep 240
say "iki akis isi kill -9 ile oldurulüyor (uretici calismaya devam ediyor)"
$SP pkill -9 -f akis_satis
sleep 3
say "olduruldu: is1=$(canli ham) is2=$(canli stok)"
sleep 42
say "ayni etiketle (ayni checkpoint) iki is yeniden baslatiliyor"
nohup $SP $J1 > /tmp/ybs_is1b.log 2>&1 &
nohup $SP $J2 > /tmp/ybs_is2b.log 2>&1 &
sleep 255
say "Kafka durduruluyor (60 s)"
docker compose stop kafka >/dev/null 2>&1
sleep 60
docker compose start kafka >/dev/null 2>&1
say "Kafka baslatildi; 60 s sonra isler kontrol edilecek"
sleep 60
a=$(canli ham); b=$(canli stok)
say "Kafka sonrasi: is1=$a is2=$b (surec satiri sayisi; 0 = dusmus)"
if [ "$a" = "0" ]; then say "is1 dusmus; ayni checkpoint ile yeniden baslatiliyor"; nohup $SP $J1 > /tmp/ybs_is1c.log 2>&1 & fi
if [ "$b" = "0" ]; then say "is2 dusmus; ayni checkpoint ile yeniden baslatiliyor"; nohup $SP $J2 > /tmp/ybs_is2c.log 2>&1 & fi
wait $UP
G=$(grep -o 'toplam [0-9.]* olay' /tmp/ybs_uretici.log | tail -1 | tr -dc '0-9')
say "uretici bitti, gonderilen=$G"
say "son yigınlarin islenmesi icin 180 s bekleniyor"
sleep 180
$SP pkill -f akis_satis
sleep 20
say "### hata sayisi (OutOfMemory|StreamingQueryException) is1/is2: $(cat /tmp/ybs_is1*.log | grep -c -E 'OutOfMemory|StreamingQueryException') / $(cat /tmp/ybs_is2*.log | grep -c -E 'OutOfMemory|StreamingQueryException')"
say "### durum gunlugu (son satirlar)"
cat /tmp/ybs_is1*.log /tmp/ybs_is2*.log | grep '^DURUM' | tail -6 | tee -a "$LOG"
say "### olcum"
docker compose exec -T -e MAKINE=BARAN-16GB spark spark-submit is/akis_olc.py --etiket $E --gonderilen "$G" --watermark-s 540 --pencere-s 60 2>&1 | grep -E 'ölçüm' | tee -a "$LOG"
say "### bagimsiz dogrulama"
docker compose exec -T spark spark-submit analiz/dogrulama_akis.py --etiketler $E 2>&1 | grep -E '^\[|BAĞIMSIZ' | tee -a "$LOG"
say "BITTI"
