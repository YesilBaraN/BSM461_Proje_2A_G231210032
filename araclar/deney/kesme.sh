#!/bin/bash
# Yarıda kesme deneyi (DENEME): kullanım: kesme.sh <delta|parquet> <bekleme_sn>
# Spark işini başlatır, "YAZIYOR" satırını görünce <bekleme_sn> bekler ve işi pkill -9 ile öldürür.
BICIM="$1"; BEKLE="${2:-8}"
cd /opt/bsm461 || exit 1
LOG=/tmp/yz_$BICIM.log
: > "$LOG"
docker compose exec -T -e MAKINE=BARAN-16GB-DENEME -e OLCUM_DOSYA=/kit/kanit_deneme/olcumler_deneme.csv \
  spark spark-submit is/delta_deney.py --sablon satis --adim yavas-yaz --bicim "$BICIM" > "$LOG" 2>&1 &
for i in $(seq 1 300); do
  if grep -q "YAZIYOR" "$LOG"; then break; fi
  if grep -q "Çıplak Parquet kopyası oluşturuldu" "$LOG"; then echo "ILK-KOPYA"; sleep 3; cat "$LOG" | grep -v -E "WARN|Scaling" | tail -3; exit 0; fi
  sleep 1
done
if ! grep -q "YAZIYOR" "$LOG"; then echo "YAZIYOR gorulmedi"; tail -20 "$LOG"; exit 2; fi
echo "YAZIYOR goruldu; ${BEKLE} sn sonra kesiliyor"
sleep "$BEKLE"
docker compose exec -T spark pkill -9 -f delta_deney
echo "KESILDI ($(date +%T))"
sleep 5
grep -v -E "WARN|Scaling" "$LOG" | tail -5
