#!/bin/bash
# Yarida kesme deneyi, tam dizi (rapor Z7): once kontrol, Delta'da yazarken kill -9, kontrol; ayni seyi cirplak Parquet icin; her adimdan sonra S3 dosya listesi.
# Kullanim (WSL, depo kokunde): bash araclar/deney/kesme_tam.sh      Cikti: kanit/kesme-10aralik.txt
# UYARI: Delta kolu ana s3a://tablolar/satis tablosuna yazar; kesilirse sürüm degismez (deneyin kanitladigi sey bu). Bitince satir sayisi ayni olmali.
cd "$(dirname "$0")/../.." || exit 1
export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-bsm461}
LOG=kanit/kesme-10aralik.txt
say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }
liste() { docker compose exec -T araclar python araclar/deney/s3_listele.py "$1" "$2" 2>&1 | tee -a "$LOG"; }
: > "$LOG"
say "KESME DENEYI (Claude Code calistirdi, Baran'in istegiyle; kesme pkill -9 ile). Once: tablo durumu"
bash araclar/deney/kontrol.sh 2>&1 | tee -a "$LOG"
liste tablolar satis/_delta_log/
say "21 Kasim kesmesinden KALAN cirplak Parquet klasoru (bu kosuda yeniden kopya olusturulacak):"
liste islenmis _deney/satis_ciplak_parquet/
say "== DELTA: yazma basladi, kill -9"
bash araclar/deney/kesme.sh delta 8 2>&1 | tee -a "$LOG"
say "Delta kesme sonrasi:"
bash araclar/deney/kontrol.sh 2>&1 | tee -a "$LOG"
liste tablolar satis/_delta_log/
say "== CIPLAK PARQUET: ilk calistirma yalniz kopya olusturur"
bash araclar/deney/kesme.sh parquet 8 2>&1 | tee -a "$LOG"
say "Kesmeden ONCE cirplak Parquet klasoru:"
liste islenmis _deney/satis_ciplak_parquet/
say "== CIPLAK PARQUET: yazma basladi, kill -9"
bash araclar/deney/kesme.sh parquet 8 2>&1 | tee -a "$LOG"
say "Kesme SONRASI cirplak Parquet klasoru:"
liste islenmis _deney/satis_ciplak_parquet/
bash araclar/deney/kontrol.sh 2>&1 | tee -a "$LOG"
say "BITTI"
