#!/bin/bash
cd /opt/bsm461 || exit 1
docker compose exec -T -e MAKINE=BARAN-16GB-DENEME -e OLCUM_DOSYA=/kit/kanit_deneme/olcumler_deneme.csv \
  spark spark-submit is/delta_deney.py --sablon satis --adim kontrol 2>&1 | grep -E "DELTA|PARQUET|ölçüm"
