#!/bin/bash
# Raporda geçen sayıları kanit/ altındaki dosyalarda arar; bulunamayanları listeler (elle incelenir).
cd "$(dirname "$0")/.." || exit 1
R=rapor/RAPOR-TASLAK.md
T=$(mktemp -d)
cat kanit/*.csv kanit/*.txt kanit/*.log 2>/dev/null > $T/ham.txt
# kanıttaki 1.234 / 0,12 biçimlerini düz sayıya çevirip ayrı dosyaya yaz, sonra birleştir
sed -E 's/([0-9])\.([0-9][0-9][0-9])/\1\2/g; s/([0-9]),([0-9])/\1.\2/g' $T/ham.txt > $T/norm.txt
cat $T/ham.txt $T/norm.txt > $T/kanit.txt
# rapordan sayı adayları: binlik noktalı tam sayılar, ondalıklılar (virgüllü) ve 4+ haneli sayılar
sed -E 's/`[^`]*`//g' $R | grep -oE '[0-9]{1,3}(\.[0-9]{3})+|[0-9]+,[0-9]+|[0-9]{4,}' | sort -u > $T/rapor.txt
yok=0
while read -r s; do
  if echo "$s" | grep -qE '^[0-9]{1,3}(\.[0-9]{3})+$'; then n=$(echo "$s" | tr -d '.'); else n=$(echo "$s" | tr ',' '.'); fi
  if ! grep -qF -- "$n" $T/kanit.txt; then echo "YOK: $s  (aranan: $n)"; yok=$((yok+1)); fi
done < $T/rapor.txt
echo "toplam aday: $(wc -l < $T/rapor.txt) · kanıtta bulunamayan: $yok"
rm -rf $T
