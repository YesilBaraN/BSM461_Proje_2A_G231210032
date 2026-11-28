#!/bin/bash
# Raporda geçen sayıları kanit/ altındaki dosyalarda arar; bulunamayanları listeler (elle incelenir).
#   bash analiz/ters_kontrol.sh [rapor/rapor.html]
cd "$(dirname "$0")/.." || exit 1
R=${1:-rapor/rapor.html}
T=$(mktemp -d)
cat kanit/*.csv kanit/*.txt kanit/*.log 2>/dev/null > $T/ham.txt
# kanıttaki 1.234 / 0,12 biçimlerini düz sayıya çevirip ayrı dosyaya yaz, sonra birleştir
sed -E -e ':a' -e 's/([0-9])\.([0-9][0-9][0-9])/\1\2/' -e 'ta' -e 's/([0-9]),([0-9])/\1.\2/g' $T/ham.txt > $T/norm.txt
cat $T/ham.txt $T/norm.txt > $T/kanit.txt
# <style>, bağlantı ve HTML etiketlerini at; binlik noktalı, virgüllü ve 4+ haneli sayıları al
sed -E '/<style>/,/<\/style>/d; s#https?://[^ <"]+##g; s/<[^>]*>/ /g; s/[0-9]{2}\.[0-9]{2}\.20[0-9]{2}//g' "$R" \
  | grep -oE '[0-9]{1,3}(\.[0-9]{3})+|[0-9]+,[0-9]+|[0-9]{4,}' | sort -u > $T/rapor.txt
yok=0
while read -r s; do
  if echo "$s" | grep -qE '^[0-9]{1,3}(\.[0-9]{3})+$'; then n=$(echo "$s" | tr -d '.'); else n=$(echo "$s" | tr ',' '.'); fi
  if ! grep -qF -- "$n" $T/kanit.txt; then echo "YOK: $s  (aranan: $n)"; yok=$((yok+1)); fi
done < $T/rapor.txt
echo "$R · toplam aday: $(wc -l < $T/rapor.txt) · kanıtta bulunamayan: $yok"
rm -rf $T
