> **Güncel takvim ve kişi başına görev paketi: [son-gun-gorevleri.md](son-gun-gorevleri.md)** (10-11 Aralık). Bu dosyadaki tarihler eskidir; komutlar geçerlidir.

# Arkadaşlar için yalnız komutlar (PowerShell)

Teknik deneylerin ve rapor düzeltmelerinin geri kalanı Baran'ın oturumunda yapılıyor. Sizden gereken: **kendi bilgisayarınızda
kurulumu denemek**, kendi bölümünüzün komutunu bir kez çalıştırıp çıktıyı görmek ve **kendi katkı satırınızı kendiniz yazmak**.
Ayrıntılı savunma notları `rapor/gorev-paylasimi.md` ve `rapor/sunum-notlari.md` içinde.

## Ortak (Görkem ve Ertuğrul, 8 Aralık'a kadar)
```
git clone https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032.git
cd BSM461_Proje_2A_G231210032
```
Docker Desktop açık ve en az 5 GB bellekli olmalı (akış için 7 GB).
```
docker compose --profile servis up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```
Çıktıda ❌ olmamalı. Olursa komutu ve çıktının tamamını Baran'a gönderin; **kendi başınıza README'yi değiştirmeyin**.
```
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --toplu 3000000 --gun 14
docker compose exec -e MAKINE=<bilgisayar-adin> spark spark-submit is/toplu_satis.py --join broadcast
git checkout -- kanit/
```
(Son satır, kendi makinenizin ölçüm satırlarını depoya karıştırmamak içindir; rapordaki sayılar 21–28 Kasım ölçümleridir.)

## Ahmet Görkem Yavuz
```
docker compose exec -e MAKINE=<bilgisayar-adin> araclar python araclar/mongo_yukle.py
docker compose exec araclar python analiz/grafikler.py
git checkout -- kanit/
```

## Ertuğrul Kabaoğlu
Dört ayrı terminal. İlk ikisi akış işleri, sonuncusu üretici.
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3
docker compose exec spark spark-submit is/akis_satis.py --etiket demo --sorgular ham ciro --watermark-s 540 --baslangic latest
docker compose exec spark spark-submit --driver-memory 2g --conf spark.ui.enabled=false is/akis_satis.py --etiket demo --sorgular stok --watermark-s 1800 --baslangic latest
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 300
```
Üretim sürerken bir kez `docker compose stop kafka`, 60 saniye sonra `docker compose start kafka`; akış işine ne olduğunu not edin.

## Katkı satırınız (9 Aralık)
1. `git pull`
2. `rapor/rapor.html` dosyasında "13. Katkı beyanı" tablosunda **yalnız kendi satırınızı** doldurun: yaptığınız işler ve ad + tarih.
3. Kendi GitHub hesabınızla gönderin:
```
git add rapor/rapor.html
git commit -m "Katki beyani: <adin>"
git push
```
