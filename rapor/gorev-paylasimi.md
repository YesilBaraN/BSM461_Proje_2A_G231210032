> **Güncel takvim ve kişi başına görev paketi: [son-gun-gorevleri.md](son-gun-gorevleri.md)** (10-11 Aralık). Bu dosyadaki tarihler eskidir; komutlar geçerlidir.

# Görev paylaşımı — grup G231210032 · teslim 11 Aralık 2026 Cuma 23.59

Kod, ölçümler, rapor taslağı ve sunum hazır. Kalan işler **yalnız sizin yapabileceğiniz** işler: kendi bilgisayarınızda çalıştırmak,
okumak, savunmayı öğrenmek, katkınızı yazmak. Bu dağılım bir **öneridir**; değiştirebilirsiniz.

> Katkı beyanına yalnız gerçekten yaptığınız işi yazın. Yönerge: sorular kişiye yöneltilebilir ve o kısmı yapmayan üye de cevaplayabilmelidir.
> Yapay zekâ kullanım beyanı (rapor §12) raporda kalmalıdır.

## Arkadaşlara gönderilecek mesaj
> BSM461 projesi depoda: https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032
> Davet: https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032/invitations
> Önce `rapor/gorev-paylasimi.md` dosyasındaki kendi bölümünü oku. 4 Aralık'a kadar kendi bilgisayarında kurulum + görevlerin, 11'inde teslim.

## Herkesin yapacağı (son gün: 4 Aralık)
1. Daveti kabul et, depoyu al: `git clone https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032.git`
2. Docker Desktop kur, Docker'a en az 5 GB bellek ver. Depo klasöründe (PowerShell):
   ```
   docker compose --profile servis up -d
   docker compose exec araclar python araclar/dogrula.py
   docker compose exec spark spark-submit is/dogrula_spark.py
   ```
   Çıktıda ❌ olmamalı (ilk Spark koşusu kütüphane indirir, birkaç dakika sürer).
3. Bütün adımlar sırasıyla `README.md` → "Sıfırdan çalıştırma" bölümünde. En azından veriyi üret (aynı grup kodu → aynı veri):
   ```
   docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --toplu 3000000 --gun 14
   docker compose exec -e MAKINE=<adin> spark spark-submit is/toplu_satis.py --join broadcast
   ```
   Not: `MAKINE=<adin>` ile alınan yeni satırlar `kanit/olcumler.csv`'ye eklenir; commit etmeden önce `git checkout -- kanit/` ile geri alın
   (rapordaki sayılar 21–28 Kasım ölçümleridir).
4. Raporun tamamını oku; anlamadığın ya da katılmadığın cümleyi işaretle.

## Ahmet Görkem Yavuz — gelişme (rapor s. 8–14): toplu hat, akış, servis
- **Rapor bölümleri:** §7 Toplu hat (Z5), §8 Akış hattı (Z8), §9 Servis deposu ve pano (Z6, Z9).
- **Kendin çalıştır** (dört terminal; ilk ikisi akış işleri):
  ```
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3
  docker compose exec spark spark-submit is/akis_satis.py --etiket demo --sorgular ham ciro --watermark-s 540 --baslangic latest
  docker compose exec spark spark-submit --driver-memory 2g --conf spark.ui.enabled=false is/akis_satis.py --etiket demo --sorgular stok --watermark-s 1800 --baslangic latest
  docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 300
  ```
  Ardından servis ve toplu hat:
  ```
  docker compose exec -e MAKINE=<adin> araclar python araclar/mongo_yukle.py
  docker compose exec spark spark-submit is/toplu_satis.py --join broadcast
  ```
- **Savunman gereken:** ciro için neden 540 s, stok için neden ayrı işte 1800 s; "tam bir kez"in sınırı; her `Exchange` neden orada, broadcast ↔ sortmerge; neden MongoDB ve gömme modeli; garanti tablosunun 7 satırı.
- **Sunum:** slayt 6–9 (toplu hat, watermark, stok için ayrı iş, canlı akış), 3:30–7:00. Yedek ekran kaydını sen al.

## Baran Yeşilyurt — giriş (rapor s. 1–7): mimari, ölçek, depolama, bölümleme
- **Rapor bölümleri:** özet, §3 Mimari (Z0), §4 Ölçek (Z1), §5 Depolama (Z2, Z4, Z7), §6 Bölümleme (Z3).
- **Uyarı:** `yavas-yaz` ana `s3a://tablolar/satis` tablosunu üzerine yazar (Delta'da yeni sürüm olarak, geri alınabilir). Bu deneyi yalnız sonuçları `mongo_yukle`/`dogrulama_toplu` ile yeniden doğrulamaya hazırken yap; sonra `docker compose exec spark spark-submit is/toplu_satis.py --join broadcast` ile tabloyu yeniden kur.
- **Kendin çalıştır — yarıda kesme deneyi** (rapordaki “kesme bir betikle yapıldı” cümlesini bundan sonra güncelleyebilirsin):
  ```
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim kontrol
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim yavas-yaz --bicim delta
  # "YAZIYOR" görünce İKİNCİ terminalde:
  docker compose exec spark pkill -9 -f delta_deney
  docker compose exec spark spark-submit is/delta_deney.py --sablon satis --adim kontrol
  ```
  Aynısını `--bicim parquet` ile tekrarla (ilk çalıştırma yalnız kopya oluşturur; komutu yeniden ver).
- **İş çalışırken** `http://localhost:4040` sayfasını aç; aşama ve görev süresi dağılımını kendin gör.
- **Savunman gereken:** neden tepeye göre planlandı, 11,9 TB nasıl hesaplandı; snappy ↔ zstd; küçük dosya ve `OPTIMIZE`; Delta ve yarıda kesme; neden 3 bölüm ve `urun_id`, tuzlama; C/A ve PACELC.
- **Sunum:** slayt 1–5 (kapak, omurga, ölçek, dosya biçimi, Delta), 0:00–3:30.

## Ertuğrul Kabaoğlu — sonuç (rapor s. 15–22): veri kalitesi, kırılma
- **Rapor bölümleri:** §10 Veri kalitesi ve bulgular (Z10), §11 Kırılma (Z11 · 20 puan), §12 YZ beyanı, kaynakça, katkı ve ekler.
- **Kendin çalıştır:**
  ```
  docker compose exec araclar python analiz/grafikler.py
  ```
  Akış üretimi sürerken bir kez `docker compose stop kafka`, 60 sn sonra `docker compose start kafka`; akış işine ne olduğunu not et (komutlar Görkem bölümünde).
- **Savunman gereken:** kirli kayıt kararı (5.940 ↔ 5.932); A1 ve A2 bulguları; kırılma deneyleri: tepe yük, OOM ve `--maks-ofset`, Kafka durdurma, yeniden başlatma; üretimde ne yapılır.
- **Sunum:** slayt 10–12 (tepe yük, Kafka kapalı ve üretimde ne yapılır, bulgu), 7:00–10:00.

## Birlikte
| Ne zaman | İş |
|---|---|
| 4 Aralık | Herkes kurulumunu ve görevlerini bitirmiş; raporda işaretlenen cümleler konuşulur |
| 7 Aralık | **README sıfırdan denemesi**: en az kod yazan üye depoyu boş klasöre indirip yalnız README'yle çalıştırır |
| 8 Aralık | Sunum provası (10 dakikayı geçmeyin); birbirinize `sunum-notlari.md`'deki soruları sorun |
| 9 Aralık | Katkı beyanı (§13) doldurulur ve imzalanır |
| 10 Aralık | **Teslim** (son güne bırakmayın), aşağıdaki sırayla |

## Teslim sırası
1. GitHub'da depoyu **açık (public)** yapın: Settings → Danger Zone → Change visibility.
2. Son hâli commit edip gönderin. `rapor/rapor.html` içinde §13'ü doldurun.
3. `git tag teslim` → `git push origin teslim` → `git rev-parse teslim`
4. `powershell -ExecutionPolicy Bypass -File rapor\pdf_uret.ps1 -Commit <3. adımdaki kimlik>`
5. İmzalı katkı beyanıyla **iki PDF'i** (`…_G231210032.pdf`, `…_G231210032_sunum.pdf`) bir üye SABIS'e yükler.
6. Depo sunumlar bitene kadar açık kalır; silinmez, gizlenmez.

## Teslim günü kontrol betiği
Etiketten önce ve sonra çalıştırın; yalnızca okur, hiçbir şeyi değiştirmez:
```
powershell -ExecutionPolicy Bypass -File rapor\teslim_kontrol.ps1
```
Kontrol eder: commit edilmemiş değişiklik, uzak ile eşitlik, `teslim` etiketi (HEAD'de ve GitHub'da), depo açık mı, üç üyenin erişimi, katkı tablosu dolu mu, PDF'ler ve kanıt dosyaları, PDF kapağında commit kimliği.
Kontrol **edemediği**: katkı beyanının doğruluğu, kendi bilgisayarınızdaki kurulum denemesi, yedek ekran kaydı.
