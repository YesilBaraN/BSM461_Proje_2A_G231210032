# BSM 461 Büyük Veriye Giriş — Dönem Projesi Çalışma Planı

Kaynak: `büyük veri.pdf` (27 sayfa, Dr. Öğr. Üyesi Sümeyye Kaynak, 2026-2027 Güz) + kit README'si
(https://github.com/sumeyyekaynak/bsm461-proje-kit, 01.11.2026'da okundu).
Plan tarihi: 1 Kasım 2026 Pazar. Teslime **40 gün** var.

---

## 21 Kasım güncellemesi — kalan 20 günün takvimi (aşağıdaki §3 haftalık planın yerine geçer)

Durum (21.11.2026 Cumartesi): hat henüz kurulmadı; bu ortamda yalnız hazırlık yapıldı.
Hazır olanlar `buyuk-veri/` klasöründe: `CLAUDE.md` (devir görevleri G0–G8), `ARASTIRMA.md` (kit çözümlemesi),
`kit/` (klon), `taslak/` (ölçüm, toplu, akış, Delta, Mongo, grafik betikleri + rapor iskeleti; **çalıştırılmadı**).
Bilgisayar: 16 GB RAM, 12 GB kullanılabilir → Docker'a 7 GB; bellek hiçbir şablonu elemiyor.
BSM 429 defteri 4 Aralık'ta kapanıyor, teslimi 14–18 Aralık: iki proje aynı günlere biniyor.

| Günler | Devir görevi | İş | Çıktı |
|---|---|---|---|
| **21–22 Kas (hafta sonu)** | G0, G1, G2 | Grup kodu + şube + şablon kararı · Docker 7 GB · depo · kit doğrulama · senaryo kartı · veri sözlüğü · dört soru · KVKK taslağı | `kanit/ortam.png`, `kanit/senaryo.txt` |
| **23–24 Kas** | G3 | 3 M olay / 14 gün toplu veri · JSON↔Parquet + kodek · anahtar dengesi + tuzlama · kirli sayımı · Z1 hesabı · Z0 taslak şema | `olcumler.csv`: Z1, Z2, Z3, Z4 |
| **25–27 Kas** | G4 (+G6 ilk koşu) | Toplu hat · explain yorumu · Spark UI · join ve shuffle ölçümü · iki grafik. **Akış taslağını bu günlerde bir kez çalıştır** (ARASTIRMA §8.4 belirsizliği erken çıksın) | `explain-*.txt`, `spark-ui-*.png`, grafikler |
| **28–30 Kas (hafta sonu)** | G5 | Delta: ikinci yazma, zaman yolculuğu, yarıda kesme (Delta + çıplak Parquet) · MongoDB + p99 · pano | Z7, Z6, Z9 satırları |
| **1–3 Ara** | G6 | Konu tasarımı · watermark deneyi (2 koşu × ≥15 dk) · yeniden başlatma deneyi · teslim garantisi | Z8 tablosu |
| **4–5 Ara** | G7 | Kırılma deneyleri: Kafka durdur, tepe hız, geç oran 0,5 · Z11 tablosu (≥3 satır) | `kirilma-deneyi-*` |
| **5–7 Ara** | G8 | Rapor iskeletini doldur · Z0 son hâl + garanti tablosu · ters kontrol (rapordaki her sayı CSV'de mi) | rapor taslağı |
| **8 Ara Salı** | G8 | Özet, YZ beyanı, katkı beyanı · sunum PDF (ilk slayt omurga şeması) · README | — |
| **9 Ara Çar** | — | **Rapor dondurulur** (≤25 s.) | PDF |
| **10 Ara Per** | G8 | Kodu en az yazan üye boş klasörde README ile sıfırdan kurar · `git tag teslim` + push · hash kapağa · SABIS | teslim |
| **11 Ara Cum** | — | Tampon. 23.59 son. Bu güne iş planlanmaz | — |

Sıkışırsa vazgeçilecekler (puanı en düşükten): Kibana panosu yerine Python grafiği (Z9, 3 puan) · üçüncü kodek tekrarları ·
ikinci performans adayı. **Vazgeçilmeyecekler:** Z11 deneyi (20), watermark + yeniden başlatma deneyi (Z8, 10), explain yorumu ve
ölçümlü performans kararı (Z5, 10), README'nin sıfırdan çalışması (yoksa Z5 + Z8 yarıya iner).
Hiçbir bileşen raporda başlıksız kalmaz: yapılamayan için "neden yapılamadı, nasıl yapılmalıydı" yazılır (Kısmi = %40; söz edilmeyen = 0).

---

## 0. Tek bakışta ne isteniyor

| | |
|---|---|
| Ne | Uçtan uca çalışan büyük veri hattı: üretici → Kafka → Spark (toplu + akış) → S3/Parquet/Delta → servis deposu → arama/pano. Her karar ölçümle gerekçeli. |
| Ağırlık | Genel notun %25'i (vize ile eşit) |
| Grup | 3 kişi, aynı şube. Grup kodu = en küçük öğrenci no. **Kurulduktan sonra değişmez.** |
| Teslim | **11 Aralık 2026 Cuma 23.59** — tek teslim, ara teslim yok, geç teslim kabul edilmez |
| Nereye | Rapor PDF (≤25 sayfa) + sunum PDF → SABIS; kod + `kanit/` → açık GitHub deposu `BSM461_Proje_<şube>_<grupkodu>` |
| Sabitleme | `git tag teslim` + `git push origin teslim`; commit hash'i rapor kapağına yazılır. Saatten sonra oluşturulan tag = teslim etmemiş sayılır |
| Sunum | 13.–14. hafta, 10 dk + 2 dk soru; ilk slayt doldurulmuş omurga şeması; her üye bir bölüm anlatır, sorular kişiye yöneltilebilir |
| YZ | Kod için serbest, **beyan zorunlu** (hangi araç, hangi adım, ne kadar). Beyan etmemek kullanmaktan ağır |

**Projenin tek cümlesi:** "Bu sistemi ben kurdum, her parçasının neden orada olduğunu biliyorum ve nerede kırılacağını söyleyebilirim."

### Puan dağılımı (100) — emeği buna göre dağıt

| Puan | Bileşen | Not |
|---:|---|---|
| **20** | Z11 Bu sistem nerede kırılır? | Tek başına en büyük kalem. Kod değil, düşünce + 1 gerçek deney |
| 10 | Z5 Toplu işleme (explain, Spark UI, ölçümlü performans kararı) | |
| 10 | Z8 Akış hattı (konu tasarımı, watermark deneyi, teslim garantisi) | Dayandığı ders (H10–H11) en son işleniyor |
| 10 | Sunum ve sorulara cevap | |
| 8 | Z0 Mimari şema + garanti tablosu | Sunum bununla başlar |
| 7 | Z3 Bölümleme, çoğaltma, tutarlılık | |
| 7 | Z10 Veri kalitesi (KVKK, kirli veri, 2 grafik) | |
| 5 | Z2 Dosya biçimi (ölçümlü) | |
| 5 | Z7 Tablo biçimi (Delta: atomik yazma, zaman yolculuğu) | |
| 5 | Z12 YZ beyanı + rapor düzeni + kodun çalıştırılabilirliği | |
| 4 | Z6 Servis deposu | |
| 3 | Z1 Ölçek hesabı | |
| 3 | Z4 Nesne deposu düzeni | |
| 3 | Z9 Arama ya da pano | |

**Puanlama mantığı:** Yapılmış + gerekçe ölçümlü + alternatif tartışılmış = %100. Gerekçe var ama ölçüm zayıf = %70.
Gerekçesiz ("kitte öyleydi") = %40. Bir bileşenden hiç söz etmemek = 0. "Hiçbir yerde kırılmaz" = Z11'den 0.
Z11 + Z0 + sunum = **38 puan kod yazmadan, düşünerek alınıyor.** Plan buna göre kuruldu.

### Doğrudan puan kaybettirenler
- Ölçmediğin sayıyı ölçmüş gibi yazmak → o bileşen sıfır
- Uydurma kaynak / alıntı → rapor kaleminden −10
- README adımlarıyla sistem ayağa kalkmıyor → Z5 ve Z8 yarı puan (20 puanın 10'u gider)
- Başka grubun kodu/raporu → sıfır + disiplin

---

## 1. Takvim gerçeği (önce bunu okuyun)

Yönergeden türetilen hafta tarihleri (12. hafta = teslim haftası = 7–11 Aralık; akademik takvimle teyit edin):

| Hafta | Tarih | Derste | Projede |
|---|---|---|---|
| 7 | 2–6 Kasım | H7 (Spark performans, join) | **Başlangıç + depolama** |
| 8 | 9–13 Kasım | **VİZE haftası** | Düşük yük: arka planda toplu veri + ölçüm |
| 9 | 16–20 Kasım | H8 (NoSQL, arama) | Toplu hattı bitir, Z6/Z9'a başla |
| 10 | 23–27 Kasım | H9 (tablo biçimi) | Z6, Z9, Z7; akış iskeletini çalıştır |
| 11 | 30 Kas–4 Ara | H10 (Kafka, akış) | **Z8 akış hattı + deneyler, Z11 deneyleri** |
| 12 | 7–11 Aralık | H11 (watermark, geç veri) | **Bitiriş: rapor, sunum PDF, sıfırdan test, tag, teslim Cuma** |
| 13 | 14–18 Aralık | — | Sunumlar (1. tur) · **BSM 429 Veri Madenciliği projesi de bu hafta teslim** |
| 14 | 21–25 Aralık | — | Sunumlar (2. tur) |

Üç sonuç:
1. **Fiilen 5 çalışma haftası var** (vize haftası düşer), bunun son haftası raporla gider. Kurulum bu hafta bitmezse plan tutmaz.
2. **Z8'in dersi (H10–H11) teslimden hemen önce işleniyor.** Akış hattını dersi beklemeden kurun: kit iskeleti (`is/akis_iskelet.py`) hazır, yönergenin Adım 11 kutusu watermark ve teslim garantisini zaten anlatıyor. Ders işlendikten sonra yalnızca gerekçeyi cilalarsınız.
3. **Veri madenciliği projesi bir hafta sonra teslim.** İki projenin son iki haftası çakışıyor; bu plan büyük veri raporunu 9 Aralık Çarşamba'da dondurup Perşembe–Cuma'yı tampon bırakıyor. Veri madenciliği için de Kasım'da ilerleme şart.

---

## 2. Bu hafta kilitlenmesi gereken kararlar (2–6 Kasım)

Değişmeyen kararlar; sonradan dönüşü pahalı:

1. **Grup** — 3 kişi, aynı şube. Pasif üye riski varsa hocaya erken bildirilir (SSS).
2. **Grup kodu** — üç öğrenci numarasının en küçüğü. Yanlış kodla üretilen veri → her ölçüm baştan.
3. **Şablon** — aşağıdaki tabloya göre (öneri: Şablon 2).
4. **Depo** — GitHub'da açık, adı `BSM461_Proje_<şube>_<grupkodu>`, üç üye yazar. Kit içeriği köke kopyalanır.
5. **Kit kurulumu** — en az bir üyenin bilgisayarında `dogrula.sh --tam` hatasız. (Bu iş bilgisayarına değil, kişisel bilgisayara / laboratuvara.)
6. **Senaryo kartı** — `senaryo.py --grup --sablon` → `kanit/senaryo.txt`. Z1, Z6, Z8 kararlarının tamamı bu karttaki sayılara dayanır; kart alınmadan tasarım yapılmaz.

### Şablon seçimi

| | Ş1 Web log | **Ş2 Satış/stok** | Ş3 IoT | Ş4 Haber |
|---|---|---|---|---|
| Öne çıkan katman | Arama+pano H8 (ES zorunlu) | Tablo biçimi/SQL H9 | Watermark/geç veri H11 | Türkçe arama H8 (ES zorunlu) |
| Z9 nasıl karşılanır | Elasticsearch + Kibana zorunlu | Pano: Kibana **veya Grafana veya Python grafikleri** | Pano (aynı) | Elasticsearch zorunlu, Türkçe analizör ölçümü |
| Docker belleği | 7 GB (ES+Kibana) | 5 GB yeter (ES açılmazsa) | 5 GB | 7 GB |
| Tuzak | Sıcak IP → bölüm anahtarı | Tekrar eden satış → stok yanlış (idempotentlik) | Geç veri → watermark | Analizör seçimi |
| Z11 malzemesi | Orta | **Zengin** (tekrar, stok, tam-bir-kez) | Zengin ama H11'e bağlı | Orta |
| Risk | ES bellek (137), iki ekstra servis | Tam-bir-kez'i gerçekten kurmak emek ister | Ana konusu teslim haftasında işleniyor | Metin işleme + ES |

**Öneri: Şablon 2 (satış/stok).** Gerekçe: Elasticsearch'siz tamamlanabilir (daha az RAM, daha az kırılgan parça); öne çıkan dersi (H9) teslimden iki hafta önce işleniyor; iki boyut tablosu (ürün, mağaza) + başlangıç stoğu join ve grafik için zengin; "aynı satış iki kez gelirse stok yanlış düşer" hem Z3 idempotentlik hem Z8 teslim garantisi hem Z11 kırılma için somut ve ölçülebilir bir hikâye. Ş3 ikinci seçenek; Ş1/Ş4 yalnızca grupta Elasticsearch'e hevesli biri varsa.

---

## 3. Haftalık plan

Her hafta: hedef → yapılacaklar → `kanit/` çıktısı → rapor bölümü. Yönergedeki "✅ Bitti sayılır" ölçütleri aynen geçerli.

### Hafta 7 · 2–6 Kasım — Başlangıç + depolama (Adım 1–7)

Hedef: hafta sonunda kit çalışıyor, 14 günlük toplu veri S3'te, ilk ölçümler alınmış, rapor iskeleti depoda.

- [ ] Adım 1–2: grup, kod, şablon, depo, kit (`docker compose up -d` → `dogrula.sh --tam`; Windows PowerShell'de `araclar/dogrula.py` + `is/dogrula_spark.py`). Üç bilgisayarda da dene. → `kanit/ortam.png`
- [ ] Adım 3: senaryo kartı → `kanit/senaryo.txt`. Üreticiyi 10 sn çalıştır, Kafka'dan 20 olay oku. Veri sözlüğü (alan, tip, örnek). **Dört kusura verinizden birer örnek**: çarpık anahtar, geç olay (yalnız akışta), tekrar eden olay (%0,2 varsayılan), kirli kayıt (%0,2). KVKK notu taslağı.
- [ ] **İki akış + iki toplu soru** yazılı (aynı türden ikisi birbirinin tekrarı değil: biri eşik, biri sıralama/eğilim). Eşik değerleri senaryo kartından.
- [ ] Adım 4 (Z1): olay başına bayt ölç; olay/s × bayt × 86.400 × saklama günü; tek makine mi dağıtık mı (H1 eşik tablosu); 10× ve 100×. → rapor §4
- [ ] Adım 5 (Z0): omurga şemasının taslağı, bilinmeyen kutular "?"; garanti tablosu iskeleti. → rapor §3
- [ ] Adım 6 (Z2, Z4): `uretici.py --toplu 3000000 --gun 14` (~35 sn), `toplu_is.py` bir kez olduğu gibi. Ölç: JSON vs Parquet boyutu; aynı sorgu iki biçimde süre; snappy/zstd/gzip boyut + okuma süresi; dosya sayısı/ortalama boyut; kirli kayıt sayıları. → `kanit/olcumler.csv`
- [ ] Adım 7 (Z3): aday anahtarlar; her biri için en büyük anahtar %'si ve "en dolu bölüm ÷ ortalama" (8 bölüm); sıcak nokta varsa tuzlama/bileşik anahtar **önce/sonra**; tekrar eden olay sayısı; CAP/PACELC cümlesi. → rapor §6
- [ ] Depoda rapor iskeleti: 13 başlık boş, her başlığın altında "Ne yaptık / Neden" ikilisi (bkz. §6).
- [ ] `kanit/olcumler.csv` başlığı oluştur ve **ilk günden** doldur (bkz. §5).

H7 bu hafta işleniyor: Z5'in performans kararı (join stratejisi, shuffle bölümü) dersle örtüşür; notları doğrudan Adım 8'e taşıyın.

### Hafta 8 · 9–13 Kasım — Vize haftası (düşük yük)

Hedef: sıfır yeni tasarım; yalnızca makinenin kendi başına yapabileceği işler.

- [ ] Kodek ölçümlerini 3'er kez tekrarla (ortalama için) — bir kişi, bir akşam.
- [ ] Hafta 7'de eksik kalan ölçüm varsa tamamla.
- [ ] Vize konularını (H1–H7) çalışırken Z11 için "Tuzak Köşesi" tablolarından kırılma adaylarını not et: her hafta için 1 satır. Bu, hem vizeye hem 20 puanlık bölüme çalışmaktır.

### Hafta 9 · 16–20 Kasım — Toplu hat (Adım 8) + servis deposuna giriş

Hedef: toplu iş iki soruyu cevaplıyor, explain yorumlanmış, performans kararı ölçülmüş, iki grafik çizilmiş.

- [ ] Adım 8 (Z5): `toplu_is.py`'yi iki toplu soruya göre değiştir: temizleme → boyut tablosuyla join → toplulaştırma → yazma. `explain(mode="formatted")` → `kanit/explain-1.txt`; **her Exchange neden orada, hangi filtre aşağı itildi (PushedFilters/ReadSchema), join stratejisi ne**. Spark UI (localhost:4040) → `kanit/spark-ui-*.png`.
- [ ] **Ölçümlü performans kararı**: broadcast join / `spark.sql.shuffle.partitions` / önbellek / tuzlama. Aynı veriyle ≥3 koşu, önce/sonra ortalama. (Broadcast join bir Exchange'i kaldırır: en anlatılabilir karar.)
- [ ] Kirli veri kararı (Z10): at / düzelt / ayrı tabloya al — ve neden. Tek tabloda sayılarla.
- [ ] İki grafik (Python, `analiz/`): her toplu soruya bir grafik, altında bir cümle bulgu. **Deseni üreticinin kodunda değil veride göster.**
- [ ] H8 işlendi → Adım 9 (Z6) başlangıcı: erişim deseni tablosu (sorgu, sıklık, p99 sınırı senaryo kartından).
- [ ] Z11 toplu hat kırılma adayları: S3 yazarken giderse, küçük dosya patlaması, çarpık anahtarla tek görev ×10.

### Hafta 10 · 23–27 Kasım — Servis, pano, tablo biçimi (Adım 9, 10, 12) + akış iskeleti ayağa

Hedef: MongoDB dolu, pano/arama var, Delta deneyleri bitmiş, akış iskeleti çalışıyor (dersi beklemeden).

- [ ] Adım 9 (Z6): `--profile servis`; veri modeli (gömme/referans, anahtar); toplu sonuçları yaz; shard anahtarı tartışması (monoton artan anahtar riski).
- [ ] Adım 12 (Z9): Ş2/Ş3 → pano (Kibana ise sonuçlar Elasticsearch'e de yazılır; Python grafikleri en ucuz yol). Ş1/Ş4 → `--profile arama`, kendi mapping + analizör, ≥1 arama + ≥1 toplama sorgusu.
- [ ] Adım 10 (Z7): Delta'ya yaz; ikinci yazma (yeni gün ya da düzeltme); `DESCRIBE HISTORY` + `versionAsOf`; **yarıda kesme deneyi milyonlarca satırla** (küçük veride kesmeye fırsat kalmaz) — Delta sağlam mı, çıplak Parquet klasörü ne oluyor? → rapor §5
- [ ] Adım 11 başlangıcı: konuyu kendi bölüm sayınla yeniden oluştur (sil → oluştur), `uretici --hiz 50` + `akis_iskelet.py` çalışsın, TODO'ları ilk tahminle doldur (pencere, watermark, çıktı). Çalıştığını gör; gerekçe sonra.
- [ ] Z0 garanti tablosunu bilinen satırlarla doldur.

### Hafta 11 · 30 Kasım–4 Aralık — Akış hattı + kırılma deneyleri (Adım 11, 14)

Hedef: Z8'in iki zorunlu deneyi ve Z11'in gerçek deneyi **bu hafta** bitmiş olsun; 12. hafta rapora kalsın.

- [ ] Z8: iki akış sorusu da cevaplanıyor (tek işte iki sorgu ya da iki iş). Pencere/watermark gerekçesi: senaryo kartındaki uyarı süresi ↔ geç veri ↔ kayıp sınırı çekişir; neyden ödün verdiniz yazılı.
- [ ] **Watermark deneyi**: aynı süre, bir kez karttaki oranla, bir kez `--gec-orani 0.3`; sayıma girmeyen olay sayısı (üreticinin "gönderilen" sayısı vs çıktı toplamı; tekrarlar gönderilene dahil değil, çıktı fazla da çıkabilir — açıkla).
- [ ] **Yeniden başlatma deneyi**: `--cikti s3`, yarıda durdur, başlat: kayıp mı, çift mi? Teslim garantisi cümlesi (en az bir kez / tam bir kez) + mekanizma (checkpoint + atomik/idempotent yazma). Ş2'de tekrar eden siparişlerin olay kimliğine göre ayıklanması bu cümleyi "tam bir kez"e taşır.
- [ ] Üretici ayarları: `acks=all` + idempotent ne sağlar, bedeli ne; isteğe bağlı `--acks 1` ölçümü.
- [ ] **Z11 gerçek deneyi** (en az biri; ikisi daha iyi): `docker compose stop kafka` (üretici/akış ne yapıyor, `start` sonrası toparlıyor mu?), `--hiz <tepe>` (karttaki tepe çarpanı), `--gec-orani 0.5`. Her deneyde: ne gördünüz / neye bakınca / üretimde ne yapardınız. → `kanit/kirilma-deneyi.*`
- [ ] Z11 tablosu ≥3 satır (bkz. §4).

### Hafta 12 · 7–11 Aralık — Bitiriş (Adım 13, 15, 16, 17, 18)

| Gün | İş |
|---|---|
| Pzt 7 | Adım 13: KVKK son hâli, kirli veri tek tablo, grafikleri son veriyle yeniden çiz. Adım 15: şema "?"siz, her bileşenin sürümü, garanti tablosunun her hücresi dolu, kit sadeleştirmeleri (tek Kafka, tek kopya, güvenlik kapalı) ve üretim karşılığı. H11 dersi → watermark gerekçesini cilala. |
| Sal 8 | Adım 16: 13 başlığı birleştir, özet en son, YZ beyanı (araç/adım/ne kadar), katkı beyanı. **Rapordaki her sayı `olcumler.csv`'de var mı?** Sayfa ≤25 (ekler hariç), ≥11 punto, her şekil/tablo numaralı ve başlıklı, her sayı birimli. |
| Çar 9 | **Rapor dondurulur.** Sunum PDF (ilk slayt omurga şeması; §7'deki 12 dk akış). README son hâli. |
| Per 10 | Adım 17: **kodu en az yazan üye** boş klasöre klonlayıp yalnızca README ile ayağa kaldırır (`down -v` ile sıfırdan). Dosya adları `BSM461_Proje_<şube>_<grupkodu>.pdf` ve `_sunum.pdf`. `git tag teslim` → push → hash kapağa. SABIS'e yükle. |
| Cum 11 | Tampon. 23.59 son. Hiçbir şey bu güne planlanmaz. |

### Hafta 13–14 — Sunum
- Prova: her üye diğerlerinin kararlarını da savunabilsin ("watermark süresini neden seçtiniz?" sorusu herkese gelebilir).
- Akış hattının 30–60 sn ekran kaydı yedek olarak hazır.

---

## 4. Z11 — 20 puanlık bölüm için malzeme

Tablo sütunları: Kırılma noktası · Tetikleyen · Belirtisi (neye bakınca) · Ne yaparsınız. Adaylar:

| Kırılma noktası | Tetikleyen | Belirti | Üretimde çözüm |
|---|---|---|---|
| Tek Kafka düğümü | Kapsayıcı ölür | Üretici zaman aşımı; tüketici lag'ı büyür; akış işi boş batch | 3 broker, RF=3, `min.insync.replicas=2`, `acks=all` |
| S3 yazarken gider | Toplu iş sırasında `stop s3` | Yarım Parquet klasörü; Delta'da commit yok, tablo eski sürümde | Delta atomik commit + yeniden deneme; nesne deposunda atomik rename yok (Z4↔Z7) |
| Tepe yük | `--hiz` × tepe çarpanı | Batch süresi > tetik aralığı, lag sürekli artar (Spark UI Streaming sekmesi) | Bölüm sayısı ↑, `maxOffsetsPerTrigger`, executor ↑, ölçekleme |
| Geç veri artar | `--gec-orani 0.5` | Watermark dışı olaylar düşer, pencere toplamları eksik | Watermark ↑ ↔ uyarı gecikmesi ↑: senaryo kartına göre ödünleşim |
| Sıcak anahtar | Çarpık ip / mağaza / sensör | Tek görev diğerlerinin 10 katı sürer (Spark UI görev dağılımı) | Tuzlama, bileşik anahtar, AQE skew join |
| Tekrar eden olay | Üretici %0,2 çift gönderir | Stok iki kez düşer / sayım şişer | Olay kimliğine göre idempotent yazma, `dropDuplicates` + watermark |
| Küçük dosya | Akış çıktısı her batch'te dosya | Listeleme yavaş, Spark görev patlaması | Birleştirme, `OPTIMIZE`, daha büyük tetik aralığı |
| Checkpoint kaybı | Klasör silinir | Baştan okuma → çift sayım, ya da `latest` → kayıp | Checkpoint kalıcı depoda, yedek |
| Monoton shard anahtarı | Zaman damgalı anahtar | Tek shard'a yazma sıcak noktası | Hash'li/bileşik anahtar |
| Tek makine belleği | ES + Kibana + Spark | ES `exited (137)` | Docker 7 GB; üretimde ayrı düğümler |

Gerçekten denenecekler (ucuz ve görünür): Kafka durdur/başlat, tepe hız, `--gec-orani 0.5` (Z8 deneyiyle ortak kullanılır).
Kaynak: her haftanın "Tuzak Köşesi" tablosu. Kitin sadeleştirmeleri hata değil, bu bölümün malzemesi.

---

## 5. Ölçüm disiplini — "ölçüm yoksa iddia da yoktur"

`kanit/olcumler.csv` önerilen başlık:

```
tarih,bilesen,olcum,deger,birim,tekrar,veri_boyutu,makine,komut_veya_not
```

Kurallar:
- Her "daha hızlı / daha küçük / daha iyi" cümlesinin yanında bu dosyadan bir satır.
- Süre ölçümleri ≥3 tekrar, ortalama + en kötü.
- Her ölçümde veri boyutu ve makine (RAM, CPU) yazılı.
- Rapor bitince **ters kontrol**: raporda olup CSV'de olmayan sayı kalmasın (Adım 16.5). Bu kontrol ölçmediğini ölçmüş gibi yazmaktan (bileşen sıfır) korur.

`kanit/` zorunlu listesi: `ortam.png`, `senaryo.txt`, `spark-ui-*.png`, `explain-*.txt`, `olcumler.csv`, `kirilma-deneyi.*`.
Ham veri depoya konmaz; üretici komutu (`--grup` ile) README'ye yazılır, aynı kod aynı veriyi üretir.

---

## 6. Rapor iskeleti (başlıklar bu sırayla, ≤25 sayfa)

| # | Bölüm | Bileşen | Sayfa | Hangi haftada dolar |
|---|---|---|---|---|
| 1 | Kapak: kod, şube, üyeler, şablon, senaryo kartı, depo, teslim commit | — | 1 | 7 / 12 |
| 2 | Özet: 2 akış + 2 toplu soru, ne kuruldu, 3 bulgu | — | ½ | 12 (en son) |
| 3 | Mimari: şema + garanti tablosu | Z0 | 2 | 7 taslak → 12 son |
| 4 | Ölçek ve eşik | Z1 | 1 | 7 |
| 5 | Depolama: biçim, nesne deposu, tablo biçimi | Z2 Z4 Z7 | 3 | 7 + 10 |
| 6 | Bölümleme, çoğaltma, tutarlılık | Z3 | 2 | 7 |
| 7 | Toplu hat | Z5 | 3 | 9 |
| 8 | Akış hattı | Z8 | 3 | 11 |
| 9 | Servis deposu + arama/pano | Z6 Z9 | 2 | 10 |
| 10 | Veri kalitesi: KVKK, kirli veri, grafikler | Z10 | 2 | 9 → 12 |
| 11 | Bu sistem nerede kırılır? | Z11 | ≥2 | 8 adaylar → 11 deney → 12 tablo |
| 12 | YZ kullanım beyanı | Z12 | ½ | 12 |
| 13 | Katkı beyanı (3 imza) | — | ½ | 12 |
| Ek | `dogrula --tam` çıktısı, uzun kod, ek ölçüm | — | sınırsız | |

Her bileşen bölümü iki soruyu cevaplar: **Ne yaptınız? Neden böyle yaptınız?** Alternatifi bir cümleyle tartışmak %70'i %100 yapar.
İskeleti 7. haftada depoya koyun; her adımın "Rapora giren" parçası o hafta yazılsın, 12. haftada yalnızca birleştirme kalsın.

---

## 7. Sunum (12 dk, süre kesin: 10. dakikada kesilir)

| Dk | İçerik | Kim |
|---|---|---|
| 0–2 | Doldurulmuş omurga şeması — her kutuda ne var | Üye 3 |
| 2–5 | En önemli iki karar + ölçümleri (ör. broadcast join önce/sonra; watermark ↔ kayıp) | Üye 1 |
| 5–7 | Canlı: üretici + akış işi veri işliyor (yedek: ekran kaydı) | Üye 2 |
| 7–9 | Nerede kırılır: denenen kırılma ve sonucu | Üye 2/3 |
| 9–10 | Analizden bir bulgu (grafik) | Üye 3 |
| 10–12 | Sorular — herkes her kararı savunabilmeli | Hepsi |

---

## 8. İş bölümü (yönergenin önerisi + rapor sahipliği)

| Üye | Birincil sorumluluk | Rapor bölümleri |
|---|---|---|
| 1 — Depolama ve toplu hat | Z2 dosya biçimi, Z4 nesne deposu, Z5 toplu iş + explain + performans, Z7 Delta | §5, §7 |
| 2 — Akış ve servis | Z3 bölümleme/idempotentlik, Z6 servis deposu, Z8 akış + deneyler, Z9 pano/arama | §6, §8, §9 |
| 3 — Kalite, bulgular, rapor | Z1 ölçek, Z10 KVKK/kirli veri/grafikler, Z11 derleme, rapor iskeleti + birleştirme, `olcumler.csv` bekçiliği | §2, §4, §10, §11, §12–13 |
| Ortak | Z0 mimari + garanti tablosu, Z11 kırılma deneyleri, sunum | §3, §11 |

README ve sıfırdan çalıştırma testi: kodu en az yazan üye (yönerge böyle istiyor; aynı zamanda sunumda "kişiye yöneltilen soru" sigortası).

---

## 9. Bilinen tuzaklar (kit README §7 + yönerge)

- **Docker belleği**: çekirdek 5 GB, ES+Kibana+Mongo ile 7 GB. Windows'ta `%UserProfile%\.wslconfig` → `[wsl2]` `memory=7GB` → `wsl --shutdown`. ES `exited (137)` = bellek.
- **Windows satır sonu**: `dogrula.sh` CRLF ile "bad interpreter" → LF kaydet ya da `dogrula.py` kullan.
- **Port çakışması**: 9092, 8333, 9200, 5601, 4040, 27017.
- **Spark ilk koşu** ~300 MB kütüphane indirir; "yavaş" sanmayın.
- **S3 diski dolu** → Spark "No writable volumes"/500: `docker system df`, gerekirse `down -v` (veri silinir; ölçümler tekrar).
- **Akış yazmıyor**: üretici çalışmıyor ya da `--sablon` iki tarafta farklı.
- **Pencere sonuçları eksik** = hata değil, watermark kararı (Z8/Z11 malzemesi).
- **Grup kodu**: yanlış kodla üretilen veriyle alınan her ölçüm geçersiz; raporda hangi kodla çalışıldığı açıkça yazılır.
- **Veri çakışması**: `--toplu` tekrar çalışınca eski ham veri silinir; üstüne eklemek için `--ekle`.
- **YZ beyanı**: Claude Code / Copilot vb. ile yazılan her parça (bu plan dahil) beyanda adım adım listelenir. Mimari gerekçeyi YZ'nin cevabını tekrarlayarak savunmak sunumda yetmez.

---

## 10. İlk 7 günün kontrol listesi

- [ ] Grup kuruldu, grup kodu hesaplandı, şube belli
- [ ] Şablon seçildi (öneri Ş2); kendi şablon ise hoca onayı alındı
- [ ] Depo açıldı: `BSM461_Proje_<şube>_<grupkodu>`, 3 üye, kit kopyalandı, Bölüm 7 klasör düzeni
- [ ] `dogrula.sh --tam` ❌'sız (en az 1 bilgisayar) → `kanit/ortam.png`
- [ ] `kanit/senaryo.txt` alındı ve okundu: hız, tepe çarpanı, uyarı süresi, geç veri oranı, kayıp sınırı, saklama, p99
- [ ] Veri sözlüğü + dört kusura örnek
- [ ] 2 akış + 2 toplu soru yazıldı
- [ ] 14 günlük toplu veri S3'te; `toplu_is.py` bir kez koştu
- [ ] `kanit/olcumler.csv` ilk satırları: JSON/Parquet, kodekler, dosya sayısı, kirli kayıt, sıcak anahtar oranı
- [ ] Z1 hesabı ve Z0 taslak şeması depoda
- [ ] Rapor iskeleti (13 başlık) depoda
