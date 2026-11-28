# CLAUDE.md — BSM 461 Büyük Veriye Giriş dönem projesi: devir notu

> Bu klasör **BSM 461** projesidir. Üst klasörde BSM 429 (veri madenciliği) için ayrı bir CLAUDE.md olabilir;
> **oradaki görevler burada uygulanmaz.** En temizi: bu `buyuk-veri/` klasörünü kişisel bilgisayarda ayrı bir yere
> kopyalayıp Claude Code'u orada açmak.
> Dil: Türkçe. Yazıldığı gün: 21.11.2026. Yazıldığı ortamda Docker yoktu; aşağıdaki kodların hiçbiri gerçek hatta
> çalıştırılmadı. Claude bu notu okuyunca görevleri **sırayla** uygular; **DUR** yazan yerde kullanıcıya sorar.

## 1. Proje — beş satırda
- Sakarya Üni. BSM 461, Dr. Öğr. Üyesi Sümeyye Kaynak. Uçtan uca büyük veri hattı: üretici → Kafka → Spark (toplu + akış) → S3 / Parquet / Delta → servis deposu → pano. 13 zorunlu bileşen (Z0–Z12).
- **Teslim 11 Aralık 2026 Cuma 23.59.** Geç teslim yok. Rapor PDF (≤25 s.) + sunum PDF → SABIS; kod + `kanit/` → açık GitHub deposu `BSM461_Proje_<şube>_<grupkodu>`; `git tag teslim`.
- Puan: Z11 "nerede kırılır" 20 · Z5 toplu 10 · Z8 akış 10 · sunum 10 · Z0 mimari 8 · Z3 7 · Z10 7 · Z2 5 · Z7 5 · düzen+YZ 5 · Z6 4 · Z1 3 · Z4 3 · Z9 3.
- Puanlama: yapılmış + **ölçümle** gerekçeli + alternatif tartışılmış = tam; gerekçesiz = %40; söz edilmemiş = 0.
- Aynı grubun BSM 429 projesi 14–18 Aralık'ta teslim; iki proje çakışıyor.

## 2. Klasördeki dosyalar
| Yol | Ne |
|---|---|
| `buyuk-veri-yonerge.pdf` | Yönerge (27 s.). **Kural kaynağı budur.** Tereddütte buna bak. |
| `BUYUK-VERI-PLAN.md` | Çalışma planı. **Önce "21 Kasım güncellemesi" bölümü**: kalan 20 günün takvimi. |
| `KURULUM.md` | Kişisel bilgisayarda ne kurulacak, ne inecek, bellek ayarı, ilk çalıştırma, sık sorunlar. G1'de bunu izle. |
| `ARASTIRMA.md` | Kit kodunun çözümlemesi, aday senaryo kartları, teknik notlar, deney reçeteleri, doğrulanmamışlar listesi. **Görevlere başlamadan oku.** |
| `kit/` | Dersin başlangıç kiti, 21.11.2026'da klonlandı (commit `11d3993`). Dokunulmadı. İçinde kendi `.git` klasörü var. |
| `taslak/` | Bu ortamda yazılan taslaklar; depo düzenini (yönerge Bölüm 7) taklit eder. Aşağıda. |

`taslak/` içeriği:
| Dosya | Bileşen | Durum |
|---|---|---|
| `araclar/senaryo_hesap.py` | Z1, Z8 hesabı (ölçek, bölüm sayısı, watermark ↔ kayıp modeli) | **Çalıştırıldı**, Docker gerekmez |
| `is/olcum.py` | `kanit/olcumler.csv` yazıcısı, süre ölçer, klasör boyutu | çalıştırılmadı |
| `is/olcum_bicim.py` | Z2, Z4: JSON ↔ Parquet, üç kodek, sorgu süresi (her şablon) | çalıştırılmadı |
| `is/olcum_carpiklik.py` | Z3: aday anahtar dengesi, tuzlama önce/sonra (her şablon) | çalıştırılmadı |
| `is/toplu_satis.py` | Z5, Z10: Şablon 2 toplu hat, iki toplu soru, explain, join ölçümü | çalıştırılmadı |
| `is/delta_deney.py` | Z7: ikinci yazma, zaman yolculuğu, yarıda kesme (her şablon) | çalıştırılmadı |
| `is/akis_satis.py` | Z8: Şablon 2 akış hattı, üç sorgu, tekilleştirme, MERGE | çalıştırılmadı; §8.4 belirsizliği var |
| `is/akis_olc.py` | Z8: watermark ve yeniden başlatma deneylerinin sayımı | çalıştırılmadı |
| `araclar/mongo_yukle.py` | Z6: sonuçları MongoDB'ye yükler, p99 ölçer | çalıştırılmadı |
| `analiz/grafikler.py` | Z10: iki grafik | çalıştırılmadı (matplotlib eklenmeli) |
| `rapor/RAPOR-ISKELET.md` | 13 bölümlük rapor iskeleti, boş tablolar | doldurulacak |
| `kanit/olcumler.csv` | yalnız başlık satırı | — |

## 3. Kırmızı çizgiler (yönergeden)
1. **Ölçülmemiş sayı yazılmaz.** Rapora giren her sayı `kanit/olcumler.csv`'de bir satırdır (ne, kaç kez, veri boyutu, makine). Ölçmediğini ölçmüş gibi yazmak o bileşeni sıfırlar. `ARASTIRMA.md`'deki **[BENZETİM]** sayıları rapora girmez.
2. **Kararlar grubundur.** Claude kodu yazar, ölçümü alır, seçenekleri ve **öneriyi** sunar; mimari kararı ve gerekçeyi grup verir ve sunumda savunur. Rapor metnindeki "çünkü" cümlelerini grup onaylamadan kesinleştirme; `ÖNERİ (onay bekliyor):` ön ekiyle yaz.
3. **Uydurma kaynak yok** (−10). Kaynakçaya yalnız gerçekten açılıp okunan kaynak girer.
4. **README sıfırdan çalışmalı.** Çalışmazsa Z5 ve Z8 yarı puan. Kitte değiştirilen her şey (compose, Dockerfile, spark-defaults) README'de yazılır.
5. **YZ beyanı zorunlu.** Claude'un yaptığı her iş `DEVAM.md` → "YZ kullanım günlüğü" başlığına bir satır olarak eklenir (tarih, adım, ne kadar); rapor §12 buradan yazılır.
6. Desenler üreticinin kodundan değil **veriden** gösterilir: her bulgu bir sorgu ve bir ölçümle.
7. Ham veri (büyük dosyalar) depoya konmaz; üretici komutu README'ye yazılır.
8. **Hiçbir dosya silinmez.** Değiştirilecek dosyanın önce `_yedek/` altına tarihli kopyası alınır. `docker compose down -v` bütün veriyi siler: yalnız kullanıcı açıkça isteyince.
9. Çalışmayan şeye "çalıştı" denmez. Bir bileşen yapılamadıysa raporda nedeni ve nasıl yapılması gerektiği yazılır ("Kısmi" puan alır; söz edilmeyen sıfırdır).
10. Başka grubun kodu ya da raporu kullanılmaz.

## 4. Görevler

### G0 · Durum tespiti — **DUR**
Kullanıcıya sor ve cevapları `DEVAM.md` → "Sabitler" başlığına yaz:
1. BSM 461 grubunun üyeleri ve numaraları? Şube? → **grup kodu** (bkz. `ARASTIRMA.md` §2: harf farkı varsa hocanın cevabı gerekli).
2. Şablon? (öneri Şablon 2; gerekçe `ARASTIRMA.md` §4)
3. 21 Kasım'dan bu yana ne yapıldı? Depo açıldı mı?
4. Bilgisayarın adı / RAM'i (ölçümlerde `MAKINE` olarak yazılacak).
5. Ders notları (H1 eşik tablosu, haftalık "Tuzak Köşesi" tabloları) klasöre konabilir mi? Z1 ve Z11 onlara dayanır.
Grup kodu ya da şablon belli değilse G1'i (kurulum) yine yap; G3'ten öteye **geçme**.

### G1 · Ortam
1. Docker Desktop çalışıyor mu (`docker version`)? Docker belleği ≥ 7 GB mı (Windows/WSL2: `%UserProfile%\.wslconfig` → `[wsl2]` `memory=7GB`, `wsl --shutdown`)? Ayar değişikliğini kullanıcıya yaptır.
2. Proje deposunu kur: yeni klasör `BSM461_Proje_<şube>_<grupkodu>`; `kit/` içeriğini (**`.git` hariç**) köke kopyala; `taslak/` içeriğini üstüne kopyala (`is/`, `araclar/`, `analiz/`, `kanit/`, `rapor/`); bu `CLAUDE.md`, `ARASTIRMA.md` ve plan dosyasını `belgeler/` altına al. `git init`. GitHub'a göndermeyi kullanıcı yapar.
3. `docker compose up -d` → `docker compose ps` (kafka ve s3 "healthy").
4. PowerShell: `docker compose exec araclar python araclar/dogrula.py` ve `docker compose exec spark spark-submit is/dogrula_spark.py` (ilk koşu ~300 MB indirir).
**Bitti:** çıktıda ❌ yok. Kullanıcı ekran görüntüsünü `kanit/ortam.png` olarak kaydeder (Claude ekran görüntüsü alamıyorsa kullanıcıdan ister).

### G2 · Senaryo ve veriyi tanıma (Adım 3–4)
1. `docker compose exec araclar python araclar/senaryo.py --grup <kod> --sablon <şablon>` → çıktıyı `kanit/senaryo.txt`'ye yaz.
2. Üreticiyi 10 s çalıştır, konudan 20 olay oku (`ARASTIRMA.md` §6). Veri sözlüğünü `rapor/veri-sozlugu.md`'ye yaz.
3. `python araclar/senaryo_hesap.py --grup <kod> --sablon <şablon>` (bayt ölçümü G3'ten sonra eklenir).
4. İki akış + iki toplu soru için **öneri** yaz; grup onaylar. — **DUR**
5. KVKK notu taslağı.
**Bitti:** senaryo kartı, veri sözlüğü, dört soru (onaylı).

### G3 · Toplu veri ve depolama ölçümleri (Adım 6–7 · Z2, Z3, Z4, Z10)
1. `uretici.py --grup <kod> --sablon <şablon> --toplu 3000000 --gun 14`.
2. `MAKINE` ile: `is/olcum_bicim.py`, sonra `is/olcum_carpiklik.py --adaylar …` (Şablon 2: `urun_id magaza_id siparis_id`).
3. Kafka tarafında bölüm dengesi: konuyu doldur, `kafka-get-offsets.sh` ile bölüm başına sayıyı ölç, CSV'ye elle ekle.
4. Hataları düzelt; her düzeltmeyi `DEVAM.md` → "Düzeltmeler"e yaz.
5. `senaryo_hesap.py`'yi ölçülen `--bayt` ve `--parquet-oran` ile yeniden çalıştır; çıktıyı `kanit/z1-hesap.txt`'ye kaydet.
**Bitti:** `olcumler.csv`'de Z1, Z2, Z3, Z4 satırları var; dört kusurun her birine veriden bir örnek gösterilebiliyor (geç olay örneği akıştan).

### G4 · Toplu hat (Adım 8 · Z5, Z10)
1. `is/toplu_satis.py --join broadcast`, sonra `--join sortmerge --yalniz-olcum`. Başka şablonsa aynı kalıbı o şablona uyarla.
2. `kanit/explain-*.txt` dosyalarını oku; **her Exchange** için "neden orada", `PushedFilters`, `ReadSchema`, join stratejisi → rapor §7 taslağı.
3. İş çalışırken kullanıcıdan Spark UI görüntülerini iste (`kanit/spark-ui-*.png`). — **DUR (kullanıcı işi)**
4. İkinci bir performans adayı ölç (shuffle bölümü 2 / 8 / 64 / 200). En anlatılabilir olanı öner.
5. `analiz/grafikler.py` → iki PNG + bulgu cümlesi önerileri (sayıyla).
**Bitti:** explain yorumu, önce/sonra ölçümü (3 tekrar), kirli veri tablosu, iki grafik.

### G5 · Tablo biçimi, servis deposu, pano (Adım 9, 10, 12 · Z7, Z6, Z9)
1. `is/delta_deney.py --adim ikinci-yazma`. Yarıda kesme deneyini kullanıcıyla birlikte yap (kesmeyi o yapar); Delta ve çıplak Parquet için ayrı ayrı. — **DUR (kullanıcı işi)**
2. `docker compose --profile servis up -d` → `araclar/mongo_yukle.py`. Erişim deseni tablosu + alternatif tartışması **önerisi**.
3. Pano: grup Python grafiği mi Kibana mı seçecek? — **DUR**
**Bitti:** iki sürüm + zaman yolculuğu + kesme deneyi sonucu; erişim deseni tablosu ve ölçülen p99; bir pano görüntüsü.

### G6 · Akış hattı (Adım 11 · Z8) — en riskli; mümkünse G4 ile aynı günlerde başlat
1. Konuyu grubun kararlaştırdığı bölüm sayısıyla yeniden oluştur.
2. `is/akis_satis.py` ilk koşu: **önce `ARASTIRMA.md` §8.4**. Reddedilirse oradaki sırayla çöz.
3. Watermark deneyi (iki koşu) ve yeniden başlatma deneyi: reçete `ARASTIRMA.md` §8.5; sayım `is/akis_olc.py`.
4. Modelin öngördüğü kayıp (`senaryo_hesap.py`) ile ölçüleni yan yana koy; farkı açıkla.
5. Teslim garantisi cümlesi **önerisi** + kanıtı.
**Bitti:** iki geç-veri oranının ölçümü, yeniden başlatma sonucu, iki akış sorusunun cevabı tabloda.

### G7 · Kırılma (Adım 14 · Z11 · 20 puan)
1. En az üç kırılma noktası (plan dosyası §4'te 10 aday; ders notlarındaki Tuzak Köşesi varsa önce o).
2. En az birini, tercihen ikisini dene: Kafka durdur/başlat, tepe hız, `--gec-orani 0.5`. Her deneyde: ne görüldü · neye bakınca · üretimde ne yapılır. Terminal çıktılarını `kanit/kirilma-deneyi-*.txt`'ye kaydet.
**Bitti:** tablo ≥ 3 satır, ≥ 1 deney kanıtlı.

### G8 · Rapor, README, son kontrol (Adım 13, 15, 16, 17)
1. `rapor/RAPOR-ISKELET.md`'yi doldur: her sayıyı CSV'den al. Sonunda **ters kontrol**: raporda olup CSV'de olmayan sayı var mı?
2. Z0: omurga şeması (her kutuda ürün + sürüm, `ARASTIRMA.md` §1) ve garanti tablosu; sadeleştirmeler tablosu (`ARASTIRMA.md` §9).
3. README: sıfırdan komutlar, kitte neyin değiştiği, üretici komutu.
4. Sıfırdan çalıştırma denemesi boş klasörde. `down -v` gerekiyorsa önce kullanıcıya sor. — **DUR**
5. PDF'e çevirme, `git tag teslim`, GitHub'a gönderme ve SABIS yüklemesi **kullanıcının** işidir; komutları hazır ver.
**Bitti:** ≤ 25 sayfa, 13 başlık dolu, README ile sıfırdan ayağa kalkıyor.

## 5. Her oturumun sonunda
`DEVAM.md`'yi güncelle: Sabitler · Biten görevler · Düzeltmeler · Grup kararı bekleyenler · YZ kullanım günlüğü · Sıradaki adım.
