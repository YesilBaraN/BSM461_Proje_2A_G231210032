# Son iki gün (10–11 Aralık) — üç kişilik görev paketi

Teslim: **11 Aralık 2026 Cuma 23.59**. Teknik işler, ölçümler, rapor ve sunum hazır; bağımsız bir denetimden çıkan düzeltmeler yapıldı.
Kalan her şey **kişisel** iştir: kendi bilgisayarınızda çalıştırmak, kendi bölümünüzü savunabilmek, kendi katkınızı yazmak.
Bunları kimse sizin yerinize yapamaz; katkı beyanı kendi imzanızla hocaya gider ve sunumda **kişiye soru sorulur** (yönerge 9.3).

## Sıra (çakışma olmasın diye)
| Ne zaman | Kim | İş |
|---|---|---|
| 10 Aralık, akşama kadar | Görkem ve Ertuğrul | `git pull`, kurulum denemesi, kendi bölümünüzün komutları, **katkı satırı** ve gönderme |
| 11 Aralık, öğleye kadar | Görkem | **README sıfırdan denemesi** (kodu en az yazan üye yapar, yönerge Adım 17) ve sonucu gruba yazması |
| 11 Aralık, öğleye kadar | Ertuğrul | **Yedek ekran kaydı** (30–60 s) |
| 11 Aralık, öğleden sonra | Baran | İkisinin commit'lerini `git pull` ile alır, kendi katkı satırını yazar, teslim sırası (aşağıda) **18.00'e kadar** bitsin; 23.59'a bırakmayın |

> **Teknik doğrulama yapıldı:** 10 Aralık'ta temiz bir klondan README'nin tamamı (kurulum, 3 milyon olay, depolama ölçümleri, toplu hat, MongoDB, grafikler, iki akış işi ve doğrulamalar) 11 komutun hepsi `rc=0` ile çalıştı; çift sayım 0, stok farkı 0 (kanit/sifirdan-deneme-5-10aralik.txt). Bunu **Claude Code, Baran'ın makinesinde** yaptı. Yani aşağıdaki komutların çalıştığı biliniyor; ama bu, sizin kendi bilgisayarınızdaki denemenizin ve yönergedeki Adım 17'nin (kodu en az yazan üyenin sıfırdan denemesi) yerine **geçmez**.
>
> **Katkı satırı sırası önemli:** `rapor/rapor.html` §13'te üç satır art arda duruyor (Görkem, Baran, Ertuğrul). Aynı anda ya da komşu satırlara
> yazarsanız birleştirme çakışması çıkar. Görkem ve Ertuğrul önce, Baran en son yazar. Çakışma olursa kendi başınıza çözmeyin, Baran'a yazın.

## Katkı satırı nasıl yazılır
**Yalnız gerçekten yaptığınız işi yazın.** Aşağıdaki kutuları yalnız yaptıklarınız için işaretleyip cümleye çevirin; yapmadığınızı yazmayın.
Kodun, deneylerin ve rapor taslağının büyük bölümünün Claude Code ile yapıldığı rapor §12'de açıkça yazılı; katkı satırınız onunla çelişmemeli
(örn. "kodu yazdım" yerine "çalıştırdım, sonuçları okudum, savunmaya hazırlandım").
Ardından satırın sonuna ad ve tarih yazın. Hocaya giden bir beyandır.

---

## 1) Ahmet Görkem Yavuz

**Kendi bölümün (gelişme, rapor s. 8–14):** §7 Toplu hat, §8 Akış hattı, §9 Servis deposu ve pano. **Sunum:** slayt 3 ve 4 (3,5–7 dk).

**A. Hazırlık (PowerShell, bugün)**
```
git clone https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032.git
cd BSM461_Proje_2A_G231210032
git pull
docker compose --profile servis up -d
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```
Çıktıda ❌ olmamalı. Olursa komutu ve çıktının tamamını Baran'a gönderin; README'yi kendiniz değiştirmeyin.

**B. Kendi bölümünün komutları (bir kez çalıştırıp çıktıyı görün)**
```
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --toplu 3000000 --gun 14
docker compose exec -e MAKINE=<bilgisayar-adin> spark spark-submit is/toplu_satis.py --join broadcast
docker compose exec -e MAKINE=<bilgisayar-adin> araclar python araclar/mongo_yukle.py
docker compose exec araclar python analiz/grafikler.py
git checkout -- kanit/
```
Son satır, kendi makinenizin ölçümlerini depoya karıştırmamak içindir.

**C. Sıfırdan README denemesi (11 Aralık öğleye kadar, sen yap)** — boş bir klasörde depoyu yeniden indir ve **yalnız README'deki adımlarla** ilerle:
```
cd ..
git clone https://github.com/YesilBaraN/BSM461_Proje_2A_G231210032.git sifirdan-deneme
cd sifirdan-deneme
```
Takıldığın her adımı ve hata iletisini aynen not et, Baran'a gönder. (Bellek: toplu hat için 5 GB yeter, akış işleri için 7 GB.)

**D. Savunma:** `soru-cevap.md` (depoda değil, Baran size dosyayı gönderecek) içinden A (1–4), B (5–9), G (43–48) bölümleri ve `rapor/sunum-notlari.md`. Sıkıştığın soruyu Baran'a sor; ezber değil, kanıt dosyasını açıp bakarak anlat.

**E. Katkı satırı** (yalnız yaptıklarını işaretle):
- [ ] Kendi bilgisayarımda kurulumu ve toplu hattı çalıştırdım
- [ ] MongoDB yüklemesini ve grafik betiğini çalıştırıp çıktıyı inceledim
- [ ] README'yi sıfırdan denedim (sonuç: …)
- [ ] §7, §8, §9'u okudum; slayt 3 ve 4'ü anlatacağım
```
git pull
# rapor/rapor.html → "13. Katkı beyanı" → yalnız KENDİ satırın
git add rapor/rapor.html
git commit -m "Katki beyani: Ahmet Gorkem Yavuz"
git push
```

---

## 2) Ertuğrul Kabaoğlu

**Kendi bölümün (sonuç, rapor s. 15–22):** §10 Veri kalitesi, §11 Kırılma (puanın %20'si), §12–13 ve ekler. **Sunum:** slayt 5 ve 6 (7–10 dk).

**A. Hazırlık:** Görkem'in A adımlarının aynısı (`git pull` dahil).

**B. Akış hattı (dört ayrı terminal; ilk ikisi akış işleri, sonuncusu üretici)**
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar --partitions 3
docker compose exec spark spark-submit is/akis_satis.py --etiket demo --sorgular ham ciro --watermark-s 540 --baslangic latest
docker compose exec spark spark-submit --driver-memory 2g --conf spark.ui.enabled=false is/akis_satis.py --etiket demo --sorgular stok --watermark-s 1800 --baslangic latest
docker compose exec araclar python araclar/uretici.py --grup G231210032 --sablon satis --hiz 100 --sure 300
```
Üretim sürerken bir kez `docker compose stop kafka`, 60 saniye sonra `docker compose start kafka`; akış işine ne olduğunu not et (bizim iki koşumuzdan birinde iş öldü, birinde sürdü).
`http://localhost:4040` → "Structured Streaming" sekmesini aç.

**C. Yedek ekran kaydı (sen al, 11 Aralık öğleye kadar):** akış işleri + üretici + Spark UI "Structured Streaming" sekmesi, 30–60 saniye. Windows: `Win + Alt + R` (Xbox Game Bar). Teslim edilmez, not almaz; canlı gösterim aksarsa kullanılır.

**D. Savunma:** `soru-cevap.md` (depoda değil, Baran size dosyayı gönderecek) içinden D (19–25), F (33–42), H (49–52) ve `rapor/sunum-notlari.md`. Özellikle: ciro için neden 540 s, stok için neden ayrı işte 1800 s; "tam bir kez"in sınırı; Kafka kesintisinde işin neden ölebildiği ve neden her zaman ölmediği.

**E. Katkı satırı** (yalnız yaptıklarını işaretle):
- [ ] Kendi bilgisayarımda kurulumu denedim
- [ ] Akış hattını (iki iş + üretici) çalıştırdım ve Spark UI'da izledim
- [ ] Kafka'yı durdurup başlattım, sonucu not ettim
- [ ] Yedek ekran kaydını aldım
- [ ] §10, §11'i okudum; slayt 5 ve 6'yı anlatacağım
```
git pull
# rapor/rapor.html → "13. Katkı beyanı" → yalnız KENDİ satırın
git add rapor/rapor.html
git commit -m "Katki beyani: Ertugrul Kabaoglu"
git push
```

---

## 3) Baran Yeşilyurt

**Kendi bölümün (giriş, rapor s. 1–7):** özet, §3 Mimari, §4 Ölçek, §5 Depolama, §6 Bölümleme. **Sunum:** slayt 1 (omurga) ve slayt 2 (Delta, depolama), 0–3,5 dk.

**Bugün**
- Savunma: `soru-cevap.md` C (10–18), E (26–32), F (33–37). Slayt 2 (Delta, depolama) için ilgili soruları kendi cümlelerinle cevapla.
- İstersen kesme deneyini kendin bir kez yap (`rapor/gorev-paylasimi.md`, "Baran" bölümü). Uyarı: `yavas-yaz` ana `tablolar/satis` tablosunu üzerine yazar; sonra `toplu_satis.py --join broadcast` ile yeniden kurulur. **Yarın teslimden önce yapma.**

**11 Aralık: teslim sırası** (her adımdan sonra `powershell -ExecutionPolicy Bypass -File rapor\teslim_kontrol.ps1`)
1. `git pull` ile Görkem ve Ertuğrul'un commit'lerini al; **sonra** kendi katkı satırını yaz, commit et, gönder.
2. Depoyu açık yap, **gizli pencerede** açılıp açılmadığına bak:
```
gh repo edit YesilBaraN/BSM461_Proje_2A_G231210032 --visibility public --accept-visibility-change-consequences
```
3. Etiket (bundan sonra commit atma):
```
git tag teslim
git push origin teslim
git rev-parse teslim
```
4. Kapağa commit kimliğini yazarak PDF'leri yeniden üret (üretilen PDF'i **commit etme**; yalnız SABIS'e yükle):
```
powershell -ExecutionPolicy Bypass -File rapor\pdf_uret.ps1 -Commit <3. adımdaki kimlik>
```
5. SABIS'e iki dosyayı yükle: `BSM461_Proje_2A_G231210032.pdf` ve `BSM461_Proje_2A_G231210032_sunum.pdf`. Yüklemeyi grubun **bir** üyesi yapar.
6. Depoyu sunumlar bitene kadar silme, gizleme.

---

## Üçünüzün ortak hazırlığı (10–12 Aralık)
- Sunum provası, 10 dakikayı geçmeyin: slaytlar sırayla 1 → 6. Birbirinize `rapor/sunum-notlari.md` ve `soru-cevap.md`'den **bölümü sizin olmayan** soruları sorun; soru, o kısmı yapmayan üyeye de gelebilir.
- Bilmediğiniz soruda "ölçmedik" ya da "bilmiyoruz, ama şuna bakardık" demek, uydurmaktan her zaman iyidir.
