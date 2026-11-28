# explain() yorumu — Z5 · rapor §7 taslağı

> **Kaynak:** `kanit/explain-t{1,2}-{broadcast,sortmerge}-sp8.txt` ve `…-broadcast-sp{2,64,200}.txt` (gerçek veri, grup `G231210032`, 3 M satır).
> Planlar `AdaptiveSparkPlan isFinalPlan=false` — yani **çalıştırma öncesi** plan; AQE çalışırken bölüm sayısını birleştirebilir. Süre ölçümleri `kanit/olcumler.csv` Z5 satırlarındadır.
> Plan okumaları gözlemdir; **hangi stratejinin seçileceği grup kararıdır** (`ÖNERİ` satırları).

## T1 — kategori bazında adet, ciro, iade oranı, brüt kâr (en çok satan / en çok iade edilen)

### Broadcast planı (`explain-t1-broadcast-sp8.txt`) — 2 shuffle + 1 broadcast
| Düğüm | Plandan okunan | Neden orada |
|---|---|---|
| `Scan parquet` (Delta `s3a://tablolar/satis`) | `PushedFilters: [In(tur,[iade,satis]), IsNotNull(urun_id)]` · `ReadSchema: struct<urun_id,adet,birim_fiyat,tur,tutar>` | **Sütun budama:** yalnız 5 sütun okunuyor (`olay_zamani`, `siparis_id`, `magaza_id` gibi sütunlar okunmuyor). **Filtre aşağı itme:** `tur` ve `urun_id IS NOT NULL` Parquet okuyucusuna iniyor (filtre okuyucuya iletilir; bu veride satır grubu atlanamadığı için eleme Filter düğümünde olur). `PartitionFilters` yok: sorgu 14 günün tamamını kapsıyor, `tarih` bölümünü atlayacak bir koşul yok. |
| `Scan csv` (`urunler.csv`) | `PushedFilters: [IsNotNull(urun_id)]`, `Batched: false` | Boyut tablosu CSV (500 satır); CSV okuyucusu vektörlü değil, ama küçük olduğu için önemsiz. |
| `BroadcastExchange (6)` + `BroadcastHashJoin Inner BuildRight` | `HashedRelationBroadcastMode` | 500 satırlık boyut tablosu her yürütücüye yayınlanıyor; **büyük tablo (3 M satır) join için hiç karıştırılmıyor** (shuffle yok). |
| `HashAggregate (9)` → `Exchange hashpartitioning(kategori, 8) (10)` → `HashAggregate (11)` | iki aşamalı toplama | **Kısmi toplama** önce her bölümde yapılıyor, yalnız kategori başına birkaç satır karıştırılıyor (8 kategori). Shuffle, `groupBy(kategori)` için gerekli: aynı kategorinin bütün kısmi toplamları aynı bölüme gelmeli. |
| `Exchange rangepartitioning(ciro DESC, 8) (13)` → `Sort (14)` | küresel sıralama | `orderBy(ciro desc)` toplam sıralama ister: aralık bölümleme + sıralama. Veri 8 satır olduğu için maliyeti yok denecek kadar küçük ama plan yine de bir shuffle koyuyor. |

### Sortmerge planı (`explain-t1-sortmerge-sp8.txt`) — 4 shuffle, broadcast yok
- Join'in **iki tarafı da** `Exchange hashpartitioning(urun_id, 8)` ile karıştırılıp `Sort` ediliyor, sonra `SortMergeJoin`: 3 M satırlık Delta tablosunun tamamı ağ/disk üzerinden `urun_id`'ye göre dağıtılıyor.
- Üstüne broadcast planındaki iki shuffle (kategori toplaması, `ciro` sıralaması) aynen duruyor → toplam **4 shuffle** (broadcast planında 2 shuffle + 1 broadcast).
- Sortmerge'de `urun_id` çarpık olduğu için (en büyük anahtar %21,63; 8 bölümde en dolu/ortalama 2,27×, `kanit/olcumler.csv` Z3) join'in bir tarafı bir bölümde yığılır → bir görev diğerlerinden uzun sürebilir (Spark UI'da görev süresi dağılımı bakılmalı; **görüntü kullanıcıdan bekleniyor**).

## T2 — mağaza × haftanın günü ciro, m² başına ciro

### Broadcast (`explain-t2-broadcast-sp8.txt`) — 2 shuffle + 1 broadcast
- Scan: `PushedFilters: [IsNotNull(tur), EqualTo(tur,satis), IsNotNull(magaza_id)]`, `ReadSchema: struct<magaza_id,tur,tr_ts,tutar>` — **yalnız satış** satırları ve 4 sütun okunuyor.
- `magazalar.csv` (20 satır) broadcast ediliyor.
- İki `Exchange`: önce `hashpartitioning(magaza_id, sehir, metrekare, gun_no, tarih, 8)` (gün başına toplam için), sonra `…gun_no, 8` (tarih sütunu düştükten sonraki ikinci toplama; "haftanın günü" ortalaması için).

### Sortmerge (`explain-t2-sortmerge-sp8.txt`) — 2 shuffle
- Join'in iki tarafı `hashpartitioning(magaza_id, 8)` ile karıştırılıyor. Sonraki `groupBy` anahtarları `magaza_id`'yi içerdiği için bölümleme zaten uygun; **toplamalar için ek `Exchange` yok** (4 `HashAggregate` ardışık).
- Yani T2'de sortmerge planı shuffle **sayısı** bakımından broadcast ile aynı (2 ↔ 2) ama **farklı** şeyi karıştırıyor: broadcast planında toplama ara sonuçlarını, sortmerge planında 3 M satırlık girdiyi.

## Shuffle bölüm sayısı (T1 · broadcast · `…-sp2/8/64/200.txt`)
- Yalnızca iki `Exchange`'in argümanı değişiyor: `hashpartitioning(kategori, N)` ve `rangepartitioning(ciro DESC, N)`, N ∈ {2, 8, 64, 200}. Yalnız **8 kategori** olduğundan N>8 için çoğu bölüm boş kalır (AQE bunları çalışma anında birleştirebilir).

## Ölçülen süreler (3 tekrar, makine BARAN-16GB; bkz. `olcumler.csv` Z5)
| Plan | T1 ortalama | T2 ortalama |
|---|---|---|
| broadcast, sp=8 (iki ayrı koşu) | 2,28 / 2,24 s | 1,81 / 1,79 s |
| sortmerge, sp=8 | 3,54 s (ilk tekrar 5,81 s) | 2,10 s |
| broadcast sp=2 / 64 / 200 | 2,61 / 2,91 / 2,49 s | 1,66 / 1,78 / 1,93 s |

**Okuma (dürüst):**
- T1'de sortmerge, broadcast'ten ~1,0–1,3 s yavaş; fark ilk tekrardaki soğuk koşudan (5,81 s) büyük ölçüde etkileniyor, sonraki iki tekrar 2,43 / 2,38 s (broadcast: 1,87 / 1,52 s). **Yön tutarlı (broadcast hızlı), büyüklük küçük.**
- T2'de fark 0,1–0,3 s: **gürültü düzeyinde**.
- Shuffle bölüm sayısı 2–200 arasında anlamlı fark vermiyor (aynı planın tekrarları arasındaki oynama, bölüm sayıları arasındaki farktan büyük). Veri küçük (3 M satır) ve toplama sonucu 8–160 satır olduğu için beklenen bir sonuç; fark yaratması için veri ya da çarpıklık büyümeli.
- Tek makine, yerel mod, AQE açık, bellek 1 GB sürücü → bu sayılar **üretimdeki küme davranışını temsil etmez**; raporda bu sınır yazılmalı.

## ÖNERİ (onay bekliyor)
1. Boyut tabloları küçük (500 ve 20 satır) ve hızlı değişmiyor → **broadcast join**; gerekçe: büyük tablonun shuffle'ını tamamen kaldırıyor, ölçüm de yön olarak destekliyor (T1: ~1 s). Alternatif: sortmerge — boyut tablosu yürütücü belleğine sığmayacak kadar büyürse (`spark.sql.autoBroadcastJoinThreshold` aşılırsa) kaçınılmaz olur; `urun_id` çarpıklığı orada tuzlama ister (Z3).
2. Bölüm sayısı: 8 kalsın (8 kategori, tek makine). 200 varsayılanı bu veri için gereksiz boş görev üretir; ölçümde fark olmaması "değiştirmeye değmez"i gösterir.
3. İkinci performans adayı olarak **Parquet/zstd** ve **küçük dosya birleştirme (`OPTIMIZE`)** önce/sonra ölçülebilir (DEVAM.md "Sıradaki adım" §4).
