# Veri sözlüğü — Şablon 2 (satış/stok) · grup G231210032 · şube 2A

> **Durum: TASLAK (Claude, 21.11.2026).** Şablon seçimi (Şablon 2) grup onayı bekliyor.
> Alan anlamları `araclar/uretici.py` kodundan okunmuştur (kaynak notu "kod"); sayılar `kanit/olcumler.csv`'deki
> satırlardan gelir ("ölçüm"). Rapora girmeden önce grup, ham olaydan 20 kayıt okuyup tabloyu doğrular.

## 1. Ham olay (Kafka `satislar` konusu ve `s3://ham/satis/…jsonl`)

Bir satır = bir mağaza işlemi (satış, iade ya da stok girişi). JSON, UTF-8.

| Alan | Tür | Anlam | Değer aralığı / biçim | Not |
|---|---|---|---|---|
| `olay_zamani` | metin (ISO-8601, UTC) | İşlemin **gerçekleştiği** an (olay zamanı) | örn. `2026-11-14T09:12:44.123Z` | Watermark ve pencereler bu alana göre. Geç olayda gönderim anından 30 sn – 30 dk öncedir (kod). Eksik/boş olamaz: ölçümde 0 kusur. |
| `siparis_id` | metin | İşlem numarası | `S` + 9 hane | Üretici her başlatıldığında `S000000001`'den yeniden sayar → **tek başına anahtar değil**; tekilleştirme anahtarı `(siparis_id, olay_zamani)` (kod). |
| `magaza_id` | tamsayı | Mağaza | 1–20 | Büyük şubeler daha sık işlem üretir (ağırlık 3/2/1, kod). |
| `urun_id` | tamsayı | Ürün | 1–500 | Zipf dağılımı: birkaç ürün olayların çoğunu üretir (**çarpık anahtar**). Kafka anahtarı da bu. |
| `adet` | tamsayı | Adet | satış/iade: 1–5 · stok girişi: 20–200 | |
| `birim_fiyat` | ondalık (TL) | Ürünün liste fiyatı | 15,00 – 2500,00 | Ürün başına sabit (kod). |
| `tur` | metin | İşlem türü | `satis` (%90) · `iade` (%4) · `stok_girisi` (%6) | Oranlar koddan; veriden doğrulanacak. |

Türetilen: `ciro = adet × birim_fiyat` (satışta +, iadede −; stok girişinde ciroya girmez — **ÖNERİ**, grup onaylamalı);
`gecikme_s = islem_zamani − olay_zamani` (akış hattında hesaplanır, `ham` Delta tablosunda).

## 2. Boyut tabloları (`s3://ham/boyut/satis/`) ve başlangıç stoğu

| Dosya | Alanlar | Satır |
|---|---|---|
| `urunler.csv` | `urun_id`, `kategori` (8 değer), `marka` (`marka-01…40`), `birim_maliyet` | 500 |
| `magazalar.csv` | `magaza_id`, `sehir` (10 şehir), `metrekare` | 20 |
| `satis_baslangic_stok.csv` | `urun_id`, `baslangic_stok` | 500 |

## 3. Bilerek konmuş veri kusurları (yönergedeki dört kusur) ve ölçülen görünümü

Hepsi 3.000.000 satırlık toplu veride **sorgu ile** görüldü (`kanit/olcumler.csv`, Z3/Z10; komut: `is/olcum_carpiklik.py`, `is/toplu_satis.py`).

| Kusur | Ölçüm (3 M satır) | Satır (CSV) |
|---|---|---|
| Çarpık anahtar | `urun_id`: en büyük anahtar payı **%21,63**; 8 bölümde en dolu/ortalama **2,27×**; tuz 0..7 ile **1,45×**. `magaza_id`: %10,72 · 2,0× → 1,39× | Z3 `urun_id_*`, `magaza_id_*` |
| Tekrar (iki kez gönderilen) | **5.940** satır = toplam − farklı satır | Z10 `tekrar_eden_satir` |
| Kirli kayıt (alan eksik / boş) | alan başına ~475–530 eksik + ~485–510 boş; `olay_zamani`'nda 0. Karantinaya ayrılan: **5.986**; temiz: **2.988.082** | Z10 `eksik_alan_*`, `bos_deger_*`, `karantina_satir`, `temiz_satir` |
| Geç olay | Toplu veride yok (geçmiş gün verisi). **Akıştan** ölçülür: `ham` tablosunda `gecikme_s > 30` oranı ve p50/p95/en büyük → Z8 watermark deneyi (`akis_olc.py`) | Z8 satırları |

Not (toplu hat): karantina 5.986 + temiz 2.988.082 = 2.994.068; 3 M − 5.940 tekrar = 2.994.060 → **8 fark**: tekilleştirme yalnız temiz
kayıtlara uygulanıyor, kusurlu kayıtlardaki tekrarlar karantinada kalıyor. Raporda açıklanacak (ya da karantinaya da `dropDuplicates` eklenecek).

## 4. KVKK notu (taslak — grup onaylamalı)

Veride **gerçek kişiye ait alan yoktur**: müşteri, kart, telefon, e-posta, ad-soyad ya da kişiye bağlanabilecek bir kimlik
alanı yok; `siparis_id` işlem numarasıdır, kişi değil. Veri üretici tarafından sentetik üretilmiştir. Bu yüzden KVKK kapsamında
kişisel veri işlenmemektedir. **Üretimde** sipariş, müşteri/kart ile eşleştirilebiliyorsa `siparis_id` dolaylı olarak kişisel veri
sayılabilir; o durumda (a) ham katmanda erişim kısıtı ve saklama süresi (kartta 1095 gün), (b) analiz katmanında takma adlandırma
(pseudonymization), (c) silme isteği için `siparis_id` ile geriye dönük silme yolu (Delta `DELETE` + `VACUUM`) gerekir.
