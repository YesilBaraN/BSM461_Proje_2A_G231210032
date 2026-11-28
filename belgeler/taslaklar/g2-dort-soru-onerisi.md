# G2 · Dört soru — **ONAYLANDI** (21.11.2026, kullanıcı sohbette "Onaylıyoruz" dedi)

> **Onaylanan:** Şablon 2 (satış/stok) ve aşağıdaki dört soru (A1, A2, T1, T2). **Hâlâ açık** olan kararlar en alttaki
> "Onay bekleyen tasarım kararları" tablosunda (Kafka bölümü, watermark/kip, kodek, eşik, pano).
> Kararı grup verir ve sunumda savunur; aşağıdakiler taslak betiklerin (`is/akis_satis.py`, `is/toplu_satis.py`)
> zaten cevapladığı sorulardır. Değiştirmek isterseniz betik de değişir. Senaryo: `kanit/senaryo.txt`
> (900 olay/s · uyarı ≤600 s · geç veri %5 ≤30 dk · kayıp ≤%0,1 · saklama 1095 gün · p99 ≤200 ms).

| # | Tür | Soru | Neden bu soru (kartla ilişkisi) | Betik |
|---|---|---|---|---|
| A1 | Akış | Her mağazanın **dakikalık cirosu ve işlem sayısı** nedir; bir mağazada ciro ani düşüyor mu? | Pencereli toplama + watermark: geç veri (%5, ≤30 dk) sonucu değiştirir → kayıp ↔ gecikme çekişmesini doğrudan gösterir. Uyarı sınırı 600 s. | `akis_satis.py` · `ciro` sorgusu |
| A2 | Akış | Hangi ürünün **anlık stoğu** kritik eşiğin (şimdilik 20 adet) altına düştü? | Durum tutan, penceresiz toplama; iade/stok girişi ile eksi stok gibi veri kalitesi bulgusu çıkar. Eşiğin gerekçesini grup yazar. | `akis_satis.py` · `stok` sorgusu |
| T1 | Toplu | **Kategori bazında** adet, ciro, iade oranı, brüt kâr: en çok satan ve en çok iade edilen kategori hangisi? | Boyut tablosuyla join (broadcast ↔ sortmerge, Z5 ölçümü); sıralama sorusu. | `toplu_satis.py` · T1 |
| T2 | Toplu | **Mağaza × haftanın günü** ciro ve **m² başına** ciro: hangi mağaza ve hangi gün öne çıkıyor? | İkinci join; haftalık desen (grafikte en yoğun gün Cuma; `analiz/grafikler.py` çıktısı) ve mağaza karşılaştırması. | `toplu_satis.py` · T2 |

## Onay bekleyen tasarım kararları (şimdiki varsayılan → alternatif)
| Karar | Şimdiki varsayılan | Alternatif / not |
|---|---|---|
| Şablon | 2 (satış/stok) | Diğer şablonlar için betikler yok; geçmek yeni iş demek. |
| Kafka bölüm sayısı, anahtar | **KARAR: 3 · `urun_id`** (21.11.2026) | Ölçülen Kafka dengesi 1,25× (`kanit/kafka-bolum-dengesi.txt`); alternatifler: `magaza_id`, 6 bölüm. |
| Watermark / çıktı kipi | **KARAR: yol (b), watermark kısa** (21.11.2026); değer **540 s (grup onayladı, 21.11.2026)** · `update` + `foreachBatch` MERGE | Kayıp sınırı %0,1 aşılır, raporda ödün olarak yazılır. Reddedilen: (a) erken uyarı + 1800 s, (c) ham olaydan uyarı. |
| Parquet kodeği | **KARAR: snappy** (21.11.2026) | zstd daha küçük (oran 0,064 ↔ 0,121) ve sorgusu daha hızlı; grup depolama farkını kabul etti. |
| Kritik stok eşiği | **KARAR: 20 adet** (21.11.2026) | Gerekçeyi grup yazacak (ölçülmüş bir gerekçe yok). |
| Pano aracı | **KARAR: Python grafikleri** (21.11.2026) | Kibana reddedildi (ek servis, bellek). |
| Servis deposu | **KARAR: MongoDB** (21.11.2026) | Elasticsearch reddedildi (ek bellek, ölçülmedi). |
| Teslim garantisi | **KARAR: etkin olarak tam bir kez** (21.11.2026) | Kanıt: yeniden başlatma deneyi; sınır: Kafka saklama süresi < lag ise iş durur. |
