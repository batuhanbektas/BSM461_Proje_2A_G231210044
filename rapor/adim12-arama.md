# Adım 12 — Arama ve pano (Z9) · rapor bölüm 9 taslağı (arama / pano kısmı)

Bütün sayılar `kanit/olcumler.csv` (ham çıktı: `kanit/adim12_arama.csv`; sorgu gövdeleri, analizör çıktıları ve ilk
sonuçlar: `kanit/adim12_sorgular.txt`; pano görüntüsü: `kanit/kibana-pano.png`).
Depo: Elasticsearch 8.15.3 tek düğüm (heap 768 MiB), Kibana 8.15.3 (`--profile arama --profile pano`).
Veri: Delta `s3a://tablolar/log` (2.994.039 olay, 14 gün, `--bitis 2026-12-04`).
Yükleme: `is/arama_yukle.py` (Spark → ES) · ölçüm: `araclar/arama_olcum.py` · pano: `araclar/pano_kur.py`
(`pano/web-loglari.ndjson`), görüntü: `is/pano_goruntu.sh` (2026-12-06; KVKK düzeltmesinden sonra indeks takma adlı
Delta'dan yeniden kuruldu ve yeniden ölçüldü). Önce kitin örneği (`arama_ornek.py`)
çalıştırıldı: 2.000 haber, "enflasyonlarından" → `enflasyon`, 123 sonuç.

## Neden arama ayrı bir depo
- Servis deposu (Adım 9, MongoDB) toplu işin **önceden hesapladığı** küçük sonuçları anahtarla okuyor. Arama ise
  **ham olaylara**, önceden bilinmeyen koşullarla bakıyor: "3 Aralık'ta ürün sayfalarında 5xx alan en yavaş istekler",
  "bu IP son ne yaptı".
- Spark her soruda tabloyu baştan tarıyor (Adım 8: soru 4, 1,20 s). ES'te ters indeks ve sütun deposu (doc values)
  hazır: arama 1–2 ms, ham 3 M olayın toplaması 103–167 ms (aşağıda).

## Eşleme (mapping) ve analizör
`is/arama_yukle.py` · indeks `web-loglari` · dinamik eşleme kapalı (`"dynamic": "strict"`).

| Alan | Tür | Neden |
|---|---|---|
| `olay_zamani` | date | zaman aralığı süzgeci, saatlik toplama, Kibana'nın zaman alanı |
| `ip_takma` | keyword | **ham IP yok** (KVKK, Adım 3-4): Delta'daki takma ad olduğu gibi, MongoDB `ip_ozet`'iyle aynı |
| `ulke`, `kurum_turu` | keyword | `ip_bilgisi.csv` ile yüklemede join (2.000 IP, takma ad üzerinden, broadcast) → sorguda join yok |
| `yontem` | keyword | süzgeç, toplama |
| `yol` | keyword | tam eşleşme ve toplama (en çok hata üreten yollar) |
| `yol.agac` | text, `path_hierarchy` | `/urun/241` → `/urun`, `/urun/241`: "/urun" araması bütün ürün sayfalarını buluyor |
| `yol.standart` | text, `standard` | yalnızca karşılaştırma için (aşağıda); üretimde kaldırılır |
| `durum` | short | aralık süzgeci (`≥ 500`) |
| `bayt`, `sure_ms` | integer | sıralama, aralık, ortalama/yüzdelik |
| `ajan` | text, `standard` | tarayıcı/bot adıyla kelime araması (`googlebot`, `windows`) |
| `ajan.ham` | keyword | tam değer, önek (`Googlebot`), toplama |

- **Dinamik eşleme neden kapalı:** ES alan türünü ilk belgeden tahmin ederdi (ör. `durum` → long, her metin →
  text + keyword ikilisi → boşa yer). Beklenmeyen bir alan gelirse yükleme hata veriyor, sessizce yeni alan açılmıyor.
- **Türkçe analizör kullanılmadı:** yol ve tarayıcı değerleri ASCII, İngilizce kalıplar; kökü bulunacak Türkçe
  metin yok. Kitteki `turkce` analizörü (kök bulma) şablon 4'ün işi. [Yorum]
- **1 birincil parça, 0 kopya:** tek düğüm, kopyanın konacağı ikinci düğüm yok (Adım 7). 3 M belge tek parçaya
  rahat sığıyor.

**Analizör karşılaştırması** — aynı sorgu farklı alanlarda kaç sonuç getiriyor (doğru sayı keyword alanından;
Delta'daki sayımla aynı):

| Sorgu | Alan (analizör) | Sonuç | Doğru | |
|---|---|---|---|---|
| `/urun` | `yol` (keyword, tam eşleşme) | 0 | 1.149.657 | bulamadı |
| `/urun` | `yol.agac` (path_hierarchy) | 1.149.657 | 1.149.657 | ✓ |
| `/urun` | `yol.standart` (standard) | 1.149.657 | 1.149.657 | ✓ |
| `/urun/241` | `yol.agac` | 2.475 | 2.475 | ✓ |
| `/urun/241` | `yol.standart` | **1.149.973** | 2.475 | ✗ +1.147.498 |
| `app` (→ `/static/app.js`) | `yol.standart` | 0 | 153.903 | bulamadı |
| `bot` | `ajan` (standard) | 0 | 498.664 | bulamadı |
| `googlebot` | `ajan` (standard) | 498.664 | 498.664 | ✓ |
| `Googlebot` | `ajan.ham` (keyword, tam) | 0 | 498.664 | bulamadı |
| `Googlebot` önek | `ajan.ham` (prefix) | 498.664 | 498.664 | ✓ |
| `*bot*` | `ajan.ham` (wildcard, baştan joker) | 498.664 | 498.664 | ✓ |

- **Standard analizör yolu kelimelere bölüyor ve yapıyı kaybediyor:** `/urun/241` → `urun`, `241`. Eşleşme VEYA ile
  → bütün ürün sayfaları geliyor. Üstüne `241` içeren alakasız `/api/stok/241` (316 istek) da geliyor.
  `path_hierarchy` hem "bu ürün" hem "bütün ürünler" sorusunu doğru cevaplıyor.
- **Standard analizör kelimenin içini aramıyor:** `app.js` tek belirteç (`app` aranınca 0), `Googlebot/2.1` →
  `googlebot`, `2.1` (`bot` aranınca 0). Bot trafiğini bulmak için tam ad (`googlebot`) ya da keyword önek gerekiyor.
- **Keyword tam değer istiyor:** `Googlebot` aranınca 0 (değer `Googlebot/2.1`). Önek ve joker buluyor. Ama baştan
  joker (`*bot*`) bütün terimleri tarar; burada 6 farklı değer olduğu için ucuz, binlerce değerde pahalı olur. [Yorum]
- **Ters indeksin bedeli:** indeks **323,1 MiB**. Aynı veri Parquet (zstd) 46,4 MiB (Adım 6, 3 M olay) → ~7,0 kat.

  | Alan | MiB | | Alan | MiB |
  |---|---|---|---|---|
  | `_source` (belgenin JSON'u) | 160,0 | | `ajan` | 8,6 |
  | `_id` (otomatik kimlik) | 38,0 | | `yol` / `yol.standart` / `yol.agac` | 8,2 / 8,2 / 5,3 |
  | `olay_zamani` | 25,9 | | `ip_takma` | 7,8 |
  | `_seq_no` | 18,8 | | `ajan.ham` | 3,7 |
  | `bayt` / `sure_ms` | 16,3 / 12,0 | | `durum` / `ulke` / `kurum_turu` / `yontem` | 3,5 / 2,3 / 2,0 / 1,7 |

  - Yarısı `_source`: ES her belgenin JSON'unu sonuçta göstermek için ayrıca saklıyor. Parquet'te bunun karşılığı yok.
  - `_id` + `_seq_no` %18: rastgele kimlikler iyi sıkışmıyor.
  - Karşılaştırma alanı `yol.standart` 8,2 MiB (%2,5) → üretimde kaldırılır.
  - [Yorum] Bu yüzden ES'te ham olay sınırlı süre tutulur (ör. son 14 gün), uzun geçmiş Delta'da kalır.

## Yükleme
- Spark, Delta tablosunu okuyup `elasticsearch-spark` bağlayıcısıyla yazıyor (5.000'lik toplu istekler, yükleme
  sırasında yenileme kapalı): **22,0 s, 136.044 belge/s**.
- Belge sayısı 2.994.039 = Delta satır sayısı (fark 0).
- Yüklemeden sonra tek segmente birleştiriliyor (`_forcemerge`), boyut eski segmentler diskten kalkınca ölçülüyor.
  Beklemeden ölçülen bir çalıştırmada indeks 502,1 MiB çıktı ve sorgular yavaştı (A1 p50 6 ms); `arama_yukle.py`
  artık tek segment kalana ve boyut sabitlenene kadar bekliyor.
- Her çalıştırmada indeks silinip yeniden kuruluyor → yeniden çalıştırmak belgeleri iki kez yazmıyor.
  - Bedeli: yükleme süresince (~20–30 s) pano boş görünür. [Yorum] Gerçek sistemde yeni indeks yanına kurulur, takma ad
    (alias) tek adımda çevrilir (Adım 10'daki atomik yazmanın aynısı).

## Arama sorguları
50 tekrar (5 ısınma), istek önbelleği kapalı (`request_cache=false`). `took` = ES'nin kendi süresi, istemci = HTTP ve
JSON dahil. Hepsi filtre bağlamında: puan (BM25) hesaplanmıyor, log aramasında "en alakalı" değil "koşulu tutan" isteniyor.

| # | Soru | Sorgu | Sonuç | took p50 / p95 | istemci p50 / p95 |
|---|---|---|---|---|---|
| A1 | 3 Aralık'ta ürün sayfalarında 5xx alan en yavaş 10 istek | `yol.agac` = /urun, `durum` ≥ 500, gün aralığı, `sure_ms` azalan | 5.802 eşleşme, en yavaşı 7.268 ms | 1 / 3 ms | 3,2 / 5,3 ms |
| A2 | En çok istek atan IP'nin son 20 isteği | `ip_takma` = …, `olay_zamani` azalan | 833.345 eşleşme (%27,83, Adım 7'nin sıcak IP'si) | 2 / 2 ms | 3,3 / 4,8 ms |

- A1, 1.000 farklı ürün yolunu tek koşulla yakalıyor (`path_hierarchy`). Eşleşme sayısı keyword önekiyle sayılanla aynı.
- A2: güvenlik ekibi IP'yi uyarıdan takma adla alıyor; ham IP indekste hiç yok.

## Toplama sorguları — toplu işle karşılaştırma
| # | Soru | Toplama | took p50 / p95 | Toplu işle karşılaştırma |
|---|---|---|---|---|
| T1 | Saat başına istek ve 5xx (Türkiye saati) | `date_histogram` 1 sa, `Europe/Istanbul` + `filter` | 103 / 115 ms | soru 3 (`soru3.csv`): **336 saatin hepsi birebir aynı** |
| T2 | Ülke × kurum türü bot oranı | `terms` × `terms` + `filter` + `cardinality` | 167 / 180 ms | soru 4 (`soru4.csv`): **16 grubun hepsi birebir aynı** |
| T3 | 5xx sayısına göre ilk 10 yol | `filter` + `terms` | 3 / 4 ms | — (şablonun örnek sorusu) |

- **ES, Spark'ın sonucunu birebir veriyor.** `cardinality` (HyperLogLog) yaklaşık bir sayımdır, ama 3.000'in altında
  kesin; IP sayıları da aynı çıktı.
- **T1 patlamaları buluyor:** 14 günün her birinde bir saatin 5xx oranı %30–31 (uyarı eşiği %20'nin üstünde).
  Diğer saatlerin en yükseği %8,4.
  - Patlama 20 dakika %80 → saatlik oran ≈ (20 × %80 + 40 × %6) ÷ 60 ≈ %31 (hesap).
  - Patlama saatleri günden güne değişiyor (TR: 20 Kas 14:00, 21 Kas 08:00, … 3 Ara 08:00).
- **T3:** ilk 10 yolun hepsi sabit sayfalar, 10.782–11.078 arası. Hata yollara eşit dağılıyor; tek tek ürün
  sayfaları (her biri ~2.400 istek) listeye giremiyor. "Hatayı hep aynı yol üretiyor" diye bir bulgu yok.
- **Süre:** toplamalar ham 3 M olayı tarıyor → 103–167 ms (p50). Servis deposundaki önceden hesaplanmış aynı soru
  p99'da en çok 0,64 ms (Adım 9). İkisi de 200 ms sınırının altında, ama ES'te süre veri büyüdükçe artar. Hazır sonuç ise sabit kalır. [Yorum]

## Pano (Kibana)
`araclar/pano_kur.py` kayıtlı nesneleri kodla kuruyor (`pano/web-loglari.ndjson`, Kibana'ya `_import`). Elle tıklama
yok, yeniden kurulabiliyor. Görüntü: `kanit/kibana-pano.png`.

| Panel | Ne gösteriyor | Sorgu |
|---|---|---|
| Saat başına istek | günlük trafik deseni (en az 1.219, en çok 17.297 istek/saat; `soru3.csv`) | T1 |
| Saat başına 5xx oranı | %20 uyarı eşiği kesikli çizgi; 14 patlama eşiğin üstünde | T1 |
| 5xx sayısına göre ilk 10 yol | T3 | T3 |
| Kurum türüne göre bot oranı | dört kurum türünde de %33 (üreticinin tasarımı, Adım 8) | T2 |
| 5xx istekler (tablo) | en yeniden eskiye 211.496 istek (`soru3.csv`'nin 5xx toplamıyla aynı), Discover kayıtlı araması | arama |

- **Grafikler Vega-Lite:** sorgu gövdesi elle yazılıyor → `arama_olcum.py`'deki toplamalarla aynı.
  `%context%` panonun zaman aralığını ve süzgecini sorguya ekliyor.
- **Ne sıklıkla güncelleniyor, verisi nereden:** pano her açılışta ve yenilemede ES'i sorguluyor. ES'in verisi
  toplu tablodan geliyor: toplu iş bitince `arama_yukle.py` çalıştırılıyor (günde bir).
  - [Yorum] Akış hattı (Adım 11) ES'e yazmıyor. Son dakikaların araması isteniyorsa ikinci bir akış sorgusu olayları
    ES'e yazardı, tekrar ayıklamadaki xxhash64 belge kimliği olurdu (idempotent).
- Güvenlik kapalı (kit: `xpack.security.enabled: false`). Kibana her açılışta "güvenlik kapalı" uyarısı gösteriyor.
  Görüntüde bu uyarı panonun altından kırpıldı. [Yorum] Gerçek sistemde kullanıcı, rol ve TLS açık olur.
