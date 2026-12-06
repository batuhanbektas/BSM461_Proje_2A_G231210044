# Adım 9 — Servis deposu (Z6) · rapor bölüm 9 taslağı

Bütün sayılar `kanit/olcumler.csv` (ham çıktı: `kanit/adim9_servis.csv`).
Veri: toplu işin sonuçları (3 M olay, 14 gün, `--bitis 2026-12-04`). Depo: MongoDB 7.0, tek düğüm (`--profile servis`).
İstemci: pymongo, `araclar` kapsayıcısından — aynı makine, ağ gecikmesi ölçüme girmiyor.
Yükleme: `is/toplu_is.py` (IP özeti eklendi) → `araclar/servis_yukle.py` · ölçüm: `araclar/servis_olcum.py` (2026-12-05;
KVKK düzeltmesinden sonra 2026-12-06'da veritabanı silinip yeniden yüklendi ve yeniden ölçüldü).

## Neden ayrı bir servis deposu
Sonuçlar zaten Delta'da ve S3'te. Ama aynı soruyu Spark'la sormak 1,20 s sürüyor (soru 4, broadcast, 5 tekrarın
medyanı, `perf_soru4_sonra_broadcast_medyan`; soru 3 tek ölçüm 1,13 s). Sınır p99 ≤ 200 ms (senaryo kartı) →
Spark'ın medyanı bile sınırın 6 katı. Toplu iş sonucu küçültüp önceden hesaplıyor, servis deposu da yalnızca okuyor.

## Erişim desenleri
Kim: güvenlik/operasyon ekibi ve onların panosu. Sıklıklar senaryo kartında yok → **[Varsayım]**, sınır her desen için
kartın tek sınırı (p99 200 ms). Ölçülen: her desen 100 ısınma + 1.000 sorgu, rastgele anahtar.

| # | Sorgu | Kim, ne zaman | Sıklık [Varsayım] | Sınır p99 | Ölçülen p50 / p99 | Nasıl okunuyor |
|---|---|---|---|---|---|---|
| E1 | Bir IP'nin özeti (toplam, bot, 5xx, ülke/kurum, gün gün istek) | Güvenlik — uyarı gelince o IP'ye bakıyor | uyarı başına 1–5, günde yüzlerce | 200 ms | 0,20 / **0,34 ms** | `_id` (ip_hash) ile tek belge |
| E2 | Bir günün saatlik trafiği ve 5xx oranı | Operasyon panosu | pano açıkken dakikada 1 | 200 ms | 0,30 / **0,57 ms** | `_id` aralığı, ≤ 24 belge |
| E3 | Ülke × kurum türü bot oranı | Haftalık rapor, pano | saatte birkaç | 200 ms | 0,28 / **0,64 ms** | 16 belgenin tamamı |
| E4 | En çok istek atan 10 IP | Güvenlik panosu | pano açıkken dakikada 1 | 200 ms | 0,34 / **0,58 ms** | `istek` indeksi, 10 belge |

Dört desenin hepsi sınırın çok altında (en kötü p99 0,64 ms). Ölçüm aynı makinede: gerçek sistemde istemci ile
depo arasındaki ağ (milisaniyeler) eklenir; 200 ms'lik bütçenin büyük kısmı yine boşta kalır. [Yorum — ağlı ölçülmedi]

Desenlerin ortak özelliği: hepsi **anahtarla** (E1, E2) ya da **küçük, hazır bir sonucun tamamıyla** (E3, E4)
cevaplanıyor; hiçbiri ham olay taramıyor, join yok, yazma yalnızca toplu iş bitince.

## Seçim: MongoDB
- Desenler belge başına okuma: E1'in cevabı tek bir "IP kartı" (toplamlar + ülke + günlük dizi). Belge deposu bu kartı
  olduğu gibi tek belge olarak tutuyor (aşağıda, gömme kararı).
- `_id` üzerinde birincil indeks E1'i (eşitlik) ve E2'yi (aralık, `_id` sıralı string) karşılıyor; E4 için ikincil
  indeks (`istek` azalan) yeterli.
- Kitte hazır (`--profile servis`), ek kurulum yok.

Alternatifler [Yorum]:
- **Redis:** E1 için daha da hızlı olurdu, ama E4 (sıralama) ve E2 (aralık) için veri yapısını elle kurmak gerekir
  (sorted set ve anahtar listeleri). Ayrıca bütün veri bellekte.
- **PostgreSQL:** desenlerin hepsini karşılar. Ama günlük dizi ayrı bir tablo olur → IP kartı join'li okunur.
  Bunun MongoDB'deki karşılığı referans modeli, aşağıda ölçüldü.
- **Cassandra:** çok yüksek yazma hızı ve çok düğüm için. Bizde yük okuma, veri 2.352 belge.
- **Elasticsearch:** ham olayların araması ve panosu için kullanıldı (Adım 12, `rapor/adim12-arama.md`). Bu dört desen metin araması değil.

## Veri modeli
Veritabanı `bsm461`. Her belge `_id` ile upsert ediliyor, yani yükleme kaç kez çalışırsa çalışsın aynı sonucu veriyor.
Yeni sonuçta olmayan `_id`'ler siliniyor: KVKK düzeltmesinde tuz değişince eski takma adlı 2.000 `ip_ozet` belgesi
upsert'ten sonra koleksiyonda kalmıştı (4.000 belge); yükleme o yüzden düzeltildi.
İki kez çalıştırıldı, belge sayısı değişmedi. Yükleme 0,54 s sürdü (`servis_yukleme_suresi`).

| Koleksiyon | Kaynak | Belge | `_id` (anahtar tasarımı) | İndeks |
|---|---|---|---|---|
| `saatlik_trafik` | soru 3 | 336 | `"2026-11-20T03"` — TR günü + saat, sıfır dolgulu | `_id` |
| `bot_grup` | soru 4 | 16 | `"TR\|veri-merkezi"` | `_id` |
| `ip_ozet` | IP özeti (yeni, `toplu_is.py`) | 2.000 | ip_hash = HMAC-SHA256(IP_TUZ, ip) | `_id`, `istek_azalan` |

- **Anahtar tasarımı:** sorgunun aradığı değer doğrudan `_id`'de, ikincil indeks gerekmiyor. `saatlik_trafik`'te
  `_id` sıralanabilir bir string. "Bir gün" sorgusu `_id ≥ "2026-11-20"` ve `_id < "2026-11-20T99"` aralığı, birincil
  indeksten okunuyor.
- **KVKK:** `ip_ozet`'te ham IP yok (Adım 3-4 KVKK notu). Toplu iş IP'yi Delta'ya yazmadan önce takma ada
  çeviriyor; `ip_hash` Delta'daki `ip_takma`'nın aynısı, S3'teki `islenmis/sonuc/ip_ozet/` da takma adlı. Uyarıdaki
  IP'ye bakmak için uygulama aynı tuzla takma adı hesaplıyor (E1). Tuz `.env`'de, depoda değil
  (KITTEN_DEGISIKLIKLER.md §3); ölçümler bu tuzla yapıldı.

### Gömme ↔ referans (IP kartı, E1)
Aynı kart iki modelde kuruldu; betik ikisinin aynı kartı verdiğini `assert` ile denetliyor.
- Gömülü: `ip_ozet` belgesinin içinde ülke, kurum ve `gunluk` dizisi.
- Referans: 3 koleksiyon — `ref_ip_ozet`, `ref_ip_bilgisi`, `ref_ip_gunluk` (IP × gün başına bir belge, 28.340 belge;
  `ip_hash` indeksli).

| | Gömülü (seçilen) | Referans, `$lookup` (tek sorgu) | Referans, uygulamada 3 find |
|---|---|---|---|
| p50 / p99 | **0,21 / 0,38 ms** | 0,41 / 0,56 ms | 0,67 / 1,03 ms |
| Veri boyutu (BSON, sıkıştırmasız) | **1.996,9 KiB** | 6.545,8 KiB (3 koleksiyon) | aynı |
| İndeks boyutu | **200,0 KiB** | 1.280,0 KiB | aynı |

Boyutlar `collStats`'tan, ölçümden hemen önce `fsync` ile diske yazdırılarak. MongoDB boyutu diske yazılmış hâlden
veriyor (yazma noktası ~60 s'de bir): `fsync`'siz ilk ölçümde referansın indeksi 464 KiB çıkmıştı, eksikti.

- **Karar: gömme.** Kart tek okumayla geliyor: p99 1,5 kat düşük, veri 3,3 kat, indeks 6,4 kat küçük. Referansta her günlük satır
  `_id` ve `ip_hash`'i tekrar taşıyor (64 karakterlik hash iki kez).
- **Gömmenin riski: sınırsız büyüyen dizi.** Burada dizi sınırlı: günde 1 öğe (55 B), saklama 365 gün → belge en çok
  ≈ 19,8 KiB (hesap, `servis_belge_365gun_tahmini`). MongoDB'nin belge sınırı 16 MiB, şu anki belge ortalama 1.022 B.
  Olay başına bir öğe eklenseydi (en çok IP'nin 14 günde 833.345 isteği, `servis_en_cok_ip_istek`) dizi sınırı aşardı → o durumda referans.
- Ülke/kurum bilgisi IP'ye göre değişmiyor, yalnızca kartta okunuyor → kopyalamanın güncelleme maliyeti yok.
- Referans modeli ölçümden sonra silindi; depoda yalnızca gömülü model var.

### E4 indeksi
| | `istek_azalan` indeksi | İndekssiz (koleksiyon taraması + bellekte sıralama) |
|---|---|---|
| p50 / p99 | 0,34 / 0,58 ms | 0,81 / 1,07 ms |
| Taranan belge (explain) | **10** | **2.000** |

2.000 belgede ikisi de sınırın çok altında. İndeksli sorgu IP sayısından bağımsız olarak 10 belge okuyor;
indekssiz sorgu IP sayısıyla büyüyor. Karar indeksten yana. [Yorum — daha büyük koleksiyonda ölçülmedi]

## Shard / bölüm anahtarı
Şu an tek düğüm, shard yok: veri 2,2 MiB'tan küçük (veri + indeks). Shard gerekseydi:

- **`ip_ozet` → hashed `_id` (ip_hash).** E1 tek shard'a gider (anahtar sorguda). Hesap: 4 shard'a ip_hash ile
  dağıtılsaydı (hash'in ilk 32 biti mod 4 — MongoDB'nin kendi hash'i değil) belgeler dengeli (en dolu shard
  %27,4). Ama **trafik dengesiz: en dolu shard isteklerin %39,8'i** (sıcak IP'nin shard'ı; payın kendisi tuza bağlı,
  ilk ölçümde %46,5). Tek bir IP isteklerin %27,84'ü
  (`servis_en_cok_ip_istek_payi`) ve tek bir belge bölünemiyor (Adım 7'deki ip sıcak noktasının aynısı).
  Toplu yüklemede bu sorun değil: her IP'ye bir kez yazılıyor. Akış sonuçları buraya olay başına `$inc` ile
  yazılsaydı güncellemelerin %27,8'i tek belgeye giderdi → çözüm olay başına değil, mikro-yığın başına IP'yi bir kez
  güncellemek. [Yorum] — Adım 11: akış sonuçları MongoDB'ye değil Delta tablolarına, pencere başına MERGE ile
  yazılıyor (rapor/adim11-akis.md); IP başına akış güncellemesi yok.
- **`saatlik_trafik` → shard edilmez.** Yılda 365 × 24 = 8.760 belge (hesap).
- **Monoton artan anahtarın riski.** `_id` = `"tarih-saat"` (ya da `olay_zamani`, ya da MongoDB'nin varsayılan
  ObjectId'si) zamanla hep büyüyor. Aralık (ranged) shard'da her yeni belge en büyük anahtarı tutan **son chunk**'a
  düşer. Bütün yazmalar tek shard'da toplanır, shard eklemek yazma hızını artırmaz. Dengeleyici (balancer) de chunk'ları
  sürekli taşımak zorunda kalır. Tepe yükte (600 olay/s, senaryo kartı) ham olaylar zaman anahtarıyla saklansaydı bütün
  akış tek shard'a yazardı. [Yorum — tek düğümde denenemez]
  Çözüm: hashed anahtar. Yazmaları dağıtır, ama E2 gibi aralık sorguları bu sefer bütün shard'lara gider (scatter-gather).
  Ara yol: bileşik anahtar (ör. önce IP, sonra zaman) — yazmalar IP'lere dağılır, bir IP'nin zaman aralığı tek shard'da kalır.

## Garanti (Adım 5 tablosuna, satır "Toplu/Akış → Servis deposu")
- Kopya: 1 (tek mongod; gerçekte 3 üyeli replica set).
- Sıra: gerekmiyor — her yükleme sonucun tamamını `_id` ile yeniden yazıyor.
- Bölünme: depo durunca sorgu 30 s bekleyip `ServerSelectionTimeoutError` veriyor, depo açılınca ilk sorgu cevap
  veriyor (Adım 14, `kirilma_mongo_*`). Yükleme hata verir; yeniden çalıştırmak güvenli (idempotent).
- CAP/PACELC (Adım 7): PA/EC — bölünmede ikincillerden okumaya izin (bayat ama cevap var; sonuç günde bir değişiyor),
  normal günde birincilden tutarlı okuma (p99 0,34 ms, sınırın çok altında).
