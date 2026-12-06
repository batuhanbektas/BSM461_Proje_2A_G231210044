# Adım 3–4 notları (rapora girecek parçalar)

Kaynak ölçüm: `kanit/kusur_raporu.txt` (araclar/kusur_bul.py, 2026-12-02, web-loglari, 3054 olay,
`uretici.py --grup G231210044 --sablon log --hiz 100 --sure 30` + önceki 50 olay).
Makine: Windows 11, Docker Desktop v4.100.1 (WSL2).

## Senaryo kartı (kapak) → `kanit/senaryo.txt`

## Veri sözlüğü (Ek)

| Alan | Anlamı | Tip | Örnek |
|---|---|---|---|
| olay_zamani | İsteğin sunucuda gerçekleştiği an (olay zamanı, UTC) | string, ISO-8601, ms | `2026-12-02T13:01:16.914Z` |
| ip | İstemcinin IP adresi — **kişisel veri (KVKK)** · Kafka anahtarı · `ip_bilgisi.csv` join anahtarı | string (IPv4) | `10.68.174.40` |
| yontem | HTTP yöntemi | string | `GET`, `POST` |
| yol | İstenen URL yolu | string | `/urun/415`, `/api/arama` |
| durum | HTTP durum kodu | int | `200`, `404`, `500` |
| bayt | Yanıt boyutu | int (bayt) | `2756` |
| sure_ms | Yanıt süresi | float (ms) | `337.0` |
| ajan | User-Agent (tarayıcı / bot) | string | `Mozilla/5.0 (iPhone)`, `Googlebot/2.1`, `curl/8.4` |

Boyut tablosu `s3://ham/boyut/log/ip_bilgisi.csv`: ip, ulke, kurum_turu.

## Dört kusur — verimizden örnekler

| Kusur | Ölçüm (3054 olay) | Örnek |
|---|---|---|
| Çarpık anahtar | 412 farklı IP; en çok istek atan IP `10.68.174.40` olayların %27,6'sı, ilk 10 IP %64,2. Anahtar = ip olduğu için bölümler de çarpık: bölüm 0 %14,3 · bölüm 1 %26,7 · bölüm 2 %59,0 (en dolu ÷ ortalama = 1803 ÷ 1018 = 1,77) | bölüm 2 |
| Geç olay | 172 olay (%5,63) olay_zamani, Kafka'ya yazılma anından > 5 sn eski; en geç 10,0 dk, en az geç 32 sn | bölüm 0 offset 283: `olay_zamani 12:55:40`, 10,0 dk geç |
| Tekrar eden olay | 4 olay birebir iki kez (%0,13), hep aynı bölümde ardışık offset | (0,53)=(0,54) · (1,469)=(1,470) |
| Kirli kayıt | 1 olay (%0,03): eksik alan | bölüm 2 offset 567: `yontem` alanı yok |

Notlar:
- Tekrarlar idempotent üretici açıkken de geliyor: üretici aynı olayı **uygulama düzeyinde** iki kez gönderiyor;
  Kafka'nın idempotentliği bunu yakalamaz (yalnızca yeniden denemeden doğan kopyayı önler). → Z3/Z8 idempotentlik.
- Tüketicide sıra karışık görünüyor: Kafka sırayı yalnızca bölüm içinde garanti ediyor (3 bölüm). → Z0 garanti tablosu.
- Kirli ve tekrar oranı akış örneğinde README'deki %0,2'den düşük çıktı (örnek küçük: 1 ve 4 olay). Toplu veride (3 M olay) ölçülünce ikisi de %0,199: 5.983 kirli satır, 5.961 fazla kopya (`is/bicim_olcum.py`).

## Sorular (Özet bölümü)

Akış:
1. Son 5 dakikada 5xx oranı eşiği aştı mı? Cevap en geç 5 sn'de (senaryo kartı). Eşik: %20 (Adım 11'de 5 dk pencerelerde ölçülerek seçildi, rapor/adim11-akis.md)
2. Son 5 dakikada en yavaş yol hangisi (yol başına p95 sure_ms)?

Toplu:
3. Günün saatine göre trafik ve hata deseni (saat başına istek sayısı ve 5xx oranı).
4. Bot trafiğinin oranı ülke ve kurum türüne göre nasıl dağılıyor? (ajan = Googlebot/curl · `ip_bilgisi.csv` ile join)

## KVKK notu (Bölüm 10 · Z10)

- IP adresi kişiyi tanımlayabilir, kişisel veri sayılır.
- Karar: **tuzlu hash (takma ad).** Toplu iş ham JSON'u okuyup temizledikten sonra, işlenmiş katmana yazmadan önce
  `ip`'yi `ip_takma` = HMAC-SHA256(gizli tuz, ip) ile değiştiriyor (`is/kvkk.py`, `is/toplu_is.py`).
  `ip_bilgisi.csv` de aynı tuzla takma ada çevriliyor; ülke/kurum join'i takma ad üzerinden yapılıyor.
- Neden: eşleme birebir → IP başına sayım (sıcak IP, bot oranı, Z3 sıcak nokta) ve join olduğu gibi korunuyor.
  Alternatifler: son okteti maskelemek (IP başına analiz /24'e düşer), hiç saklamamak (IP başına soru cevaplanamaz).

| Nerede | IP nasıl | Neden |
|---|---|---|
| Kafka `web-loglari` (anahtar ve değer) | ham | üretici gönderiyor; akış işi IP'yi kullanmıyor, akış tablolarında IP yok. Saklama Kafka varsayılanı (7 gün) |
| `s3://ham/log/`, `s3://ham/boyut/log/ip_bilgisi.csv` | ham | tek doğru kaynak: tuz değişirse (sızarsa) bütün takma adlar buradan yeniden üretilir |
| `s3://islenmis/log/` (Parquet), `s3://tablolar/log` ve `log_kirli` (Delta) | `ip_takma` | işlenmiş katman, bütün analizler buradan |
| `s3://islenmis/sonuc/ip_ozet/`, MongoDB `ip_ozet` | `ip_hash` (= `ip_takma`) | servis deposu (Adım 9) |
| Elasticsearch `web-loglari`, Kibana | `ip_takma` | arama ve pano (Adım 12) |

- **Ham katman:** saklama 365 gün (senaryo kartı). Kişisel veri içerdiği için yalnızca toplu iş okumalı; pano, servis
  deposu ve arama ham IP görmüyor. Kitte S3 tek kullanıcılı (tek erişim anahtarı), erişim kısıtı uygulanmadı — kit
  sadeleştirmesi; gerçek sistemde kova politikasıyla yalnızca toplu işin kimliğine okuma izni verilir.
- **Tuz depoda yok:** proje kökündeki `.env` dosyasında (git'e girmez, örnek `.env.ornek`), `docker-compose.yml` ile
  Spark'a geçiyor. Tuz yoksa iş başlamadan duruyor. Takma ad Python UDF'siyle hesaplanıyor; Spark ifadesiyle
  hesaplansaydı tuzdan türeyen sabitler `explain` çıktısına (depodaki `kanit/explain-*.txt`) düşerdi.
- Sınır: takma ad anonim değildir; KVKK kapsamında kişisel veri olmaya devam eder. Tuzu bilen biri 2.000 IP'yi tek
  tek deneyerek geri çevirebilir → koruma tuzun gizliliğine bağlı.
- Kanıt dosyalarındaki örnek IP'ler (`kusur_raporu.txt`, `veri_parmak_izi.txt`, `explain-toplu-iskelet.txt`) ham
  katmanın incelemesinden. Üretici sentetik ve özel ağ aralığında (10.0.0.0/8) IP üretiyor; gerçek bir kişiye ait değil.

## Ölçek (Bölüm 4 · Z1)

Girdiler:
- Ortalama hız: 300 olay/s (senaryo kartı)
- Tepe: ortalamanın 2 katı = 600 olay/s (senaryo kartı)
- Olay başına: 178,9 B ortalama JSON, UTF-8, sıkıştırmasız (ölçüm: kusur_bul.py, 3054 olay)
- Saklama: 365 gün (senaryo kartı)

| Durum | olay/s | Giriş hızı | Günlük ham | 365 günlük ham |
|---|---|---|---|---|
| Ortalama | 300 | 53,7 KB/s | 4,64 GB | 1,69 TB |
| Tepe (2×) | 600 | 107,3 KB/s | — | — |
| 10× | 3.000 | 536,7 KB/s | 46,37 GB | 16,93 TB |
| 100× | 30.000 | 5,37 MB/s | 463,71 GB | 169,25 TB |

Hesap: olay/s × 178,9 B × 86.400 s × 365 gün (ondalık birim: 1 GB = 10^9 B). Tekrarlar (%0,13) ihmal edildi.

- Ortalama mı tepe mi: **depolama ortalamaya göre** (yıllık toplam ortalamadan gelir), **alım ve akış kapasitesi tepeye göre**
  (uyarı 5 sn'de çıkmalı; en yoğun saatte geri kalırsak bu şart bozulur).
- Parquet'e geçince (hesap, Adım 6 oranıyla): JSON/Parquet oranı snappy'de 8,7 kat (514,6 ÷ 59,2 MiB), zstd'de 11,1 kat (514,6 ÷ 46,4 MiB; IP takma adlı Parquet) → yılda 1,69 TB ham veri ≈ 0,19 TB (snappy) ya da ≈ 0,15 TB (zstd). Kaynak: `kanit/olcumler.csv` json_toplam_boyut, parquet_*_boyut. Kodek kararı: zstd (Adım 6)
- Tek makine mi: [KAYNAK: H1 eşik tablosu — ders slaytından eşikler alınıp karşılaştırılacak]
- İlk tıkanan bileşen: [HİPOTEZ, Z11'de --hiz ile denenecek]
