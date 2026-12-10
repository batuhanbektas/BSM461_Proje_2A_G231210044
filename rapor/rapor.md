::: kapak

# 1. Kapak {.gizli}

<div class="k-ust">
<img class="k-logo" src="sau-logo.png" alt="Sakarya Üniversitesi logosu">
<p class="k-kurum">T.C. Sakarya Üniversitesi Bilgisayar ve Bilişim Bilimleri<br>Fakültesi Bilgisayar Mühendisliği Bölümü</p>
<p class="k-ders">BSM 461<br>BÜYÜK VERİYE GİRİŞ<br>DÖNEM PROJESİ RAPORU</p>
<p class="k-alt">Şablon 1: Web Sunucu Log Analizi ve Pano</p>
<p class="k-proje">Grup Kodu: G231210044 · Şube: 2A</p>
<p class="k-satir"><b>Öğrenciler:</b><br>Batuhan Bektaş (G231210379)<br>Kerem Yunus Parlakyiğit (G231210044)</p>
<p class="k-satir"><b>Öğretim Üyesi: Dr. Öğr. Üyesi Sümeyye Kaynak</b></p>
<p class="k-satir"><b>Dönem: 2026–2027 Güz Dönemi<br>Teslim Tarihi: 11 Aralık 2026</b></p>
</div>

<div class="k-bilgi">
<p><b>Depo:</b> https://github.com/batuhanbektas/BSM461_Proje_2A_G231210044 · <b>Teslim commit'i</b> (<code>teslim</code> etiketi): <code>git rev-parse teslim</code></p>
<p><b>Senaryo kartı</b> (<code>kanit/senaryo.txt</code>): bir e-ticaret sitesi · ortalama saniyede 300 istek · tepe yük en yoğun saatte
ortalamanın 2 katı · uyarı en geç 5 saniyede · olayların %5'i en fazla 10 dakika geç · kayıp sınırı olayların en fazla %1'i ·
ham veri 365 gün saklanır · servis sorgusu p99 en fazla 200 ms</p>
<p>Grup iki kişi (hocanın izniyle). Veri: <code>uretici.py &#45;&#45;grup G231210044 &#45;&#45;sablon log &#45;&#45;toplu 3000000 &#45;&#45;gun 14 &#45;&#45;bitis 2026-12-04</code>
(toplu) ve <code>&#45;&#45;hiz 300</code> (akış). Bütün sayılar <code>kanit/olcumler.csv</code>'de; "[Yorum]" ölçülmemiş çıkarım, "hesap" zarf arkası hesap.</p>
</div>

:::

# 2. Özet

**Sorular.** Akış: (1) Son 5 dakikada 5xx oranı eşiği (%20) aştı mı? — cevap en geç 5 s'de. (2) Son 5 dakikada en
yavaş yol hangisi (yol başına p95 `sure_ms`)? Toplu: (3) Günün saatine göre trafik ve 5xx deseni. (4) Bot trafiğinin
oranı ülke ve kurum türüne göre (`ip_bilgisi.csv` ile join).

**Ne kurduk.** Uçtan uca bir log hattı (Şekil 3.1). Akış: üretici → Kafka (`web-loglari`, 4 bölüm, anahtar `ip`) →
Spark Structured Streaming (5 dk kayan pencere, watermark 10 dk, tekrar ayıklama) → MERGE ile Delta tabloları; yeniden
başlatmada tam bir kez etkisi ölçüldü. Toplu: 14 günlük ham JSON (3 M olay, S3) → Spark (temizleme, IP takma adı,
`ip_bilgisi` ile broadcast join) → Parquet zstd + Delta → servis deposu MongoDB (IP kartı p99 0,34 ms) ve
Elasticsearch + Kibana (arama ve pano). On kırılma noktasından altısı gerçekten denendi.

**En önemli üç bulgu.**

1. **Watermark 10 dk kayıpsız, iskeletin 2 dk'sı sınırı aşıyor.** Kart oranında (%5 geç) ve %30 geç veride
   sayıma girmeyen olay 0; 2 dk watermark'ta %3,97 ve %24,23 (kart sınırı %1). Ölçülen değer hesaplanan gecikme
   dağılımıyla tutuyor (Bölüm 8).
2. **Sıcak IP her katmanda aynı sorunu üretiyor.** Tek IP isteklerin %27,83'ü: 8 bölümde en dolu ÷ ortalama 2,63,
   sort-merge join'de bir görev 3,06 kat kayıt, MongoDB'de bir shard isteklerin %39,8'i. Broadcast join shuffle'ı
   kaldırıp soru 4'ü 1,64 kat hızlandırdı (Bölüm 6–7).
3. **Tek Kafka düğümü sessizce veri kaybettiriyor.** 2 dk kesintide kayıp yok ama akış işi çöküyor; 6 dk kesintide
   üretici olayların %13'ünü bir kayıp iletisi vermeden kaybetti — kart sınırını 13 kat aşan ve akış tablosunda
   görünmeyen bir kırılma (Bölüm 11).

# 3. Mimari (Z0)

**Şekil 3.1 — Omurga şeması (bizim sistemimiz; sürümler `docker-compose.yml` ve kapsayıcıdaki kütüphanelerden)**

```
[Olay kaynağı]──▶[Toplama]──────▶[Günlük/Kuyruk]────────▶[Akış işleme]              [Servis deposu]  [Sunum]
 uretici.py       yok (kit:        Kafka 4.0.0 (KRaft)      Spark 3.5.3 Structured    MongoDB 7.0       Elasticsearch 8.15.3
 (kit; Python     üretici          konu web-loglari         Streaming: 5 dk kayan     saatlik_trafik    + Kibana 8.15.3
 3.12, librdkafka doğrudan         4 bölüm, anahtar ip      pencere, watermark 10 dk, bot_grup          indeks web-loglari
 2.6.1)           Kafka'ya yazar)  acks=all + idempotent    tekrar ayıklama, MERGE    ip_ozet           pano web-loglari-pano
 --grup G231210044                                          → Delta (s3://tablolar/akis)
      │                                                                                    ▲                ▲
      │ --toplu (14 gün, 3 M olay)                                                         │                │
      └──────▶[Ham depolama]─────────────────────────────▶[Toplu işleme]───────────────────┴────────────────┘
               SeaweedFS 4.48 (S3 API)                     Spark 3.5.3 + Delta Lake 3.2.1 (toplu_is.py)
               s3://ham/log/tarih=…/ JSONL (ham IP)        temizle → IP takma ad → Parquet zstd + Delta (tarih=)
               s3://ham/boyut/log/ip_bilgisi.csv            → soru 3/4 → MongoDB · → ES (elasticsearch-spark 8.15.3)
```

Toplama kutusu kitte yok: üretici olayları doğrudan Kafka'ya (akış) ve S3'e (toplu) yazıyor; gerçek sistemde web
sunucusundaki bir log ajanı Kafka'ya, Kafka'dan okuyan bir yazıcı S3'e taşır [Yorum]. Akış işinin checkpoint'i
kapsayıcının yerel diskinde (ölçülmüş karar, Bölüm 8).

**Tablo 3.1 — Garanti tablosu** (③ "denendi" hücreleri Bölüm 11'deki deneyler)

| Ok | ① Kaç kopya? | ② Sıra garantisi var mı? | ③ Ağ bölünürse (bileşen durursa) ne olur? |
|---|---|---|---|
| Kaynak → Kuyruk (uretici → Kafka) | 1 (tek broker, çoğaltma faktörü 1) | Yalnızca bölüm içinde: anahtar `ip` → aynı IP sıralı; bölümler arası yok. İdempotent üretici yeniden denemede bölüm içi sırayı koruyor | **Denendi:** Kafka 120 s durdu → üretici olayları kendi kuyruğunda tuttu, kayıp 0. 360 s durdu → 300 s'den eski mesajlar düştü: **sessiz kayıp %13,0** |
| Kuyruk → Akış (Kafka → Spark) | Ofsetler checkpoint'te (yerel disk, 1 kopya) | Bölüm içi ofset sırası; pencereler `olay_zamani`'na göre | **Denendi:** Kafka'ya 60 s ulaşamayan iş çöktü; yeniden başlatınca checkpoint'ten devam, sayım eksiksiz. Yarıda kalan yığın yeniden işleniyor, MERGE ile tam bir kez etkisi |
| Akış → Delta (`s3://tablolar/akis`) | 1 (S3 tek düğüm) | Gerekmiyor: pencere anahtarıyla MERGE, her yığın tek commit | S3 durursa yığın yazılamaz; yeniden işlenince MERGE idempotent [Yorum — akış için denenmedi] |
| Kaynak → Ham depo (uretici → S3) | 1 (`replication: "000"`) | Gerekmiyor: sıra `olay_zamani` ile kurulur | Üretim hata verir; yeniden çalıştırmak aynı veriyi üretir (grup kodu + `--bitis`) [Yorum — denenmedi] |
| Ham depo → Toplu → Delta | 1 | Delta günlüğünde sürüm sırası | **Denendi:** Delta yazması sürerken S3 120 s durdu → istemci yeniden denedi, S3 dönünce yazma bitti, tablo tutarlı yeni sürümde. Ctrl+C ile kesilen yazmada tablo eski sürümde kaldı; çıplak Parquet'te veri kayboldu |
| Toplu → Servis (MongoDB) | 1 (tek mongod) | Gerekmiyor: `_id` ile upsert, eski belgeler siliniyor | **Denendi:** sorgu 30 s bekleyip `ServerSelectionTimeoutError`; depo açılınca 6 ms'de cevap. Yükleme yeniden çalıştırılabilir |
| Toplu → Sunum (Delta → ES → Kibana) | 1 (tek düğüm, 1 parça, 0 kopya) | Gerekmiyor: `olay_zamani`'na göre sıralanıyor | **Denendi:** arama 15,5 s bekleyip `ConnectionError`, Kibana `degraded`; ES 16 s, Kibana 21 s'de geri. İndeks Delta'dan 22 s'de yeniden kurulur |

**Tablo 3.2 — Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken**

| Kitte | Riski | Üretimde |
|---|---|---|
| Tek Kafka düğümü, çoğaltma faktörü 1 | akış işi çöküyor, uzun kesintide sessiz kayıp (denendi) | 3 broker, çoğaltma 3, `min.insync.replicas=2`; üreticide teslim geri çağrısı |
| Tek SeaweedFS düğümü, 1 kopya | disk kaybı = 365 günlük ham veri kaybı | 3 kopya ya da silme kodlaması + ayrı yedek (çoğaltma ≠ yedek, H03 §8) |
| Spark `local`, tek makine | 10 kat yükte uyarı p99 19,6 s (denendi) | küme (YARN/Kubernetes), akış işi gözeticiyle yeniden başlatılır |
| Checkpoint kapsayıcının diskinde | kapsayıcı silinirse iş konuyu baştan okur | dayanıklı paylaşımlı disk |
| Tek mongod; tek ES düğümü, 0 kopya | sorgu 30 s / 15,5 s bekleyip hata (denendi) | 3 üyeli replica set (`primaryPreferred`); ES 3 düğüm, 1 kopya |
| Güvenlik kapalı (Kafka PLAINTEXT, ES `xpack.security: false`, tek S3 anahtarı) | herkes her şeyi okur; ham katmanda IP | TLS + kimlik doğrulama; ham kovaya yalnızca toplu işin kimliği |
| IP tuzu `.env` dosyasında | sızarsa takma ad geri çevrilir | gizli anahtar yönetimi (Vault, KMS), tuz değişimi |

# 4. Ölçek ve eşik kararı (Z1)

Girdiler senaryo kartından (`kanit/senaryo.txt`): ortalama 300 olay/s, tepe ortalamanın 2 katı (600 olay/s), saklama
365 gün. Olay başına 178,9 B (ortalama JSON, UTF-8, sıkıştırmasız; `kusur_bul.py`, 3.054 olay).

**Tablo 4.1 — Hacim (hesap: olay/s × 178,9 B × 86.400 s × 365 gün; 1 GB = 10⁹ B)**

| Durum | olay/s | Giriş hızı | Günlük ham | 365 günlük ham | 365 gün Parquet zstd |
|---|---|---|---|---|---|
| Ortalama | 300 | 53,7 KB/s | 4,64 GB | 1,69 TB | ≈ 0,15 TB |
| Tepe (2×) | 600 | 107,3 KB/s | — | — | — |
| 10× | 3.000 | 536,7 KB/s | 46,37 GB | 16,93 TB | ≈ 1,5 TB |
| 100× | 30.000 | 5,37 MB/s | 463,71 GB | 169,25 TB | ≈ 15 TB |

Parquet sütunu Adım 6'da ölçülen oranla: JSON 514,6 MiB → zstd 46,4 MiB (11,1 kat).

- **Ortalama mı tepe mi:** depolama ortalamaya göre (yıllık toplam ortalamadan gelir); alım ve akış kapasitesi tepeye
  göre — uyarı 5 s'de çıkmalı, en yoğun saatte geri kalırsak bu şart bozulur.
- **Tek makine mi (H01 §7 eşik tablosu):** bugünkü ölçekte işlenmiş veri (≈ 0,15 TB/yıl zstd) "100–500 GB: belleğe
  sığmaz, diske sığar — hâlâ tek makine" bandında; ham arşiv (1,69 TB) "500 GB – birkaç TB: tek sunucuda mümkün ama
  zorlanır" bandında. Karar: toplu analiz güçlü tek bir sunucuya sığar; ham arşiv ise nesne deposunda tutulur.
  10 katında ham arşiv 16,9 TB ve sürekli büyüyor → "birkaç TB'den büyük, büyüyor: dağıtık sistem". 100 katında
  (169 TB) tartışmasız dağıtık.
- **İlk tıkanan bileşen (ölçüldü, Bölüm 11):** kartın tepesinde (600 olay/s) uyarı gecikmesi p99 2,60 s, sorun yok;
  10 katında (3.000 olay/s) akış işi tıkanıyor — p99 19,57 s, durumlu sorguların yığınları 27–30 s. Kafka değil: en
  dolu bölüm ≈ 1.160 olay/s, tek bölüm bu makinede 159.188 olay/s taşıyor (hesap).
- **10 ve 100 katında mimari:** Kafka 3 düğüm, bölüm sayısı tüketici paralelliğine göre (100 katında 30.000 olay/s ×
  1,55 çarpıklık ÷ 4 bölüm ≈ 11.600 olay/s en dolu bölüm — tek bölümün ölçülen kapasitesinin altında, hesap); Spark
  kümede (YARN/Kubernetes), checkpoint dayanıklı paylaşımlı diskte; S3 çok düğümlü, 3 kopya ya da silme kodlaması;
  ES 3 düğüm ve yalnızca son günler (indeks olay başına 113,2 B → ortalamada günde ≈ 2,9 GB, 100 katında ≈ 293 GB;
  hesap).

# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

Ölçümler: `is/bicim_olcum.py`, `is/duzen_olcum.py` (Adım 6), `is/delta_deney.py`, `is/kesme_deneyi.sh` (Adım 10).
Veri: 3.000.000 olay, 14 gün. Makine: Windows 11, Docker Desktop (WSL2), Spark 3.5.3 local, 20 çekirdek, driver 1 GB.
Boyutlar MiB (1024²). Ölçümler KVKK düzeltmesinden sonra (Parquet'te `ip` yerine 64 karakterlik takma ad) 2026-12-06'da
yeniden alındı.

## 5.1 Dosya biçimi (Z2)

**Tablo 5.1 — JSON ↔ Parquet (kitin ilk düzeni: snappy, görev başına dosya)**

| | JSON (ham) | Parquet snappy |
|---|---|---|
| Toplam boyut | 514,6 MiB | 60,6 MiB (8,5 kat küçük) |
| Aynı sorgu (saate göre istek + 5xx oranı), 3 tekrar medyan | 3,25 s | 1,02 s (3,2 kat hızlı) |

- Şema çıkarımı JSON'da her çalıştırmada 3,48 s ek okuma → şema elle veriliyor.
- Parquet sütunlu: sorgu yalnızca gereken sütunları okuyor ve filtre okuyucuya itiliyor — soru 4'ün planında
  `ReadSchema: struct<ip_takma:string,ajan:string>` (8 sütunun 2'si) ve `PushedFilters: [IsNotNull(ip_takma),
  IsNotNull(ajan)]` (`kanit/explain-1.txt` (1)).

**Tablo 5.2 — Kodek (aynı satırlar, `partitionBy("tarih")`)**

| Kodek | Boyut | Yazma (tek ölçüm) | Okuma, 3 tekrar medyan |
|---|---|---|---|
| snappy | 59,2 MiB | 10,08 s | 0,81 s |
| **zstd** | **46,4 MiB** | 7,40 s | 0,56 s |
| gzip | 46,7 MiB | 6,51 s | 0,71 s |

**Karar: zstd** — snappy'den %22 küçük. Okuma süreleri 0,56–0,81 s ve 3 tekrarla ayırt edilemiyor, hız iddiası yok.
gzip boyutta eşdeğer (%0,6 fark). Yılda 1,69 TB ham → ≈ 0,15 TB zstd (hesap).

## 5.2 Nesne deposu ve dosya düzeni (Z4)

`s3://ham/log/tarih=…/` (günde 1 JSONL) → `s3://islenmis/log/tarih=…/` (Parquet) → `s3://tablolar/log` (Delta,
`tarih` bölümlü). **Neden `tarih=`:** soruların hepsi zamana bağlı; gün budaması çalışıyor (`PartitionFilters`), her gün
%7,14 ile dengeli (Adım 7).

**Tablo 5.3 — Küçük dosya birleştirme (zstd, aynı sorgu, 5 tekrar dönüşümlü)**

| | Önce (görev başına dosya) | Sonra (`repartition("tarih")`, günde 1 dosya) |
|---|---|---|
| Dosya sayısı | 98 | 14 |
| Ortalama dosya | 0,47 MiB | 2,68 MiB |
| Toplam | 46,4 MiB | 37,5 MiB (14 × 2,68, hesap) |
| Sorgu medyanı | 1,38 s | 0,73 s |

- Süreler dağınık (ilk okuma ısınma: önce 6,18 s), ama 5 tekrarın 4'ü günlük düzenden yana; 1,9 kat kesin bir hız
  iddiası değil. Birleştirme boyutu da küçülttü: aynı günün satırları tek dosyada sıkışıyor. [Yorum]
- **Nesne deposunun bedeli:** (1) Listeleme — her okuma klasörü listeliyor; S3 LIST isteği en çok 1.000 anahtar
  döndürür. 14 ya da 112 dosyada tek istek, ama 365 gün × 8 görev = 2.920 dosyada 3 istek ve her dosya ayrı bir GET
  (hesap). Günde 1 dosya bunu 365'e indiriyor. (2) Atomik yeniden adlandırma yok — S3'te "taşıma" kopyala + sil.
  Spark'ın `_temporary/` → asıl yer taşıması dosya dosya; iş yarıda kalırsa klasörde bir kısım dosya olur ve
  okuyucu yarım veriyi hata almadan okur. Bunu tablo biçimi çözüyor (5.3, ölçüldü).

## 5.3 Tablo biçimi: Delta Lake (Z7)

- **İkinci yazma:** aynı üreticiyle bir gün daha (2026-12-04, 200.000 olay) → temizlik + takma ad → 199.613 satır,
  `append`, 5,23 s, yalnızca `tarih=2026-12-04`'e 1 yeni dosya.

**Tablo 5.4 — DESCRIBE HISTORY ve zaman yolculuğu (`kanit/delta-gecmis.txt`)**

| Sürüm | İşlem | Satır (o sürüm okununca) | Gün |
|---|---|---|---|
| 0 | WRITE (overwrite, `toplu_is.py`) | 2.994.039 | 14 |
| 1 | WRITE (append, yeni gün) | 3.193.652 | 15 |
| 2 | RESTORE → sürüm 0 | 2.994.039 | 14 |

`versionAsOf 0` ve `timestampAsOf` (sürüm 0'ın zamanı) aynı 2.994.039 satırı verdi; RESTORE eklenen dosyayı yalnızca
son sürümden çıkardı (`num_removed_files` 1), sürüm 1 hâlâ okunabiliyor.

**Atomik yazma deneyi.** 3 M satırlık overwrite, yazma aşamasında ilk görev dosyasını bitirdiği anda SIGINT (Ctrl+C;
an Spark UI REST'inden izlendi, `kanit/adim10_kesme_deneyi.log`).

**Tablo 5.5 — Yazmayı yarıda kesmek: Delta ↔ çıplak Parquet**

| | Delta önce | Delta kesildikten sonra | Parquet önce | Parquet kesildikten sonra |
|---|---|---|---|---|
| Okunan satır | 2.994.039 | **2.994.039** | 2.994.039 | **okunamıyor** (`UNABLE_TO_INFER_SCHEMA`) |
| Sürüm | 0 | 0 (yeni sürüm yok) | — | — |
| Klasördeki veri dosyası | 14 | 21 (7'si yetim) | 14 | **0** |

- **Delta bozulmadı:** kesilen işin 7 dosyası `_delta_log`'a girmedi; okuyucu yalnızca günlükteki dosyaları okuyor.
  Yetim dosyalar yalnızca yer kaplıyor (`VACUUM` saklama süresinden sonra siler) [ölçülmedi].
- **Çıplak Parquet'te veri kayboldu:** `overwrite` iş başlarken klasörü sildi, yeni dosyalar `_temporary/`'deydi, iş
  kesilince o da temizlendi. Ne eski veri kaldı ne yeni.
- **Tablo biçimi olmasaydı:** gece çalışan toplu iş yarıda kalınca tablo boş kalırdı (pano 0 satır gösterir); yarım
  kalan append yeniden çalıştırılınca yazılmış kısım ikinci kez eklenirdi; yanlış bir yazmadan geri dönüş olmazdı.
  Bedeli: eski sürümlerin dosyaları `VACUUM`'a kadar yer kaplıyor.

# 6. Bölümleme, çoğaltma, tutarlılık (Z3)

Ölçüm: `is/bolum_olcum.py` (Adım 7). `repartition(8, anahtar)` → Spark'ın hash bölümleyicisi; ortalama bölüm
374.255 satır. IP anahtarı takma ad (`ip_takma`).

**Tablo 6.1 — Aday bölüm anahtarları (8 bölüm)**

| Anahtar | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama |
|---|---|---|---|
| ip | 2.001 (biri boş) | %27,83 | **2,63** |
| yol | 1.012 | %5,15 | 1,66 |
| tarih | 14 | %7,14 | 2,29 |
| saat (UTC) | 24 | %7,96 | 2,11 |
| ip + yol | 243.108 | %1,44 | 1,47 |
| ip + tuz (8) | 16.000 | %3,49 | **1,33** |

- **ip'de sıcak nokta var:** tek IP isteklerin %27,83'ü; en iyi ihtimalle bile 0,2783 × 8 = 2,23 (hesap), ölçülen
  2,63. Hangi IP'lerin çakıştığı hash'e bağlı (ham IP'li ilk ölçümde 3,13); alt sınır aynı.
- **tarih ve saat dengeli ama az değerli:** 14 ya da 24 değer 8 bölüme hash'lenince çakışıyor (bir bölüm boş).
- **Çözüm ve önce/sonra (Tablo 6.2):** olaylar × `ip_bilgisi` join'i (soru 4'ün çekirdeği), 1 ısınma + 3 ölçüm,
  AQE birleştirme ve çarpıklık çözümü kapalı.

**Tablo 6.2 — Sıcak noktanın bir işe etkisi**

| Yöntem | Süre (medyan) | Join görevi: en çok ÷ medyan kayıt |
|---|---|---|
| A. Sort-merge, ip'ye göre shuffle | 1,08 s | 3,06 |
| B. A + tuzlama (boyut tablosu 8 kez çoğaltılır) | 1,42 s | 1,23 |
| C. Broadcast join | **0,61 s** | olay tarafı shuffle edilmiyor |

**Karar: boyut tablosuyla broadcast join.** Tuzlama görev dengesini düzeltti (3,06 → 1,23) ama ek maliyeti
(8 kat boyut tablosu, büyük shuffle) bu boyutta kazancı geçti (1,08 → 1,42 s). Broadcast sıcak noktayı tamamen
kaldırıyor; `ip_bilgisi` 2.000 satır, Spark'ın 10 MB eşiğinin çok altında. Tuzlama iki tablo da büyükse gerekir.
Kafka'da anahtar `ip` kaldı (Bölüm 8): 4 bölümde en dolu ÷ ortalama 1,55, tepe yükte en dolu bölüm tek bölüm
kapasitesinin %0,15'i (hesap).

**İdempotentlik.** Üretici olayların %0,199'unu birebir iki kez yazıyor (3.000.000 → 2.994.039, 5.961 fazla). Ham ↔
tekil: saatlik istek sayısında en çok 500 fark, 5xx oranında 0,0145 yüzde puanı, en çok istek atan IP'de 1.728 fazla
sayım (%0,21). Sonuç az ama bozuluyor → toplu hatta `dropDuplicates`, akışta `dropDuplicatesWithinWatermark`. Olayda
benzersiz kimlik olmadığı için aynı milisaniyede birebir aynı iki gerçek istek de tek sayılır. [Yorum]

**Tablo 6.3 — Çoğaltma**

| Bileşen | Kitte | Üretimde | Neden |
|---|---|---|---|
| Kafka | 1 (`*_REPLICATION_FACTOR: 1`) | 3 kopya, `min.insync.replicas=2` | düğüm ölünce yazma sürsün, onaylanmış olay kaybolmasın |
| S3 (SeaweedFS) | 1 (`replication: "000"`) | 3 kopya ya da silme kodlaması | ham veri 365 gün tek kaynak |
| Delta tablosu | S3'teki kadar | S3'teki kadar | tablo S3 dosyalarından ibaret |
| Spark | kopya yok | — | kaybolan görev soy ağacından yeniden hesaplanır |
| Elasticsearch | 0 yedek, tek düğüm | 3 düğüm, 1 yedek | düğüm ölünce arama sürsün |
| MongoDB | 1 mongod | 3 üyeli replica set | birincil ölünce yenisi seçilsin |

**Tutarlılık (H03 §5.2–5.3).**
- *Alım (üretici → Kafka): bölünmede C, PC/EC.* Kayıp sınırı %1; üretimde `acks=all` + `min.insync.replicas=2` ile
  yeterli kopya yoksa Kafka yazmayı reddeder, üretici tamponlar ve yeniden dener — olay kaybolmaz, gecikir.
- *Sunum (MongoDB, pano): bölünmede A, normal günde C → PA/EC* (H03'ün MongoDB sınıfı). Bölünmede ikincilden okumaya izin
  (`primaryPreferred`): sonuç günde bir değiştiği için bayat cevap hiç cevap olmamasından iyi. Normal günde birincilden
  tutarlı okuma; gecikme için ödün gerekmiyor (p99 0,34 ms, sınır 200 ms).
- Kitte bölünme = bileşenin tamamen durması; Bölüm 11'de denendi.

# 7. Toplu hat (Z5)

`is/toplu_is.py`: `s3://ham/log/` JSON (elle şema) → tekrar at → ip → `ip_takma` (KVKK) → Parquet + Delta
(`tarih=`) + kirli satırların kopyası karantinaya → soru 3 (toplama) ve soru 4 (`ip_bilgisi.csv` ile broadcast join +
toplama) → `s3://islenmis/sonuc/` ve `analiz/sonuc/*.csv`. Soru 3: Türkiye saatine göre (gün, saat) başına istek,
durumu dolu istek, 5xx → 336 satır. Soru 4: ip ve ajan dolu satırlar → join → (ülke, kurum türü) başına istek, bot
isteği, IP sayısı → 16 satır.

**explain() — soru 4 (`kanit/explain-1.txt`).** Plan aşağıdan yukarı: Scan → Filter → BroadcastHashJoin →
HashAggregate ×2 → Exchange → HashAggregate ×2 → Exchange → HashAggregate → Exchange → Sort.
- *Aşağı itilen filtre* (1): `PushedFilters: [IsNotNull(ip_takma), IsNotNull(ajan)]`, `ReadSchema` 2 sütun.
- *Takma ad yalnızca boyut tablosunda:* (5), (8) `BatchEvalPython [hmac_sha256(ip)]`, 2.000 satır; tuz planda yok.
- *Join (11) BroadcastHashJoin:* (10) `BroadcastExchange` — 2.000 satırlık tablo her göreve gönderiliyor, 3 M satırlık
  olay tarafı join için shuffle edilmiyor.
- *Exchange (14) `hashpartitioning(ulke, kurum_turu, ip_takma, 8)`:* `countDistinct(ip_takma)` yüzünden; Spark farklı
  sayımı iki adıma bölüyor. Öncesindeki ön-sayım (13) sayesinde ağdan 3 M satır değil ≈ 27.800 ara satır geçiyor
  (3,4 MiB).
- *Exchange (17) `hashpartitioning(ulke, kurum_turu, 8)`:* asıl `groupBy`; (16) yine ön-toplama.
- *Exchange (19) `rangepartitioning(istek DESC, 8)`:* `orderBy`.
- Soru 3 (`kanit/explain-2.txt`): `ReadSchema: struct<olay_zamani,durum>`; Exchange (4) `groupBy(tr_tarih, tr_saat)`,
  Exchange (6) `orderBy`.
- *map / shuffle / reduce:* map = okuma + filtre + join + ön-toplama, ağsız; shuffle = Exchange'ler; reduce = Exchange
  sonrası toplama. Shuffle kaçınılmaz: aynı grubun satırları farklı dosyalarda.

**Spark UI (`kanit/spark-ui-*.png`, Şekil 7.1).** Parquet yazma aşaması (aşama 8): 7 görev, görev başına 213.854 –
855.393 kayıt — 14 gün 8 bölüme hash'lenince bir bölüm boş, birine 4 gün düşüyor (Tablo 6.1'deki tarih çakışması).
Görev süreleri 4 – 9 s (medyan 6 s), kayıt sayısıyla orantılı değil (4 günlük görev 5 s, 3 günlük 9 s). Bellek taşması
336 MiB bellek / 74,6 MiB disk.

![Şekil 7.1 — Spark UI, aşama 8 (Parquet yazma): görev süresi ve kayıt dağılımı](../kanit/spark-ui-asama8-gorevler.png){width=90%}

**Tablo 7.1 — Performans kararı: soru 4'ün join'i (aynı sorgu, `collect()` dahil, 1 ısınma + 5 tekrar dönüşümlü)**

| | ÖNCE: sort-merge (broadcast kapalı) | SONRA: broadcast |
|---|---|---|
| Ortalama | 2,03 s | **1,24 s** (1,64 kat hızlı) |
| Medyan | 2,05 s | 1,20 s |
| Exchange (Final Plan) | 4 | 3 |
| En büyük shuffle | 312,0 MiB, 2,99 M satır (olay tablosunun tamamı) | 3,4 MiB, 27.800 satır |

Neden: sort-merge'de olay tablosu `ip_takma`'ya göre karıştırılıyor ve sıcak IP yüzünden bir görev diğerlerinin 3,1
katı kayıt alıyor; broadcast'te bu shuffle yok. İki yöntemin sonucu birebir aynı (betik denetliyor). Süreye boyut
tablosunun takma adı da giriyor (takma adla okuma 0,19 s, takma adsız 0,04 s) — iki yöntemde aynı. Bedel: küçük tablo
driver belleğinde (218,9 KiB, `explain-1-sortmerge.txt` (15)); milyonlarca IP olsaydı sort-merge + tuzlama.

Kirli veri kararı ve grafikler: Bölüm 10.

# 8. Akış hattı (Z8)

`is/akis_iskelet.py` (kitin iskeleti, TODO'lar dolduruldu) · deneyler `is/akis_deneyi.sh` → `is/akis_olcum.py`. Gerçek
(ground truth) her deneyde konunun toplu okunmasıyla.

**Konu tasarımı: `web-loglari`, 4 bölüm, anahtar `ip`.**
- *Bölüm sayısı hızdan:* tepe 600 olay/s; tek bölüm bu makinede tüketicide 159.188 olay/s taşıyor
  (`kafka-consumer-perf-test`) → 1 bölüm yeterdi (kapasitenin %0,4'ü). 4 bölüm Spark'a 4 görevle paralel okuma veriyor.
- *Anahtar:* üretici `ip` yazıyor, bölümleyici CRC32(anahtar) mod bölüm sayısı (librdkafka). 14 günün IP sayımıyla
  hesap: 2 bölümde 1,54, 4'te 1,55, 8'de 2,78; ip|yol 4'te 1,11. Gerçek konuda ölçülen 1,55 → hesap tutuyor. `ip`
  kaldı: tepede en dolu bölüm ≈ 233 olay/s, darboğaz değil; aynı IP'nin olayları aynı bölümde kalıyor.
- *Sıra garantisi* yalnızca bölüm içinde (aynı IP sıralı). İş sıraya güvenmiyor: pencereler `olay_zamani`'na göre.
- *Üretici:* `acks=all` + idempotent. `acks=all` lider bütün eş kopyalar yazmadan onaylamaz; idempotentlik üreticinin
  kendi yeniden denemesinden doğan kopyayı atar. Ölçüm (`kafka-producer-perf-test`, 600.000 kayıt): 333.148 kayıt/s
  (`acks=all` + idempotent) ↔ 340.136 (`acks=1`) — fark %2; tek broker'da ISR yalnızca lider. Uygulamanın iki kez
  gönderdiği olayı (%0,2) idempotentlik ayıklamaz → akış işi ayıklıyor.

**Tablo 8.1 — Akış işi**

| Sorgu | Pencere | Tetik | Çıktı (Delta, `s3://tablolar/akis/<ad>/`) |
|---|---|---|---|
| `uyari` (soru 1: 5xx oranı eşiği aştı mı) | 5 dk kayan, 1 dk kayma | 2 s | `uyarilar` |
| `yol` (soru 2: en yavaş yol, p95 `sure_ms`) | 5 dk kayan, 1 dk kayma | 5 s | `yol_p95` |
| `sayim` (deneyler için) | 1 dk sabit | 5 s | `sayim` |

- **Eşik %20:** 14 günlük toplu veride aynı pencereyle 20.156 pencere: %15'te 10 yanlış alarm, %20'de 0 ve 14 günün
  patlamasının hepsi yakalanıyor → yanlış alarm vermeyen en düşük aday. Akışta ek şart: pencerenin en az 4 dakikası
  geçmiş olmalı (yoksa yeni açılan pencerede üreticinin dakikalık küçük patlaması yanlış alarm veriyordu).
- **Watermark 10 dk:** kart: olayların %5'i en fazla 10 dk geç, kayıp sınırı %1. Gecikme 30 s – 10 dk düzgün →
  %1 için W ≥ ~8 dk (hesap); 10 dk kartın en geç olayını da sayıyor. Ödün: pencerenin kesin sonucu ve durum belleği
  10 dk; uyarı bunu beklemiyor (update kipi açık pencerenin ara değerini her tetikte veriyor).
- **Checkpoint yerel diskte (ölçülmüş karar):** S3'te uyarı yığınının medyanı 6,52–10,88 s (5 s sınırını aşıyor),
  yerel diskte 1,00 s. Bedel: kapsayıcı silinirse iş konuyu baştan okur; MERGE üzerine yazdığı için sonuç yine doğru.
- **Uyarı gecikmesi** (deney wm05, 303 yığın; yığın bitişi − yığındaki en yeni olay): p50 1,39 s · p95 2,28 s ·
  p99 2,44 s · en büyük 3,08 s → 5 s sınırının altında.

**Tablo 8.2 — Watermark deneyi (10 dk, 300 olay/s; iki sayım sorgusu yan yana)**

| | wm05 (kart: %5 geç) | wm30 (%30 geç) |
|---|---|---|
| Üreticinin gönderdiği (tekrarsız) / Kafka'daki mesaj | 180.000 / 180.384 | 180.000 / 180.375 |
| Geç olay (> 25 s) | 8.910 (%4,95) | 54.230 (%30,13) |
| Watermark 10 dk: sayıma girmeyen | **0** | **0** |
| Watermark 2 dk: sayıma girmeyen | 7.143 (%3,97) | 43.611 (%24,23) |
| Fazla sayılan 1 dk pencere | 0 | 0 |

- 10 dk iki oranda da hiç olay kaçırmadı; 2 dk kart oranında bile %1 sınırını aşıyor. Hesapla tutuyor:
  P(gecikme > 2,5 dk) = 450 ÷ 570 = %78,9 → × %4,95 = %3,9 (ölçülen %3,97), × %30,13 = %23,8 (ölçülen %24,23).
- Mesaj sayısı "gönderilen"den 384 / 375 fazla: üretici olayların %0,2'sini iki kez yazıyor ve saymıyor; ayıklama
  olmasaydı tablo gerçeği 384 aşardı. Fazla sayılan pencere yok.

**Soru 1'in sınavı — büyük 5xx patlaması** (üretici günde bir saat 20 dk boyunca olayların %80'ini 5xx yapıyor;
Şekil 10.4): ilk uyarı TR 22:01:00, patlamadan 60 s sonra (pencere 21:57–22:02, o an %22,9). Uyarı sürerken her yığın
eşiği aşan bütün pencereleri yeniden yazdığı için gecikme p95 6,81 s'ye çıktı → düzeltme: her pencere için uyarı bir kez.
Sınav (eşik %1, her pencere uyarı verir, 292 yığın): p95 2,49 s, p99 5,00 s; 5 s'yi aşan yalnızca işin ilk 2 yığını
(tablo oluşturulurken).

**Yeniden başlatma deneyi ve teslim garantisi.** Asıl konu, 8 dk, 144.000 olay; iş 4. dakikada SIGINT ile durduruldu,
39 s sonra yeniden başlatıldı. "Yığın Delta'ya yazıldı ama commit yazılmadan çöktü" anı elle kuruldu (bitmiş son yığının
commit'i silindi). Sonuç: `sayim` **144.000** (sayıma girmeyen 0, fazla/eksik pencere 0); Delta geçmişinde
`sayim yığın 45` ve `yol_p95 yığın 44` MERGE'leri iki kez var — aynı yığın iki kez yazıldı, toplam değişmedi.
**Kafka → Delta tam bir kez etkisi:** (1) checkpoint → en az bir kez; (2) MERGE (pencere anahtarıyla üzerine yazma) →
tekrar işlenen yığın sonucu değiştirmiyor; (3) `dropDuplicatesWithinWatermark` → üreticinin iki kez gönderdiği olay.
Sınırlar: konsoldaki uyarı satırı en az bir kez (tablo tam bir kez); Kafka tek kopya.

# 9. Servis deposu ve arama / pano (Z6, Z9)

## 9.1 Servis deposu: MongoDB 7.0 (Z6)

Yükleme `araclar/servis_yukle.py`, ölçüm `araclar/servis_olcum.py`; istemci `araclar` kapsayıcısında (aynı makine).
Spark'la aynı soruyu sormak 1,20 s (soru 4 medyanı) — sınırın (p99 ≤ 200 ms) 6 katı; toplu iş sonucu önceden
hesaplıyor, servis deposu yalnızca okuyor.

**Tablo 9.1 — Erişim desenleri (her desen 100 ısınma + 1.000 sorgu; sıklıklar kartta yok → [Varsayım])**

| # | Sorgu | Kim / sıklık [Varsayım] | Sınır p99 | Ölçülen p50 / p99 |
|---|---|---|---|---|
| E1 | Bir IP'nin özeti (toplam, bot, 5xx, ülke/kurum, gün gün istek) | güvenlik, uyarı başına 1–5 | 200 ms | 0,20 / 0,34 ms |
| E2 | Bir günün saatlik trafiği ve 5xx oranı | operasyon panosu, dakikada 1 | 200 ms | 0,30 / 0,57 ms |
| E3 | Ülke × kurum türü bot oranı | haftalık rapor, saatte birkaç | 200 ms | 0,28 / 0,64 ms |
| E4 | En çok istek atan 10 IP | güvenlik panosu, dakikada 1 | 200 ms | 0,34 / 0,58 ms |

**Seçim: MongoDB.** Desenler anahtarla (E1, E2) ya da küçük hazır sonucun tamamıyla (E3, E4) okunuyor; join yok, yazma
yalnızca toplu iş bitince. E1'in cevabı tek bir "IP kartı" → belge deposu kartı tek belge olarak tutuyor; `_id`
eşitlik ve aralık sorgusunu karşılıyor, E4 için `istek` indeksi. Alternatifler: Redis (E1 için hızlı, ama E2/E4 için
veri yapısı elle; hepsi bellekte), PostgreSQL (günlük dizi ayrı tablo → kart join'li), Cassandra (yazma ağırlıklı çok
düğüm için; bizde yük okuma, 2.352 belge).

**Veri modeli.** `saatlik_trafik` (`_id` "2026-11-20T03", 336 belge), `bot_grup` (`_id` "TR|veri-merkezi", 16),
`ip_ozet` (`_id` = takma ad, 2.000; ülke/kurum ve gün gün dizi gömülü). Yükleme `_id` ile upsert ve yeni sonuçta
olmayan belgeleri siliyor → idempotent (iki kez çalıştırıldı, belge sayısı aynı).

**Tablo 9.2 — Gömme ↔ referans (IP kartı, E1)**

| | Gömülü (seçilen) | Referans, `$lookup` | Referans, uygulamada 3 find |
|---|---|---|---|
| p50 / p99 | **0,21 / 0,38 ms** | 0,41 / 0,56 ms | 0,67 / 1,03 ms |
| Veri (BSON) / indeks | **1.996,9 / 200,0 KiB** | 6.545,8 / 1.280,0 KiB | aynı |

Gömmenin riski sınırsız büyüyen dizi: burada günde 1 öğe (55 B), 365 günde belge ≈ 19,8 KiB (16 MiB sınırının çok
altında, hesap); olay başına öğe olsaydı (en çok IP 833.345 istek) referans gerekirdi.

**Shard anahtarı.** `ip_ozet` → hashed `_id`: belgeler dengeli (4 shard'da en dolu %27,4) ama trafik dengesiz — sıcak
IP'nin shard'ı isteklerin %39,8'i (hesap). Monoton artan anahtar (`"tarih-saat"`, zaman, ObjectId) aralık shard'ında
bütün yeni yazmaları son chunk'a, tek shard'a toplar; çözüm hashed anahtar (aralık sorgusu bu kez bütün shard'lara
gider) ya da bileşik anahtar (önce IP, sonra zaman). [Yorum — tek düğümde denenemez]

## 9.2 Arama ve pano: Elasticsearch 8.15.3 + Kibana (Z9)

`is/arama_yukle.py`: Delta → ES (`elasticsearch-spark`), 22,0 s, 136.044 belge/s, 2.994.039 belge (Delta ile fark 0),
indeks 323,1 MiB (Parquet zstd'nin ~7 katı; yarısı `_source`). Eşleme bizim, dinamik eşleme kapalı (`strict`).

**Tablo 9.3 — Eşleme ve analizör karşılaştırması**

| Sorgu | Alan (analizör) | Sonuç | Doğru |
|---|---|---|---|
| `/urun` | `yol` (keyword) | 0 | 1.149.657 |
| `/urun` | `yol.agac` (`path_hierarchy`) | 1.149.657 | 1.149.657 |
| `/urun/241` | `yol.agac` | 2.475 | 2.475 |
| `/urun/241` | `yol.standart` (standard) | **1.149.973** | 2.475 |
| `bot` | `ajan` (standard) | 0 | 498.664 |
| `googlebot` | `ajan` (standard) | 498.664 | 498.664 |
| `Googlebot` önek | `ajan.ham` (keyword) | 498.664 | 498.664 |

Standard analizör yolu kelimelere bölüp yapıyı kaybediyor (`/urun/241` → `urun` VEYA `241`: bütün ürün sayfaları +
alakasız `/api/stok/241`); `path_hierarchy` hem "bu ürün" hem "bütün ürünler" sorusunu doğru cevaplıyor. `ip_takma`
keyword, ham IP indekste yok. Türkçe analizör kullanılmadı: değerler ASCII, kökü bulunacak Türkçe metin yok.

**Tablo 9.4 — Sorgular (50 tekrar, 5 ısınma, istek önbelleği kapalı; `took` p50 / p95)**

| # | Soru | Sonuç | took |
|---|---|---|---|
| A1 (arama) | 3 Aralık'ta ürün sayfalarında 5xx alan en yavaş 10 istek | 5.802 eşleşme, en yavaşı 7.268 ms | 1 / 3 ms |
| A2 (arama) | En çok istek atan IP'nin son 20 isteği | 833.345 eşleşme | 2 / 2 ms |
| T1 (toplama) | Saat başına istek ve 5xx | 336 saatin hepsi soru 3 ile birebir aynı | 103 / 115 ms |
| T2 (toplama) | Ülke × kurum türü bot oranı | 16 grubun hepsi soru 4 ile birebir aynı | 167 / 180 ms |
| T3 (toplama) | 5xx sayısına göre ilk 10 yol | hepsi sabit sayfa, 10.782–11.078 | 3 / 4 ms |

**Pano** (`araclar/pano_kur.py` kodla kuruyor, Şekil 9.1): saat başına istek, saat başına 5xx oranı (%20 eşik çizgisiyle;
14 patlama eşiğin üstünde), 5xx'e göre ilk 10 yol, kurum türüne göre bot oranı, 5xx istekler tablosu (211.496 istek).
Pano her açılışta indeksi sorguluyor; indeks toplu işten sonra `arama_yukle.py` ile yeniden kuruluyor.

![Şekil 9.1 — Kibana panosu (14 gün)](../kanit/kibana-pano.png){width=95%}

# 10. Veri kalitesi ve bulgular (Z10)

## 10.1 KVKK notu

`ip` kişiyi tanımlayabilir → kişisel veri. **Karar: tuzlu hash (takma ad).** Toplu iş tekrarları attıktan sonra, işlenmiş
katmana yazmadan önce `ip`'yi `ip_takma` = HMAC-SHA256(gizli tuz, ip) ile değiştiriyor (`is/kvkk.py`); `ip_bilgisi.csv`
de aynı tuzla çevriliyor, join takma ad üzerinden. Eşleme birebir → IP başına sayım ve join korunuyor; toplu soruların
sonuçları ham IP'yle aynı çıktı. Alternatifler: son okteti maskelemek (IP başına analiz /24'e düşer), hiç saklamamak (IP
başına soru ve IP kartı cevaplanamaz).

**Tablo 10.1 — IP nerede nasıl tutuluyor**

| Nerede | IP | Neden |
|---|---|---|
| Kafka `web-loglari` | ham | üretici gönderiyor; akış tablolarında IP yok; saklama 7 gün (Kafka varsayılanı) |
| `s3://ham/log/`, `ip_bilgisi.csv` | ham | tek doğru kaynak: tuz değişirse takma adlar buradan yeniden üretilir; saklama 365 gün |
| Parquet, Delta (`log`, `log_kirli`) | `ip_takma` | işlenmiş katman, bütün analizler |
| MongoDB `ip_ozet`, ES `web-loglari`, Kibana | takma ad | servis, arama, pano |

- Tuz depoda yok: `.env` (git'e girmez), `docker-compose.yml` ile Spark'a geçiyor; yoksa iş başlamıyor. Takma ad Python
  UDF'siyle: Spark ifadesiyle hesaplansaydı tuzdan türeyen sabitler depodaki `explain` çıktılarına düşerdi.
- Ham katmana kitte erişim kısıtı yok (tek S3 anahtarı, kit sadeleştirmesi); üretimde kova politikasıyla yalnızca toplu
  işin kimliği okur. Bedel (ölçüldü): Parquet zstd +%9 (42,6 → 46,4 MiB).
- Sınır: takma ad anonim değil; tuzu bilen 2.000 IP'yi deneyerek geri çevirebilir. Kanıtlardaki örnek IP'ler ham
  katmanın incelemesinden; üretici sentetik, özel ağ aralığında (10.0.0.0/8) IP üretiyor.

## 10.2 Kirli veri

3.000.000 ham satırın 5.983'ü kirli (%0,199), 5.961'i birebir tekrar (%0,199). Her kirli satırda **tek bir alan**
eksik ya da boş (karantinada birden çok alanı boş satır 0). Ölçüm: `is/bicim_olcum.py`, `is/bulgu_olcum.py`.

**Tablo 10.2 — Kirli veri kararı**

| Kusur | Ham (satır, eksik / boş) | Karantinada (tekrar atıldıktan sonra) | Ne yapıldı | Etkisi |
|---|---|---|---|---|
| Birebir tekrar | 5.961 fazla kopya | — | **atıldı** | sayımları şişiriyor |
| `olay_zamani` | 0 / 0 | 0 | atılırdı | güne/saate yerleşmez |
| `ip` | 424 / 388 | 809 | tutuldu, karantinaya kopyalandı | soru 4'e girmedi |
| `ajan` | 466 / 431 | 895 | aynı | soru 4'e girmedi |
| `durum` | 409 / 448 | 854 | aynı | soru 3: istek sayımında var, 5xx paydasında yok |
| `yontem`, `yol`, `bayt`, `sure_ms` | 451/442 · 432/417 · 423/423 · 400/429 | 892 · 845 · 845 · 828 | aynı | toplu sorularda kullanılmıyor |
| **Toplam** | **5.983** | **5.968** (15'i tekrardı) | | soru 3: 854 · soru 4: 1.704 satır dışarıda |

Neden atılmadı: her satırda bir alan boş, geri kalanı geçerli bir istek; hepsini atmak soru 3'te 5.968 isteği eksik
sayardı. Neden düzeltilmedi: doğru değer bilinmiyor, uydurma olur. Neden ayrı tablo: `s3://tablolar/log_kirli`
(`bos_alanlar` sütunuyla) → kaynağa geri bildirim.

## 10.3 Grafikler (`analiz/grafikler.py`, son veriyle)

![Şekil 10.1 — Saat başına istek (14 günün ortalaması) ve 5xx oranı](../analiz/grafik/soru3_saatlik.png){width=80%}

**Bulgu:** trafik 20:00'de tepe yapıyor (saatte 17.032 istek), 03:00'te dibe iniyor (1.307) — 13 kat; 5xx oranı 14
günde %7,07, saat ortalamalarında %5,83 – %12,96.

![Şekil 10.2 — Gün × saat 5xx oranı](../analiz/grafik/soru3_gun_saat_5xx.png){width=80%}

**Bulgu:** 13 tam günün her birinde tek bir saatte 5xx oranı %29,9 – %31,3'e çıkıyor ve bu saat günden güne değişiyor
(7 farklı saat); Şekil 10.1'deki 08:00 tepesi birkaç günün patlamasının aynı saate denk gelmesi.

![Şekil 10.3 — Ülke × kurum türü: trafik payı ve bot oranı](../analiz/grafik/soru4_bot_ulke_kurum.png){width=85%}

**Bulgu:** 15 veri merkezi IP'si trafiğin %68,7'sini üretiyor (çarpık anahtarın kaynağı). Bot oranı 16 grubun hepsinde
%31,98 – %34,06: bu üreticinin tasarımı (ajan 6 değerden eşit olasılıkla, IP'den bağımsız; ikisi bot → %33,3), grafik
join'in doğru çalıştığını gösteriyor, gerçek bir bot dağılımını değil.

![Şekil 10.4 — Akış: büyük 5xx patlaması, dakika başına 5xx oranı (deney patlama)](../analiz/grafik/akis_patlama_5xx.png){width=80%}

**Bulgu:** dakikalık 5xx oranı 21:59'da %4,1, 22:00'de %80,6; son 5 dakikanın oranı 22:01'de eşiği geçti ve ilk
uyarı patlamadan 60 s sonra çıktı — "en az 4 dakikası geçmiş pencere" şartının bedeli.

# 11. Bu sistem nerede kırılır? (Z11)

Deneyler `is/kirilma_deneyi.sh` (Adım 11'in akış deney fonksiyonlarıyla, ayrı konularda: `web-loglari-<deney>`, 4 bölüm,
kart oranında geç veri, watermark 10 dk) → `kanit/kirilma-deneyi.csv` ve `kanit/kirilma-deneyi.log` (zamanlar UTC).
Altısı gerçekten denendi; üçü önceki adımlarda ölçüldü. Kaynak: derslerin Tuzak Köşesi tabloları (ör. H03 §8).

**Tablo 11.1 — Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? | Denendi |
|---|---|---|---|---|---|
| 1 | Tek Kafka düğümü, kısa kesinti | broker 2 dk durur | akış işi 61 s sonra `TimeoutException` ile çöküyor (iş günlüğü); üretici `Connection refused` yazıyor ama olayları tutuyor; uyarı yığınları 172 s hiç çalışmıyor | Kafka 3 düğüm; akış işini otomatik yeniden başlatan gözetici (checkpoint'ten doğru devam ettiği ölçüldü) | **evet** |
| 2 | Tek Kafka düğümü, uzun kesinti → **sessiz kayıp** | broker 5 dk'dan uzun durur | üretici "180.000 gönderildi" diyor, Kafka'da 156.600 farklı olay: %13 kayıp; üreticide kayıp iletisi yok, akış tablosu "doğru" görünüyor. Yalnızca gönderilen ↔ Kafka karşılaştırmasında görünüyor | teslim geri çağrısı (düşeni say, uyar, diske yaz), `message.timeout.ms` kesintiye göre; Kafka 3 düğüm, `min.insync.replicas=2` | **evet** |
| 3 | Yük 10 katına çıkar | 3.000 olay/s (600'de sorun yok) | uyarı gecikmesi p99 19,57 s (sınır 5 s), 152 yığından 4'ü sınırı aşıyor; `yol`/`sayim` yığınları 27–30 s (ilerleme günlüğü) | Spark kümede; uyarı ayrı bir işte; `yol` sorgusunun tetiği seyrek | **evet** |
| 4 | Tek S3 düğümü, toplu yazma sırasında | S3 durur | yazma hata vermiyor, bekliyor (S3 istemcisi yeniden deniyor); S3 dönünce bitiyor — normalde 15,6 s süren iş 150 s | Delta sayesinde tablo yarım kalmıyor; S3 çok düğümlü; işe üst süre ve uyarı | **evet** |
| 5 | Tek mongod | servis deposu durur | IP kartı sorgusu 30 s bekleyip `ServerSelectionTimeoutError` | replica set; zaman aşımı sınır düzeyinde, "geçici olarak yok" cevabı | **evet** |
| 6 | Tek Elasticsearch düğümü | ES durur | arama 15,5 s sonra `ConnectionError`, Kibana `degraded`, pano boş; ES açılınca 16 s, Kibana 21 s | 3 düğüm, 1 kopya; indeks Delta'dan 22 s'de yeniden kurulur | **evet** |
| 7 | Sıcak IP (%27,83) | tek IP trafiğin dörtte biri | Kafka'da en dolu bölüm 1,55 kat; sort-merge join'de bir görev 3,06 kat kayıt; MongoDB'de hashed shard'da bir shard isteklerin %39,8'i (hesap) | broadcast join (ölçüldü), gerekirse tuzlama — "hash kullandım, yük dağılır" tuzağı (H03 §8) | Bölüm 6–9 |
| 8 | Kısa watermark | geç veri (%5, 10 dk'ya kadar) | 2 dk watermark'ta %3,97 (kart oranı), %24,23 (%30 geç veri) olay sayılmıyor | watermark 10 dk (iki oranda da kayıp 0) | Bölüm 8 |
| 9 | Checkpoint yerel diskte | kapsayıcı silinir | iş konuyu baştan okur; Kafka'nın 7 günü dışı yok | dayanıklı paylaşımlı disk | hayır [Yorum] |
| 10 | IP tuzu sızar | `.env` paylaşılır | takma adlar 2.000 IP denenerek geri çevrilir | gizli anahtar yönetimi, yeni tuzla yeniden üretim | hayır [Yorum] |

**Deney 1–2 — Kafka durur.** Akış işi açık, üretici 10 dk boyunca 300 olay/s; 150. saniyede `docker compose stop kafka`,
N saniye sonra `start`. İş çökünce aynı komutla yeniden başlatıldı (bir operatörün yapacağı gibi).

**Tablo 11.2 — Kafka kesintisi**

| | 120 s (`kafkadur120`) | 360 s (`kafkadur360`) |
|---|---|---|
| Üreticinin "gönderilen"i / Kafka'daki farklı olay | 180.000 / **180.000** | 180.000 / **156.600** |
| Kayıp | **0** | **23.400 (%13,0)** |
| Akış işi | çöktü (`Timeout of 60000ms expired before the position for partition … could be determined`) | çöktü (`Timed out waiting for a node assignment`) |
| Yeniden başlatınca Kafka'daki ↔ tablo | 180.000 = 180.000, fazla/eksik pencere 0 | 156.600 = 156.600, fazla/eksik pencere 0 |
| Uyarı yığınları arasındaki en uzun boşluk | 172 s | 409 s |

- **Ne gördük:** kısa kesintide üretici (librdkafka) mesajları belleğinde tuttu, hiç olay kaybolmadı; akış işi ise
  Kafka 60 s yanıt vermeyince kapandı ve yeniden başlatılınca checkpoint'ten tam bir kez etkisiyle devam etti.
  Uzun kesintide librdkafka 300 s'den (`message.timeout.ms` varsayılanı) eski mesajları düşürdü. Kitteki üretici
  teslim geri çağrısı kullanmadığı için "gönderilen" `produce()` çağrılarının sayısı; kayıp hiçbir çıktıda yok.
  Hesap: Kafka 380 s kapalı, ilk ≈ 80 s'de üretilenler dönüşte 300 s'yi geçmişti → 80 × 300 ≈ 24.000 (ölçülen 23.400).
  Kayıp sınırı %1, ölçülen %13.
- **Neye bakınca:** iş günlüğündeki `TimeoutException`; ilerleme günlüğünde yığın boşluğu; kayıp yalnızca üreticinin
  sayımı Kafka'daki gerçekle karşılaştırılınca (`is/akis_olcum.py`).

**Deney 3 — Yük (5 dk).**

**Tablo 11.3 — Yük deneyi**

| | 600 olay/s (kartın tepesi) | 3.000 olay/s (10 katı) |
|---|---|---|
| Gönderilen = sayılan | 180.000 = 180.000 | 900.000 = 900.000 |
| Uyarı gecikmesi p50 / p95 / p99 | 1,31 / 2,29 / 2,60 s | 1,51 / 3,37 / **19,57 s** |
| 5 s'yi aşan uyarı yığını | 0 / 153 | **4 / 152** |
| `yol` / `sayim` yığını en uzun (tetik 5 s) | 8,80 / 7,45 s | **27,32 / 29,88 s** |

Kartın tepesi sorunsuz: tepeye göre planlanan kapasite tutuyor. 10 katında aşan dört yığının biri işin açılışı, üçü
deneyin sonunda art arda; en uzunu (19,8 s) en uzun `sayim` (29,9 s) ve `yol` (27,3 s) yığınlarıyla aynı anda. Tek
makinede üç sorgu aynı çekirdekleri paylaşıyor, durumlu sorgular geri kalınca uyarıyı da bekletiyor [Yorum —
kaynak paylaşımı ayrıca ölçülmedi]. Kafka tıkanmıyor: en dolu bölüm ≈ 1.160 olay/s (hesap).

**Deney 4–6 — depolar durur.** S3, 3 M satırlık Delta yazması sürerken 120 s durdu: iş hata vermedi, S3 dönünce 25 s
içinde bitti, tablo tutarlı bir yeni sürüme geçti (2.994.039 satır, yetim dosya 0) — kesinti uzasaydı istemcinin
yeniden deneme hakkı biter, Delta tabloyu eski sürümde bırakırdı (Bölüm 5.3) [Yorum — denenmedi]. MongoDB durunca
IP kartı sorgusu 30.049,8 ms bekleyip `ServerSelectionTimeoutError` verdi, depo açılınca 5,9 ms; ES durunca A1 araması
15.517,7 ms bekleyip `ConnectionError` verdi, Kibana `degraded` oldu, ES açılınca veri yerindeydi (5.802 = 5.802).
İki depoda da asıl sorun hatanın kendisi değil, bekleme süresi: sınır 200 ms olan bir panoda istemci 15–30 s donuyor.

# 12. Yapay zekâ kullanım beyanı (Z12)

İki üye de proje boyunca Anthropic'in Claude modellerini kullandı (Batuhan: Claude sohbet arayüzü; Kerem: Claude Code,
terminalde çalışan kodlama aracı). Yönergenin izin verdiği gibi kod ve metin yazımında; kararlar ve denetim grupta.

| Araç | Kim | Hangi adımda | Ne için kullanıldı | Ne kadarı |
|---|---|---|---|---|
| Claude (Anthropic) | Batuhan | Adım 1–6 | kit kurulumundaki sorunların çözümü, ölçüm betiklerinin (kusurlar, biçim, kodek, dosya düzeni) ve rapor taslaklarının (`rapor/adim3-4.md` … `adim6`) yazımı | Betiklerin ve taslak metinlerin büyük kısmı araçla yazıldı; ölçümleri çalıştırmak, sonuçları okumak ve kodek/dosya düzeni kararları Batuhan'ın |
| Claude Code (Anthropic) | Kerem | Adım 7–17 | Spark işleri ve ölçüm/deney betikleri (`is/`, `araclar/` altındaki Adım 7 ve sonrası dosyalar), deneylerin çalıştırılması, rapor taslakları (`rapor/adim7…14`), bu raporun derlenmesi, README | Kodun ve taslak metinlerin büyük kısmı araçla yazıldı; soruların ve kararların seçimi, deneylerin tasarımı, sonuçların yorumu ve her sayının ölçümle denetlenmesi Kerem'in |
| Claude (Anthropic) | Batuhan | Adım 12 sonrası | Adım 7–12'nin bağımsız gözden geçirilmesi | gözden geçirme; KVKK tutarsızlığı (işlenmiş katmanda ham IP) ve birkaç sayı/cümle hatası bulundu, grupça düzeltildi |
| Claude (Anthropic) | Batuhan | Adım 17 (teslim) | rapor PDF'inin dizgisi (kapak, şema, sayfa düzeni) ve sunum slaytlarının hazırlanması | slaytlar ve PDF düzeni araçla hazırlandı; içerik, sayılar ve kararlar bu rapordan, kontrolü Batuhan'ın |

- Kararlar (bileşen seçimi, bölüm anahtarı, watermark ve eşik, gömme, KVKK) iki üye arasında konuşularak verildi;
  gerekçeleri ölçümleriyle raporda ve kod yorumlarında (`# KARAR (Adım N, Zx)`).
- Araçla yazılan her sayı `kanit/olcumler.csv` ile karşılaştırıldı (Adım 16). Ölçümle çelişen öneriler düzeltildi
  (ör. Adım 7'de "ip + yol en dengeli": takma adla yeniden ölçülünce ip + tuz).
- Kitin üreticisi ve iskeletleri hocanın başlangıç kitinden; değişiklikler `KITTEN_DEGISIKLIKLER.md`'de.

# 13. Katkı beyanı

| Üye | Öğrenci no | Yaptığı işler |
|---|---|---|
| Batuhan Bektaş | G231210379 | Depo ve kit kurulumu, ortam doğrulaması (Adım 1–2), senaryo kartı, veri sözlüğü, dört kusur, sorular, ölçek hesabı (Adım 3–4), mimari taslağı ve garanti tablosunun ilk hâli (Adım 5), biçim/kodek/dosya düzeni ölçümleri (Adım 6), Adım 7–12'nin çapraz kontrolü |
| Kerem Yunus Parlakyiğit | G231210044 | Bölümleme ve sıcak nokta (Adım 7), toplu iş, explain, Spark UI, performans kararı, grafikler (Adım 8), servis deposu (Adım 9), Delta (Adım 10), akış hattı ve deneyleri (Adım 11), arama ve pano (Adım 12), KVKK düzeltmesi ve ölçümlerin yenilenmesi, bulgular (Adım 13), kırılma deneyleri (Adım 14), mimari son hâl (Adım 15), rapor (Adım 16), README ve sıfırdan çalıştırma denemesi (Adım 17) |

Grup iki kişi (hocanın izniyle). İki üye de bütün kararları okudu ve onayladı.

| Üye | Onay (imza) | Tarih |
|---|---|---|
| Batuhan Bektaş | Onaylıyorum | 10.12.2026 |
| Kerem Yunus Parlakyiğit | Onaylıyorum | 10.12.2026 |

# Kaynakça

- [H01] Kaynak, S. *BSM 461 Büyük Veriye Giriş — Hafta 1 Ders Notu: Veri Tek Makineye Sığmadığında*, §7 "Tek Makine
  2026'da Nereye Kadar Gider?". Sakarya Üniversitesi, 2026-2027 Güz.
- [H03] Kaynak, S. *BSM 461 Büyük Veriye Giriş — Hafta 3 Ders Notu: Dağıtık Sistemlerin Dört Acı Gerçeği*, §5.2 CAP,
  §5.3 PACELC. Sakarya Üniversitesi, 2026-2027 Güz.
- [Kit] Kaynak, S. *bsm461-proje-kit*. https://github.com/sumeyyekaynak/bsm461-proje-kit (README, üretici, iskeletler).
- [Yönerge] *BSM 461 Dönem Projesi · Ödev Yönergesi*, 2026-2027 Güz.
- Apache Spark 3.5 belgeleri: Structured Streaming programlama kılavuzu (watermark, `dropDuplicatesWithinWatermark`),
  SQL performans ayarı (broadcast join, AQE). https://spark.apache.org/docs/3.5.3/
- Delta Lake 3.2 belgeleri: `DESCRIBE HISTORY`, zaman yolculuğu, `RESTORE`, `MERGE`. https://docs.delta.io/3.2.0/
- Apache Kafka 4.0 belgeleri: üretici ayarları (`acks`, idempotence), konu ve bölüm. https://kafka.apache.org/40/documentation.html
- librdkafka yapılandırma belgesi (`partitioner` consistent_random, `message.timeout.ms`).
  https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
- Elasticsearch 8.15 belgeleri: `path_hierarchy` belirteçleyici, `standard` analizör, `_disk_usage`.
  https://www.elastic.co/guide/en/elasticsearch/reference/8.15/
- MongoDB 7.0 belgeleri: veri modeli (gömme ↔ referans), `readPreference`, hashed shard anahtarı.
  https://www.mongodb.com/docs/v7.0/
- RFC 2104, *HMAC: Keyed-Hashing for Message Authentication*, 1997.

# Ekler

- **Ek A — Ortam kanıtı:** `kanit/ortam.png` (`dogrula.sh --tam`, bütün servisler açık, 2026-12-07), `kanit/ortam.txt` (Adım 2, PowerShell).
- **Ek B — Senaryo kartı:** `kanit/senaryo.txt` (kapakta).
- **Ek C — Veri sözlüğü:** `rapor/adim3-4.md`.
- **Ek D — Bütün ölçümler:** `kanit/olcumler.csv` (ad, değer, birim, nasıl ölçüldü); adım adım ham çıktılar
  `kanit/adim*_*.csv`.
- **Ek E — Adım taslakları (ayrıntılı tablolar ve deneylerin akışı):** `rapor/adim3-4.md` … `rapor/adim14-kirilma.md`.
- **Ek F — Planlar ve görüntüler:** `kanit/explain-*.txt`, `kanit/spark-ui-*.png`, `kanit/kibana-pano.png`.
- **Ek G — Kırılma deneylerinin günlüğü:** `kanit/kirilma-deneyi.log`, `kanit/kirilma-deneyi.csv`.

