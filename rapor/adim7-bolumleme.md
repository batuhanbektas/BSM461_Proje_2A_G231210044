# Adım 7 — Bölümleme, çoğaltma, tutarlılık (Z3) · rapor bölüm 6 taslağı

Bütün sayılar `kanit/olcumler.csv` (ham çıktı: `kanit/adim7_bolum.csv`, planlar: `kanit/explain-adim7-join.txt`).
Veri: 3.000.000 olay, 14 gün (2026-11-20 … 12-03), `--bitis 2026-12-04` ile üretildi — Adım 6'nın verisiyle birebir
aynı (`kanit/veri_parmak_izi.txt`, KITTEN_DEGISIKLIKLER.md §2). Temizlenmiş Delta tablosu: 2.994.039 satır.
Makine: Windows 11, Docker Desktop (WSL2), Spark 3.5.3 local, 20 çekirdek, driver 1 GB, `shuffle.partitions` 8.
Ölçüm betiği: `is/bolum_olcum.py` (2026-12-05).

## Aday anahtarlar ve sıcak nokta
Yöntem: `repartition(8, anahtar)` → Spark'ın kendi hash bölümleyicisi; `spark_partition_id()` başına satır sayıldı.
Ortalama bölüm = 2.994.039 ÷ 8 = 374.255 satır.

| Anahtar | Farklı değer | En büyük anahtarın payı | 8 bölümde en dolu ÷ ortalama |
|---|---|---|---|
| ip | 2.001 ¹ | %27,83 (`10.68.174.40`) | **3,13** |
| yol | 1.012 ¹ | %5,15 | 1,66 |
| tarih | 14 | %7,14 | 2,29 ² |
| saat (UTC) | 24 | %7,96 | 2,11 ² |
| ip + yol | 243.108 | %1,44 | **1,29** |
| ip + tuz (8) | 16.000 | %3,49 | 1,63 |

¹ Boş değer de bir anahtar: 809 satırda `ip`, 845 satırda `yol` boş (kirli kayıt, Z10). Gerçek IP sayısı 2.000.
² Veri dengeli (her gün 1/14 = %7,14) ama 14 ya da 24 değer 8 bölüme hash'lenince çakışıyor: tarih'te bir bölüme 4 gün
  düşüyor, bir bölüm hiç satır almıyor. Az değerli anahtarın sorunu çarpıklık değil, hash çakışması.

- **ip'de sıcak nokta var:** en dolu bölüm 1.172.614 satır (toplamın %39,2'si). Tek bir IP %27,83 olduğu için en iyi
  ihtimalle bile oran 0,2783 × 8 = 2,23 olurdu (hesap); diğer büyük IP'lerin aynı bölüme düşmesiyle 3,13 ölçüldü.
  Kafka'da da aynı: anahtar = ip, 3 bölüm → en dolu ÷ ortalama 1,77 (Adım 3, `kafka_en_dolu_bolum_ortalama_orani`).
- **Bileşik anahtar (ip + yol) en dengeli:** 1,29. Bedeli: aynı IP'nin olayları farklı bölümlere dağılır →
  IP başına sıra ve IP başına tek görevde toplama kaybolur.
- **Tuzlama (ip + tuz):** 3,13 → 1,63. Tuz `pmod(xxhash64(olay_zamani, yol, sure_ms), 8)` — rastgele değil, olaydan
  türetiliyor: iş yeniden çalışınca aynı olay aynı tuzu alır (idempotent, H3). `rand()` kullanılsaydı yeniden
  denemede olay başka bölüme düşebilirdi.

## Sıcak noktanın bir işe etkisi — önce / sonra
İş: olaylar × `ip_bilgisi.csv` (join anahtarı `ip`) → (ulke, kurum_turu) başına istek — toplu soru 4'ün çekirdeği.
1 ısınma + 3 ölçüm, üç yöntem dönüşümlü; AQE bölüm birleştirme ve AQE çarpıklık çözümü kapalı (karşılaştırma adil
olsun diye). Görev dağılımı Spark UI REST'inden (`taskSummary`), join aşamasının görevleri.

| Yöntem | Süre (medyan) | Join görevi: en çok ÷ medyan kayıt | En uzun görev |
|---|---|---|---|
| A. Sort-merge join, ip'ye göre shuffle | 0,92 s | **4,72** (1.172.869 ÷ 248.425) | 0,45 s (medyan 0,15 s) |
| B. A + tuzlama (boyut tablosu 8 kez çoğaltıldı) | 1,26 s | **1,63** (611.525 ÷ 376.254) | 0,53 s (medyan 0,34 s) |
| C. Broadcast join | **0,50 s** | olay tarafı shuffle edilmiyor ³ | — |

³ C'de en çok shuffle okuyan aşama yalnızca son toplama (görev başına en fazla 84 kayıt).

- **Tuzlama görev dengesini düzeltti (4,72 → 1,63) ama işi yavaşlattı (0,92 → 1,26 s).** Bu veri boyutunda en uzun
  görev 0,45 s; tuzlamanın ek maliyeti (boyut tablosunun 8 katı, ek hash sütunu, daha büyük shuffle) kazancı geçiyor.
- **Karar (Adım 8'de uygulanacak): boyut tablosuyla join broadcast.** A'ya göre 1,8 kat hızlı (0,92 ÷ 0,50) ve sıcak
  noktayı tamamen ortadan kaldırıyor: büyük tablo hiç shuffle edilmiyor, her görev kendi payını yerinde join'liyor.
  `ip_bilgisi.csv` 2.000 satır; Spark'ın `autoBroadcastJoinThreshold` varsayılanının (10 MB) çok altında, yani Spark
  bunu kendiliğinden de seçiyor — A'yı görmek için broadcast'i bilerek kapattık. Planlar: `kanit/explain-adim7-join.txt`
  (A, B: `SortMergeJoin` + iki `Exchange`; C: `BroadcastHashJoin` + `BroadcastExchange`).
- ip'ye göre `groupBy` (Adım 6 sorgusu) sıcak noktadan az etkilenir: plan Exchange'den önce `partial_count` yapıyor
  (`kanit/explain-toplu-iskelet.txt` (3)) → ağdan satır değil, görev başına en fazla ~2.000 ara sayı geçer.
  [Çıkarım — planın okunması; ayrıca ölçülmedi]
- Tuzlama ne zaman gerekir: iki taraf da büyükse (broadcast mümkün değilse) ya da IP başına birleştirilemeyen bir
  hesap varsa (ör. IP başına oturum/pencere). Gerçek ölçekte (günde ~26 M olay, Z1) en dolu görevin payı aynı kalır
  (%39), süresi ölçekle büyür. [HİPOTEZ — bu ölçekte denenmedi]
- Ölçülmeyen alternatif: AQE'nin çarpık join çözümü (`spark.sql.adaptive.skewJoin.enabled`, varsayılan açık). Bu veride
  bölüm boyutu eşiğin (256 MB) altında kaldığı için devreye girmesi beklenmez. [ölçülmedi]

## Seçilen anahtarlar (özet)
| Nerede | Anahtar | Denge (ölçüm) | Neden |
|---|---|---|---|
| S3 dizini (Z4) | `tarih=` | her gün %7,14 | gün budaması (Adım 6) |
| Spark join | — (broadcast) | shuffle yok | 0,50 s vs 0,92 s |
| Kafka konusu (Z8) | **ip** (kitteki üretici), 4 bölüm | 1,55 (hesap) · 1,56 (ölçülen) | Adım 11'de karara bağlandı: üreticinin bölümleyicisi murmur2 değil, librdkafka'nın CRC32'si. ip + yol 4 bölümde 1,11 olurdu ama saniyede 600 olayda en dolu bölüm bile tek bölüm kapasitesinin çok altında → çarpıklık darboğaz değil, üretici değiştirilmedi (rapor/adim11-akis.md) |

## Tekrar eden olaylar (idempotentlik)
Üretici olayların %0,199'unu iki kez yazıyor: 3.000.000 ham satır → `dropDuplicates()` sonrası 2.994.039 (5.961 fazla).

| Sorgu | Ham (tekrarlı) − tekil |
|---|---|
| Toplu soru 3, saat başına istek (24 saatin en büyük farkı) | 500 istek |
| Toplu soru 3, saat başına 5xx oranı (en büyük fark) | 0,0145 yüzde puanı |
| En çok istek atan IP (`10.68.174.40`) | 1.728 fazla sayım (835.073 vs 833.345, %0,21) |

- **Sonuç bozuluyor ama az:** sayımlar %0,2 şişiyor, oranlar neredeyse değişmiyor. Toplu hatta tekilleştirme
  yapıyoruz (kit iskeletinde var); akışta ayrıca gerekecek (Adım 11: watermark + `dropDuplicates`).
- Tekilleştirme 8 alanın hepsinin aynı olmasına bakıyor. Gerçekten iki ayrı istek aynı milisaniyede, aynı IP'den,
  aynı yola, aynı bayt ve süreyle gelirse yanlışlıkla silinir. Olayda benzersiz bir kimlik (istek kimliği) yok; gerçek
  sistemde web sunucusu her isteğe bir kimlik basmalı. [Yorum]

## Çoğaltma (her bileşen)
| Bileşen | Kitte kaç kopya (kaynak) | Üretimde | Neden |
|---|---|---|---|
| Kafka | 1 — tek düğüm, `*_REPLICATION_FACTOR: 1` (docker-compose.yml) | 3 kopya, `min.insync.replicas=2` | bir düğüm ölünce yazma ve okuma sürsün, onaylanmış olay kaybolmasın |
| S3 (SeaweedFS) | 1 — `replication: "000"` (`/dir/status`) | 3 kopya ya da silme kodlaması | ham veri 365 gün tek kaynak (senaryo kartı); disk kaybı = veri kaybı |
| Delta tablosu | S3'teki kadar (1) | S3'ünki kadar | tablo S3 dosyalarından ibaret |
| Spark | kopya yok | — | kaybolan görev soy ağacından yeniden hesaplanır; akışta checkpoint S3'te |
| Elasticsearch | 0 yedek — `number_of_replicas: 0` (arama_ornek.py), tek düğüm | 3 düğüm, 1 yedek | düğüm ölünce arama sürsün |
| MongoDB | 1 — tek düğüm (docker-compose.yml) | 3 üyeli replica set | birincil ölünce yenisi seçilsin |

## Tutarlılık: CAP ve PACELC [TASLAK — grupça onaylanacak; KAYNAK: H3 slaytındaki tanımlarla karşılaştırılacak]
- **Alım (üretici → Kafka): bölünmede C.** Senaryo kartı: sayıma girmeyen olay en fazla %1. Üretimde `acks=all` +
  `min.insync.replicas=2` ile yeterli kopya yoksa Kafka yazmayı reddeder; üretici tamponlar ve yeniden dener → olay
  kaybolmaz, gecikir. Bölünme yokken de her yazma bütün eşzamanlı kopyaları bekler → **PC/EC**.
- **Sunum (servis deposu, pano): bölünmede A.** Pano birkaç saniye bayat veri gösterebilir; hiç cevap vermemesinden
  iyidir. Bölünme yokken düşük gecikme (servis sorgusu p99 ≤ 200 ms, senaryo kartı) → **PA/EL**.
- Kitte tek düğüm olduğu için "bölünme" = bileşenin tamamen erişilemez olması; Z11'de `docker compose stop kafka`
  ile denenecek (üretici ne yapıyor, olay kayboluyor mu).
