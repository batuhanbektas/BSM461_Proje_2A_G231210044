# Adım 14 — Bu sistem nerede kırılır? (Z11) · rapor bölüm 11 taslağı

Bütün sayılar `kanit/olcumler.csv` (ham çıktı: `kanit/kirilma-deneyi.csv`; deneylerin akışı ve hata iletileri:
`kanit/kirilma-deneyi.log`, zamanlar UTC). Deney betiği: `is/kirilma_deneyi.sh` (Adım 11'in akış deney fonksiyonlarını
kullanıyor) → ölçüm `is/akis_olcum.py`, `is/kesme_deneyi.py`, `araclar/kirilma_servis.py` (2026-12-07 TR).
Makine: Windows 11, Docker Desktop (WSL2), Kafka 4.0.0 tek düğüm, Spark 3.5.3 local, 20 çekirdek. Akış deneyleri ayrı
konularda (`web-loglari-<deney>`, 4 bölüm), kart oranında geç veri (%5), watermark 10 dk, Adım 11'deki iş.

## Kırılma noktaları (Z11 tablosu)

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi ne — neye bakınca görürsünüz? | Ne yaparsınız? | Denendi mi |
|---|---|---|---|---|---|
| 1 | Tek Kafka düğümü, kısa kesinti | broker 2 dk durur | akış işi 60 s sonra `TimeoutException` ile çöküyor (iş günlüğü); üretici `Connection refused` yazıyor ama olayları tutuyor; uyarı yığınları 172 s boyunca hiç çalışmıyor | akış işini otomatik yeniden başlatan bir gözetici (checkpoint'ten devam ettiği ölçüldü); Kafka 3 düğüm | **evet** |
| 2 | Tek Kafka düğümü, uzun kesinti → **sessiz kayıp** | broker 5 dk'dan uzun durur | üretici yine "180.000 gönderildi" diyor ama Kafka'da 156.600 farklı olay var: %13 kayıp; üreticinin çıktısında kayıp iletisi yok, akış işi gelmeyeni göremiyor | üreticide teslim geri çağrısı (kaybı say, uyarı ver), `message.timeout.ms` kesinti süresine göre (ya da sınırsız) ve diskte tampon; Kafka 3 düğüm, `min.insync.replicas=2` | **evet** |
| 3 | Yük ortalamanın 10 katına çıkar | 3.000 olay/s (kartın tepesi 600'de sorun yok) | uyarı gecikmesi p99 19,57 s (sınır 5 s), 152 uyarı yığınından 4'ü sınırı aşıyor; `yol` ve `sayim` yığınları en çok 27–30 s (akış işinin ilerleme günlüğü). Kafka ve üretici yetişiyor | ilk tıkanan akış işinin durumlu sorguları: Spark'ı kümeye taşı (çekirdek), uyarıyı ayrı bir işe ayır, `yol` sorgusunun tetiğini seyrekleştir | **evet** |
| 4 | Tek S3 düğümü, toplu yazma sırasında | S3 durur | yazma işi hata vermiyor, bekliyor (S3 istemcisi yeniden deniyor): 120 s kesintide iş sürdü, S3 dönünce bitti; o sürede S3'ü okuyan her şey (Spark okuma, toplu üretim) duruyor | Delta sayesinde tablo yarım kalmıyor (ölçüldü); S3 çok düğümlü; yazma işine zaman aşımı + uyarı | **evet** |
| 5 | Tek mongod | servis deposu durur | IP kartı sorgusu (E1) 30 s bekleyip `ServerSelectionTimeoutError`; pano/IP kartı boş | 3 üyeli replica set, `primaryPreferred` okuma; istemci zaman aşımını 30 s'den sınır (200 ms) düzeyine indirip hata sayfası | **evet** |
| 6 | Tek Elasticsearch düğümü | ES durur | arama 15,5 s bekleyip `ConnectionError`; Kibana `degraded`, pano boş. ES açılınca 16 s'de hazır, Kibana 21 s'de; veri yerinde (5.802 = 5.802) | 3 düğüm, 1 kopya; indeks Delta'dan 22 s'de yeniden kurulabiliyor | **evet** |
| 7 | Sıcak IP (%27,83) | tek IP trafiğin dörtte biri | Kafka'da en dolu bölüm ortalamanın 1,55 katı; Spark sort-merge join'de bir görev 3,06 kat kayıt (Adım 7); MongoDB'de hashed shard'da bir shard isteklerin %39,8'i (hesap) | broadcast join (ölçüldü: 1,08 → 0,61 s), gerekirse tuzlama; "hash kullandım, yük dağılır" tuzağı (H03 §8): hash anahtarları dağıtır, satırları değil | Adım 7–9'da ölçüldü |
| 8 | Geç veri watermark'tan geç | olayların %5'i 10 dk'ya kadar geç; watermark kısa seçilirse | 2 dk watermark'ta kart oranında %3,97, %30 geç veride %24,23 olay sayıma girmiyor (Adım 11) | watermark 10 dk (ölçüldü: iki oranda da kayıp 0); bedeli durum belleği | Adım 11'de ölçüldü |
| 9 | Checkpoint kapsayıcının yerel diskinde | kapsayıcı silinir (`down -v`) | iş konuyu baştan okur; Kafka'nın saklama süresi (7 gün) dışındaki olaylar artık yok | dayanıklı paylaşımlı disk; S3'te checkpoint 5 s sınırını aşıyordu (ölçüldü, Adım 11) | hayır [Yorum] |
| 10 | IP tuzu sızar | `.env` paylaşılır | takma adlar 2.000 IP denenerek geri çevrilir | tuz gizli anahtar yönetiminde; sızınca yeni tuz, ham katmandan yeniden üretim | hayır [Yorum] |

## Deney 1–2: Kafka durur (üretici + akış işi çalışırken)

Akış işi açık, üretici 10 dk boyunca saniyede 300 olay; 150. saniyede `docker compose stop kafka`, N saniye sonra
`docker compose start kafka`. İş çökerse aynı komutla yeniden başlatıldı (bir operatörün yapacağı gibi).

**Tablo 11.1 — Kafka kesintisi**

| | Kesinti 120 s (`kafkadur120`) | Kesinti 360 s (`kafkadur360`) |
|---|---|---|
| Kafka kapalı (stop → istemci kabul) | 21:23:25 → 21:25:47 | 21:34:58 → 21:41:18 |
| Üretici "gönderilen" (kendi sayımı) | 180.000 | 180.000 |
| Kafka'daki farklı olay | **180.000** | **156.600** |
| **Kayıp** (gönderilen − Kafka'daki) | **0** | **23.400 (%13,0)** |
| Üreticinin hata satırları (librdkafka) | 8 (`Disconnected`, `Connection refused`) | 15 (aynıları + `Coordinator load in progress`) |
| Akış işi | 61 s sonra çöktü: `TimeoutException: Timeout of 60000ms expired before the position for partition … could be determined` | çöktü: `TimeoutException: Timed out waiting for a node assignment. Call: describeTopics` |
| Yeniden başlatınca sayım (Kafka'daki ↔ tablo) | 180.000 = 180.000 | 156.600 = 156.600 |
| Fazla / eksik sayılan pencere | 0 / 0 | 0 / 0 |
| Uyarı yığınları arasındaki en uzun boşluk | 172 s | 409 s |
| Uyarı gecikmesi p95 / en büyük | 2,34 s / 10,73 s | 2,39 s / 4,89 s |

- **Ne gördük:**
  - Kısa kesintide **hiç olay kaybolmadı**: üretici (librdkafka) mesajları kendi belleğinde tuttu ve Kafka dönünce
    gönderdi. Akış işi ise kesintiyi atlatamıyor: Kafka 60 s yanıt vermeyince iş kapanıyor.
  - Yeniden başlatılan iş checkpoint'teki ofsetten devam etti; sayım Kafka'daki gerçekle birebir aynı, iki kez sayılan
    pencere yok → Adım 11'deki teslim garantisi bir çöküşte de tuttu.
  - Uzun kesintide **sessiz kayıp**: librdkafka bir mesajı en çok `message.timeout.ms` (varsayılan 300.000 ms) tutup
    sonra düşürüyor. Kitteki üretici teslim geri çağrısı kullanmadığı için düşen mesajları sayamıyor; "gönderilen"
    `produce()` çağrılarının sayısı. Hesap: Kafka 380 s kapalı kaldı; ilk ≈ 80 s'de üretilen mesajlar dönüşte 300 s'yi
    geçmişti → 80 s × 300 olay/s ≈ 24.000 (ölçülen 23.400). Kayıp sınırı %1, ölçülen %13.
  - Akış işinin sonucu "doğru" görünüyor (Kafka'daki her olay sayıldı); kayıp ondan önce, üreticide oldu. Akış
    tablosuna bakan kimse fark etmez.
- **Neye bakınca gördük:** iş günlüğündeki `TimeoutException`; akış işinin ilerleme günlüğünde yığınlar arası boşluk
  (`akis_*_uyari_en_uzun_bosluk`); kayıp yalnızca üreticinin kendi sayımı Kafka'daki gerçekle karşılaştırılınca
  (`akis_olcum.py`).
- **Gerçek sistemde ne yapardık:** (1) Kafka 3 düğüm, çoğaltma faktörü 3, `min.insync.replicas=2` — bir düğümün
  ölmesi kesinti olmaz. (2) Üreticide teslim geri çağrısı: düşen mesajı say, uyarı ver, diske yaz; `message.timeout.ms`
  beklenen en uzun kesintiye göre. (3) Akış işini bir gözetici (ör. Kubernetes, systemd) yeniden başlatsın; Spark'ın
  Kafka zaman aşımı kesintiye göre ayarlansın. (4) "Gönderilen ↔ Kafka'daki" karşılaştırması sürekli izlensin.

## Deney 3: yük tepeye ve ötesine çıkıyor

Aynı iş, üretici 5 dk boyunca saniyede 600 olay (kartın tepe yükü, ortalamanın 2 katı) ve 3.000 olay (10 katı).

**Tablo 11.2 — Yük deneyi**

| | 300 olay/s (Adım 11, wm05) | 600 olay/s (`tepe600`) | 3.000 olay/s (`tepe3000`) |
|---|---|---|---|
| Gönderilen = sayılan | 180.000 = 180.000 | 180.000 = 180.000 | 900.000 = 900.000 |
| Uyarı gecikmesi p50 / p95 / p99 | 1,39 / 2,28 / 2,44 s | 1,31 / 2,29 / 2,60 s | 1,51 / 3,37 / **19,57 s** |
| 5 s'yi aşan uyarı yığını | 0 | 0 / 153 | **4 / 152** |
| `yol` yığını medyan / en uzun (tetik 5 s) | — | 5,79 / 8,80 s | 7,14 / **27,32 s** |
| `sayim` yığını medyan / en uzun | — | 5,74 / 7,45 s | 6,57 / **29,88 s** |
| Kafka en dolu bölüm ÷ ortalama | 1,55 | 1,55 | 1,55 |

- **Kartın tepesi (600 olay/s) sorunsuz:** gecikme ortalamadakiyle aynı, hiçbir uyarı yığını 5 s'yi aşmıyor → tepeye
  göre planlanan kapasite tutuyor.
- **10 katında kırılıyor:** medyan ve p95 sınırın altında, ama p99 19,57 s. Sınırı aşan 4 yığının biri işin ilk yığını
  (açılış), üçü deneyin sonunda art arda (en uzunu 19,8 s). Aynı sırada `yol` ve `sayim` yığınları 27–30 s sürdü: tek
  makinede üç sorgu aynı çekirdekleri paylaşıyor, durumlu sorgular (5 dk kayan pencere × yol başına p95) geri kalınca
  uyarı yığınını da bekletiyor. [Yorum — yığınlar arası kaynak paylaşımı ayrıca ölçülmedi]
- **İlk tıkanan bileşen akış işi**, Kafka değil: en dolu bölüm 3.000 × 1,55 ÷ 4 ≈ 1.160 olay/s alıyor, tek bölümün
  ölçülen kapasitesi 159.188 (hesap). Üretici 300 s'lik gönderimi 324 s'de bitirdi (bu hızda kendisi de %8 geride).
- **Gerçek sistemde:** Spark kümede (daha çok çekirdek ve bellek), uyarı sorgusu ayrı bir işte (en kritik soru diğer
  sorgularla kaynak paylaşmasın), `yol` sorgusunun tetiği 30–60 s (soru 5 s'lik cevap istemiyor) [Yorum].

## Deney 4: S3 durur (toplu yazma sürerken)

3 M satırlık Delta overwrite (`is/kesme_deneyi.py`, hedef `s3://tablolar/log_kesme`), yazma aşamasında ilk görev
dosyasını bitirince `docker compose stop s3`; 120 s sonra `start`.

- **Ne gördük:** yazma işi hata vermedi, bekledi. S3 dönünce 25 s içinde bitti (çıkış kodu 0). Tablo tutarlı bir yeni
  sürüme geçti (sürüm 1, 2.994.039 satır, 14 gün, yetim dosya 0). Tam yazma normalde 15,6 s.
- **Neye bakınca:** S3 kapalıyken işin günlüğünde hata yok (yalnızca bekleme); S3'ün durduğu andan (21:17:35) işin
  bitişine (21:20:05) 150 s — aynı yazmanın tamamı normalde 15,6 s.
- **Ne demek:** Spark'ın S3 istemcisi (S3A) bağlantı hatasını yeniden deniyor; 2 dakikalık kesinti işi düşürmüyor.
  Daha uzun bir kesintide yeniden deneme hakkı biter ve iş hata verir — o durumda Delta tabloyu eski sürümde bırakır
  (Adım 10'daki kesme deneyi). [Yorum — uzun S3 kesintisi denenmedi]
- **Gerçek sistemde:** S3 çok düğümlü; yazma işine üst süre ve uyarı ("normalde 16 s süren iş 2 dk'dır bitmedi").

## Deney 5: servis deposu durur

`araclar/kirilma_servis.py`: E1 sorgusu (bir IP'nin özeti), istemci servis betiğiyle aynı (pymongo varsayılanları).

| | Önce | MongoDB kapalı | Yeniden açıldıktan 5 s sonra |
|---|---|---|---|
| Sonuç | belge geldi | `ServerSelectionTimeoutError` | belge geldi |
| Süre | 9,0 ms (bağlantı dahil) | **30.049,8 ms** | 5,9 ms |

- Sorgu hemen hata vermiyor, 30 s bekliyor (pymongo'nun sunucu seçme zaman aşımı). Sınır 200 ms olan bir panoda bu,
  sayfanın yarım dakika donması demek.
- **Gerçek sistemde:** 3 üyeli replica set (birincil ölünce yenisi seçilir); istemcide `serverSelectionTimeoutMS`
  sınır düzeyinde, kullanıcıya "veri geçici olarak yok" cevabı.

## Deney 6: Elasticsearch durur

`araclar/kirilma_arama.py`: Adım 12'nin A1 araması (elasticsearch-py varsayılanları) ve Kibana'nın durum API'si
(`/api/status`). Üç kez çalıştırıldı; ilk ikisinde sorgu A1'den farklıydı ya da Kibana önceki denemeden toparlanmamıştı
(`kanit/kirilma-deneyi.log`), tabloda üçüncüsü.

| | Önce | ES kapalı | ES yeniden açıldıktan sonra |
|---|---|---|---|
| A1 araması | 5.802 eşleşme, 25,5 ms | **`ConnectionError`, 15.517,7 ms** | 5.802 eşleşme, 70,3 ms |
| Kibana | available | **degraded** (pano boş) | available |
| Hazır olma | | | ES 16 s, Kibana 21 s (start'tan) |

- Arama hemen hata vermiyor, istemci yeniden denerken 15,5 s bekliyor. Veri kaybı yok: indeks ES'in biriminde duruyor.
- Kibana kendisi çalışmaya devam ediyor ama ES'siz bir şey gösteremiyor.
- **Gerçek sistemde:** 3 düğüm, 1 kopya (bir düğüm ölünce arama sürer); istemci zaman aşımı kısa; indeks kaybolursa
  Delta'dan 22 s'de yeniden kuruluyor (Adım 12) — ES türetilmiş bir depo, asıl kaynak Delta.
