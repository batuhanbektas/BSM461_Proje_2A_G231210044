# Adım 11 — Akış hattı (Z8) · rapor bölüm 8 taslağı

Bütün sayılar `kanit/olcumler.csv` (ham çıktılar: `kanit/adim11_tasarim.csv`, `kanit/adim11_akis.csv`,
`kanit/adim11_kafka_perf.txt`; deneylerin akışı: `kanit/adim11_akis_deneyi.log`).
Makine: Windows 11, Docker Desktop (WSL2), Kafka 4.0.0 tek düğüm, Spark 3.5.3 local + Delta 3.2.1, 20 çekirdek.
İş: `is/akis_iskelet.py` (kitin iskeleti, TODO'lar dolduruldu) · tasarım ölçümü: `is/akis_tasarim_olcum.py`,
`is/kafka_olcum.sh` · deneyler: `is/akis_deneyi.sh` → `is/akis_olcum.py` (2026-12-05).

## Konu tasarımı: `web-loglari`, 4 bölüm, anahtar `ip`
**Bölüm sayısı hızdan:**
- Senaryo kartı: ortalama 300, tepe 600 olay/s; olay 178,9 B → tepede ≈ 105 KiB/s (hesap).
- Tek bölüm bu makinede tüketicide 159.188 olay/s taşıyor (üreticide 333.148; `kafka-*-perf-test`, 600.000 kayıt,
  179 B).
- Gereken bölüm = 600 ÷ 159.188 → **1** (kapasitenin %0,4'ü). Yük 100 katına çıksa da tek bölüm yeterdi.
- Yine de **4 bölüm**: Spark her bölümü ayrı bir görevle okuyor (paralellik). Anahtar `ip` ile 2 ve 4 bölüm
  neredeyse eşit dengede (1,54 ve 1,55, aşağıda); 4, aynı dengede iki kat paralellik veriyor. Bölüm sayısı sonradan
  artırılabilir, ama anahtar → bölüm eşlemesi değişir: aynı IP'nin eski ve yeni olayları farklı bölümlere düşer,
  IP başına sıra o anda bozulur. [Yorum]

**Anahtar:**
- Kitteki üretici anahtarı `ip` yazıyor. Bölümleyici librdkafka'nın varsayılanı (`consistent_random`): CRC32(anahtar)
  mod bölüm sayısı. Java istemcisinin murmur2'si değil (Adım 7'deki notu düzeltir).
- 14 günün IP başına sayımıyla hesap: Adım 3'te gerçek konuda 3 bölümde ölçülen 1,77 ile birebir aynı çıktı → hesap
  doğru.

| Bölüm | 1 | 2 | 3 | **4** | 6 | 8 | 12 |
|---|---|---|---|---|---|---|---|
| Anahtar `ip` — en dolu ÷ ortalama | 1,00 | 1,54 | 1,77 | **1,55** | 3,15 | 2,78 | 3,85 |
| Anahtar `ip\|yol` (karşılaştırma) | 1,00 | 1,01 | 1,11 | 1,11 | 1,11 | 1,15 | 1,30 |

- Çarpıklığın kaynağı tek bir IP: isteklerin %27,83'ü. Tek anahtar tek bölüme gider; bölüm sayısı arttıkça oran
  düzenli değişmiyor (6 bölümde 3,15, 8'de 2,78, 12'de 3,85): sonuç, sıcak IP ile öteki büyük IP'lerin hangi
  bölümlerde çakıştığına bağlı. Alt sınır yine de bölüm sayısıyla yükseliyor: sıcak IP'nin bölümü en az
  0,2783 × bölüm sayısı kat dolu (4'te 1,11, 8'de 2,23, 12'de 3,34; hesap).
- Gerçek konuda (deney wm05, 4 bölüm) ölçülen: bölüm payları %9,3 · %38,6 · %13,4 · %38,7 → en dolu ÷ ortalama
  **1,55** — hesapla tutuyor (wm30, yb ve patlama deneylerinde de 1,55).
- **Karar: `ip` kalıyor**, üretici değiştirilmedi.
  - Saniyede 600 olayda en dolu bölüm ≈ 600 × 1,55 ÷ 4 ≈ 233 olay/s alır (hesap); tek bölümün kapasitesi 159.188.
    Çarpıklık bu hızda darboğaz değil.
  - `ip|yol` dengeli olurdu, ama aynı IP'nin olayları dağılırdı. İleride IP başına bir kural (ör. bir IP'nin
    dakikadaki istek sınırı) yine aynı bölümden, shuffle olmadan okunabilsin. [Yorum]
  - Akış sorularımız (5xx oranı, yol başına p95) IP başına sıra gerektirmiyor.
- **Sıralama garantisi:** yalnızca bölüm içinde → aynı IP'nin olayları Kafka'da sıralı, IP'ler arası ve bölümler arası
  sıra yok. Akış işi sıraya güvenmiyor: pencereler Kafka sırasına göre değil `olay_zamani`'na göre. Geç gelen olay
  watermark içindeyse kendi penceresine eklenir.

**Üretici ayarları** (`uretici.py` varsayılanı): `acks=all` + idempotent.
- Sağladıkları:
  - `acks=all`: lider, bütün eş kopyalar (ISR) yazmadan onay vermez → lider düşerse onaylanmış olay kaybolmaz.
  - İdempotent: üretici yeniden denediğinde (ağ hatası) broker sıra numarasıyla tekrarı atar; bölüm içi sıra korunur.
- Bedel: onay için bekleme (gecikme). Bizde çoğaltma faktörü 1 (tek broker) → `acks=all` fiilen `acks=1`.
- Ölçüm (isteğe bağlı, `kafka-producer-perf-test`, 1 bölüm, 600.000 kayıt, en yüksek hız):

  | Üretici | kayıt/s | gecikme p50 | p99 |
  |---|---|---|---|
  | `acks=all` + idempotent | 333.148 | 304 ms | 505 ms |
  | `acks=1`, idempotent kapalı | 340.136 | 294 ms | 523 ms |

  - Fark %2, ölçüm gürültüsü düzeyinde. Beklenen: tek broker'da ISR yalnızca liderden oluşuyor, `acks=all` ek bir
    kopyayı beklemiyor. Bedel çok düğümlü kümede görünür (en yavaş eş kopyanın yazma süresi kadar). [Yorum]
  - Gecikmeler yüksek çünkü araç en yüksek hızda gönderiyor (kuyrukta bekleme); saniyede 300 olayda anlamlı değil.
- Senaryomuz için doğru seçim: kayıp sınırı %1, maliyeti bu hızda önemsiz. Ama idempotent üretici yalnızca
  **üreticinin kendi yeniden denemesini** ayıklar. Uygulamanın aynı olayı iki kez göndermesini (bizim üreticide %0,2)
  ayıklamaz → onu akış işi ayıklıyor (aşağıda).

## Akış işi
- Sorular (Adım 3-4):
  1. Son 5 dakikada 5xx oranı eşiği aştı mı? Cevap en geç 5 s'de.
  2. Son 5 dakikada en yavaş yol (yol başına p95 `sure_ms`)?

| Sorgu | Pencere | Tetik | Çıktı (Delta, `s3://tablolar/akis/<ad>/`) |
|---|---|---|---|
| `uyari` (soru 1) | 5 dk kayan, 1 dk kayma | 2 s | `uyarilar` — eşiği aşan pencere, ilk aştığı andaki değeriyle |
| `yol` (soru 2) | 5 dk kayan, 1 dk kayma | 5 s | `yol_p95` — pencere × yol: istek, p95 |
| `sayim` (deneyler için) | 1 dk sabit | 5 s | `sayim` — dakika başına istek, durumu dolu, 5xx |

- **Pencere türü:** "son 5 dakika" → kayan pencere. Her dakika son 5 dakikanın sonucu çıkıyor. Sabit 5 dk pencere
  5 dakikada bir cevap verirdi. Oturum penceresi kullanıcı oturumu içindir, burada anlamsız. Sayım için 1 dk sabit
  pencere: her olay tek pencerede, toplamlar doğrudan Kafka ile karşılaştırılabiliyor.
- **Tekrar ayıklama:** üretici olayların %0,2'sini birebir iki kez gönderiyor. Olay kimliği yok, mesajın tamamı
  aynı → `dropDuplicatesWithinWatermark(xxhash64(mesaj))`. Aynı mesaj watermark süresi içinde bir kez sayılıyor.
- **5xx eşiği: %20.** 14 günlük toplu veride aynı pencereyle (5 dk kayan, Türkiye saati) ölçüldü: 20.156 pencere.
  Bir pencere o günün patlama saatiyle kesişiyorsa "patlamada" sayıldı.

  | Eşik | %10 | %12 | %15 | **%20** | %25 |
  |---|---|---|---|---|---|
  | Patlama dışında eşiği aşan pencere (yanlış alarm) | 520 | 111 | 10 | **0** | 0 |
  | Patlaması yakalanan gün | 15 ¹ | 15 ¹ | 14 | **14** | 14 |

  - Medyan pencere %5,83, p90 %8,89. Patlama dışındaki en yüksek pencere %18,62 (her 10 dakikanın ilk dakikasındaki
    küçük patlamalar ve gece az istekli pencereler).
  - %20, yanlış alarm vermeyen en düşük aday eşik. Aşan bir pencerede oran ≥ %20 ve en az 100 durumu dolu istek
    şartı var (gece pencerelerinde 72 isteğe kadar düşüyor → gürültü).
  - Akışta üçüncü şart: pencerenin **en az 4 dakikası geçmiş** olmalı. İlk deney çalıştırmasında bu şart yoktu: yeni
    açılmış pencerede yalnızca ilk dakika vardı ve üreticinin küçük patlaması (her 10 dakikanın ilk dakikası) tam oraya
    düşüyordu → her 10 dakikada bir %22–24'lük yanlış alarm (wm05'te 17, wm30'da 32 uyarı satırı). Toplu analiz yalnızca dolu pencerelere bakmıştı. Şartla
    birlikte wm05, wm30 ve yb deneylerinde (kart oranında, patlama saati dışında) **hiç uyarı çıkmadı**.
  - ¹ %10 ve %12'de patlama saatine komşu pencereler de aşıyor; yakalanan sayısı bu yüzden pencere başlangıcının düştüğü
    15 takvim gününe çıkıyor.
- **Watermark: 10 dakika.**
  - Senaryo kartı: olayların %5'i en fazla 10 dk geç, kayıp sınırı %1. Üretici gecikmeyi 30 s – 10 dk arasında düzgün
    dağıtıyor.
  - %1 sınırı için watermark ≥ 0,05 × (600 − W) ÷ 570 ≤ 0,01 → W ≥ ~8 dk (hesap, yaklaşık). 10 dk ile kartın en geç
    olayı da sayılıyor.
  - **Ödün:** pencerenin *kesin* sonucu 10 dk sonra belli oluyor ve durum belleği 10 dk'lık olayı tutuyor.
  - Uyarı (soru 1) bunu beklemiyor: update kipi, açık pencerenin o ana kadarki değerini her tetikte veriyor; uyarı
    pencere eşiği ilk aştığında çıkıyor. (`yol_p95` ve `sayim` tablolarında pencere geç olaylarla yeniden yazılıyor.)
  - Yani uyarı süresi (5 s) ile kayıp sınırı (%1) çekişmiyor. Bedeli bellek ve sonucun birkaç kez güncellenmesi:
    kesinleşmemiş bir pencerede uyarı, geç olaylarla oran düşerse yanlış çıkmış olabilir. [Yorum]
- **Uyarı gecikmesi** (deney wm05, 303 yığın): yığın bitişi − yığındaki en yeni olayın zamanı
  p50 1,39 s · p95 2,28 s · p99 2,44 s · en büyük 3,08 s → **5 s sınırının altında** (wm30'da en büyük 2,64 s).
  - Tetik 2 s, uyarı yığınının medyanı 1,01 s (p95 1,61 s).
  - Bir olayın en kötü bekleyişi ≈ tetik aralığı + yığın süresi.
  - Uyarı verilirkenki gecikme ayrıca ölçüldü (aşağıda "Soru 1'in sınavı").
- **Ödünün ikinci yüzü:** "en az 4 dakikası geçmiş pencere" şartı yanlış alarmı kesiyor ama patlamayı geç fark
  ettiriyor: patlama başladıktan ≈ 1 dakika sonra (aşağıda ölçüldü). 5 s sınırı olaydan cevaba kadar geçen süre için;
  "son 5 dakikanın oranı" sorusu patlamanın birkaç saniyesiyle zaten eşiği aşamaz. [Yorum]
- **Checkpoint yerel diskte (ölçülmüş karar).** Aynı iş (4 sorgu), 60–90 s'lik denemeler, yığın süresinin medyanı:

  | Checkpoint | Durum bölümü | `uyari` | `sayim` | `yol` |
  |---|---|---|---|---|
  | S3 (SeaweedFS) | 8 | 10,88 s | 12,81 s | 16,52 s |
  | S3 (SeaweedFS) | 4 | 6,52 s | 9,46 s | 9,61 s |
  | **Yerel disk** | **4** | **1,00 s** | 5,45 s | 5,18 s |

  - S3'te durum deposu her yığında her durumlu işlem ve her bölüm için ayrı dosya yazıyor; uyarı yığını tek başına 5 s'yi
    aşıyordu.
  - Bedel: kapsayıcı silinirse checkpoint gider ve iş konuyu baştan okur. MERGE üzerine yazdığı için sonuç yine doğru,
    yalnızca yeniden hesaplanır (Kafka'nın saklama süresi içinde). Gerçek sistemde checkpoint dayanıklı, paylaşımlı bir
    diskte olur. [Yorum]
- **Çıktı:** Delta tabloları. Her mikro-yığın pencere (+ yol) anahtarıyla MERGE ediliyor (bkz. teslim garantisi).
  Konsol yalnızca geliştirme için (`--cikti konsol`).

## Watermark deneyi
Aynı süre (10 dk, saniyede 300 olay), iki geç-veri oranı. Her çalıştırmada iş iki sayım sorgusunu yan yana
çalıştırıyor: watermark 10 dk (kararımız) ve 2 dk (iskeletin varsayılanı). Gerçek, konunun toplu okunmasıyla
hesaplandı. "Sayıma girmeyen" = Kafka'daki farklı olay − tablodaki toplam.

| | wm05 (kart: %5) | wm30 (%30) |
|---|---|---|
| Üreticinin gönderdiği (tekrarsız) | 180.000 | 180.000 |
| Kafka'daki mesaj | 180.384 | 180.375 |
| → tekrar (aynı mesaj iki kez) | 384 (%0,21) | 375 (%0,21) |
| Geç olay (Kafka zamanı − olay zamanı > 25 s) | 8.910 (%4,95) | 54.230 (%30,13) |
| — 2 dk'dan geç | 7.479 | 45.772 |
| — 10 dk'dan geç | 0 | 0 |
| **Watermark 10 dk:** sayılan | **180.000** | **180.000** |
| sayıma girmeyen | **0 (%0)** | **0 (%0)** |
| fazla / eksik sayılan 1 dk pencere | 0 / 0 | 0 / 0 |
| **Watermark 2 dk:** sayılan | 172.857 | 136.389 |
| sayıma girmeyen | **7.143 (%3,97)** | **43.611 (%24,23)** |
| fazla / eksik sayılan 1 dk pencere | 0 / 19 | 0 / 18 |

- **Watermark 10 dk iki oranda da hiç olay kaçırmadı:** üreticinin en geç olayı 10 dk. Geç oranı 6 katına çıksa da
  kayıp değişmedi; değişen yalnızca durumda tutulan olay sayısı.
- **Watermark 2 dk kart oranında bile %1 sınırını aşıyor** (%3,97). Hesapla tutuyor: 1 dk pencere, watermark
  pencerenin bitişini geçince kapanıyor; bir olay ortalama 2 + 0,5 dk'dan geç gelirse kaybolur. Gecikme 30 s – 10 dk
  düzgün → P(gecikme > 2,5 dk) = 450 ÷ 570 = %78,9; × %4,95 geç = **%3,9** (ölçülen %3,97); × %30,13 = **%23,8**
  (ölçülen %24,23). (hesap)
- **Fazla sayılan pencere hiç yok:** tekrarlar ayıklanıyor. Kafka'daki mesaj sayısı üreticinin "gönderilen"inden
  384 / 375 fazla. Üretici olayların %0,2'sini birebir iki kez gönderiyor ve bunları "gönderilen"e saymıyor;
  `dropDuplicatesWithinWatermark(xxhash64(mesaj))` aynı mesajı bir kez sayıyor. Tekrar ayıklanmasaydı tablo toplamı
  gerçeği 384 aşardı.
- Ayıklama da watermark'a bağlı: aynı mesajın ikinci kopyası watermark süresinden sonra gelirse yeniden sayılır.
  Bizim üretici iki kopyayı art arda yazıyor; 10 dk'da bu olmaz. [Yorum]

## Soru 1'in sınavı: büyük 5xx patlaması
Üretici günde bir saat (bugün TR 22:00) 20 dakika boyunca olayların %80'ini 5xx yapıyor. İş TR 21:55:33'te başlatıldı,
üretici 15 dk (270.000 olay).

- **İlk uyarı TR 22:01:00**, patlama başladıktan 60 s sonra: pencere 21:57–22:02, 5xx oranı %22,9 (15.672 / 68.463).
  - 60 s, "en az 4 dakikası geçmiş pencere" şartından: 21:57 penceresi 22:01'de değerlendirmeye giriyor ve içinde
    patlamanın 1 dakikası var (≈ (3 × %6 + %80) ÷ 4 ≈ %25, hesap).
  - Patlamadan önce uyarı yok. Uyarı veren pencereler 21:57'den 22:06'ya kadar (deney bitene dek) her dakika.
- **Ama uyarı sürerken gecikme 5 s'yi aştı:** p50 1,86 s · p95 6,81 s · p99 7,60 s · en büyük 7,90 s (287 yığın).
  - Sebep: her yığın eşiği aşan **bütün** pencereleri `uyarilar` tablosuna yeniden MERGE ediyordu (597 uyarı satırı,
    10 pencere). Uyarı yığını 1 s'den 5–7 s'ye çıktı (p95 5,99 s), tetik aralığını aştı.
  - Düzeltme: her pencere için uyarı **bir kez**, eşiği ilk aştığı yığında basılıp yazılıyor → dakikada en fazla bir
    MERGE. Tabloda pencerenin ilk uyarı anındaki değeri kalıyor.
- **Düzeltmenin sınavı:** büyük patlama günde bir saat; bir sonrakini beklemeden en kötü durum kuruldu: eşik %1 →
  her pencere uyarı veriyor (deney `uyariyuk`, 10 dk, kart oranı).
  - 19 pencere, 19 uyarı satırı (her pencere bir kez; patlama deneyinde 10 pencere için 597 satır).
  - Gecikme (292 yığın): p50 1,27 s · p95 **2,49 s** · p99 5,00 s · en büyük 9,91 s. Uyarı yığınının medyanı 0,91 s.
  - Uyarı veren (MERGE yapan) yığınlar dakikada bir: 2,73 – 5,00 s. Uyarı vermeyenler ≤ 2,6 s.
  - 5 s'yi aşanlar yalnızca işin ilk 2 yığını (9,91 s ve 7,14 s): tablo o anda oluşturuluyor ve iş açılırken birikmiş
    pencereler toplu yazılıyor.
  - Sonuç: 5 s sınırı tutuluyor ama sınırda (MERGE'lü yığında en kötü 5,00 s). "⚠️ UYARI" satırı MERGE'den önce
    basılıyor, yani bildirim bu sürelerden bir miktar erken çıkıyor (ayrıca ölçülmedi). [Yorum]
  - Büyük patlamayla düzeltilmiş sürüm sınanmadı (bir sonraki patlama yarın, başka saatte). [ölçülmedi]

## Yeniden başlatma deneyi (`--cikti s3`)
Asıl konu `web-loglari` (4 bölüm), kart oranı, üretici 8 dk (144.000 olay). İş 4. dakikada SIGINT (Ctrl+C) ile
durduruldu (TR 21:40:14), 39 s sonra aynı komutla başlatıldı (21:40:53). Üretici bu sırada yazmaya devam etti.

- **Durduğu anda checkpoint** (`offsets/` = başlanan yığın, `commits/` = bitmiş yığın):

  | Sorgu | son ofset | son commit | durum |
  |---|---|---|---|
  | `uyari` | 121 | 121 | iki yığın arasında durdu |
  | `yol` | 45 | 44 | yığın 45 yarıda kaldı |
  | `sayim` | 46 | 45 | yığın 46 yarıda kaldı |

  - Yarıda kalan yığın (ofset var, commit yok) yeniden başlayınca aynı ofset aralığıyla baştan işlenir.
- **En kötü an elle kuruldu:** "yığın Delta'ya yazıldı ama commit dosyası yazılmadan çöktü". Ctrl+C bu ana denk
  gelmeyebilir (aralık milisaniyeler), bu yüzden iş dururken bitmiş son yığının commit'i ve ondan sonraki ofsetler
  silindi (`uyari` 121, `yol` 44, `sayim` 45). İş bu yığınları **ikinci kez** işleyip Delta'ya yazdı.
- **Sonuç:**
  - Kafka'da 144.314 mesaj (314 tekrar), farklı 144.000. `sayim` tablosu **144.000** — sayıma girmeyen 0, fazla
    sayılan pencere 0, eksik pencere 0.
  - Delta geçmişinde `sayim yığın 45` etiketli MERGE **iki kez** var; `yol_p95` tablosunda da `yol_p95 yığın 44` iki kez. Aynı yığın iki kez yazıldı, toplam
    değişmedi → MERGE idempotent.
  - `uyari` yığını 121 de yeniden işlendi; eşiği aşan pencere olmadığı için tabloya yazılacak bir şey yoktu (deney
    boyunca `uyarilar` tablosu hiç oluşmadı).
  - Yeniden başladıktan sonraki ilk uyarı yığınında gecikme 45,86 s: yeniden işlenen yığın 121'in en yeni olayı
    durma anından (iş 39 s kapalı + açılış). Sonrası normal: p50 1,28 s, p95 2,13 s, p99 2,44 s.
- Yalnızca checkpoint olsaydı (MERGE yerine `append`): yeniden işlenen yığının satırları ikinci kez eklenirdi →
  o pencereler iki kez sayılırdı. [Yorum]

## Teslim garantisi
**Kafka → Delta: tam bir kez (exactly-once) etkisi**, üç parçayla:

1. **Checkpoint → en az bir kez.** Spark her yığından önce okuyacağı ofset aralığını `offsets/`'a, yığın bitince
   `commits/`'e yazıyor. Çöküşten sonra commit'i olmayan yığın aynı aralıkla yeniden işleniyor → olay kaybolmuyor,
   ama bir yığın iki kez yazılabiliyor (deneyde `sayim` 45).
2. **İdempotent yazma → tekrar zararsız.** Update kipi pencerenin o ana kadarki **tam** değerini veriyor; MERGE
   pencere (+ yol) anahtarıyla üzerine yazıyor. Aynı yığın iki kez yazılınca sonuç aynı (deneyde 144.000 = 144.000).
   Pencere durumu da checkpoint'te, yığınla birlikte geri alınıyor.
3. **Tekrar ayıklama → kaynaktaki tekrar.** İdempotent üretici yalnızca kendi yeniden denemesini ayıklıyor;
   uygulamanın iki kez gönderdiği olayı (%0,2) akış işi ayıklıyor (watermark süresi içinde).

- Sınırlar:
  - Konsol çıktısı ve "⚠️ UYARI" satırı tam bir kez değil, en az bir kez: yeniden işlenen yığın aynı uyarıyı yeniden
    basabilir. Uyarının kaydı (Delta tablosu) tam bir kez. [Yorum]
  - Watermark'tan geç gelen olay sayılmıyor — bu teslim değil, tasarım kararı (kart oranında 0).
  - Checkpoint kapsayıcının diskinde (yukarıda). Kaybolursa iş konuyu baştan okur, MERGE yine doğru sonuç verir.
  - Kafka'nın kendisi tek kopya (çoğaltma faktörü 1): broker diski giderse olay gider (Z11).
