# Kitten yapılan değişiklikler

Yönerge gereği `docker-compose.yml`'de kite göre yapılan her değişiklik burada.
(Proje README'si yazılırken bu bölüm README'ye taşınacak.)

## 1. s3 healthcheck: `localhost` → `s3` (2026-12-01)

- **Ne değişti:** `docker-compose.yml` 61. satır
  `http://localhost:9333/cluster/status` → `http://s3:9333/cluster/status`
- **Neden:** SeaweedFS 4.48 master'ı yalnızca konteyner IP'sinde dinletiyor
  (log: `Start Seaweed Master ... at 172.18.0.3:9333`). Konteyner içinden
  `localhost:9333` isteği `Connection refused` alıyor; s3 `unhealthy` kalıyor ve
  `depends_on: service_healthy` yüzünden s3-kur, spark ve araclar hiç başlamıyordu.
- **Nasıl doğrulandı:** `docker compose exec s3 wget -q -O - http://s3:9333/cluster/status`
  → `{"IsLeader":true,...}`. Değişiklikten sonra bütün kapsayıcılar ayağa kalktı,
  doğrulama çıktısı: `kanit/ortam.txt`.
- **Ortam:** Windows 11, Docker Desktop v4.100.1, WSL 3.0.5.

## 2. uretici.py: toplu pencere için `--bitis` seçeneği (2026-12-05)

- **Ne değişti:** `araclar/uretici.py` → `toplu()` içinde pencere bitişi ve yeni `--bitis YYYY-AA-GG`
  argümanı. Verilmezse kitteki gibi "bugün (UTC)" kullanılır; kit davranışı değişmez.
- **Neden:** kitte bitiş hep `datetime.now()`. 14 günlük pencere çalıştırılan güne göre kayıyor, günlük olay
  sayıları haftanın gününe göre dağıtılıyor ve günlük hata patlamasının saati tarihten türetiliyor
  (`_gun_tohumu`). Sonuç: **aynı grup kodu başka bir gün başka veri üretiyor.** Yönerge (Adım 6, Bölüm 7)
  ve kit README'si "aynı kod aynı veri" diyor; bu yalnızca aynı gün içinde doğru.
  Ölçüm: 2026-12-05'te `--bitis` olmadan üretilen veride fazla kopya 5.925; Adım 6 verisinde (2026-12-04'te
  üretilmiş) 5.961. Raporumuzdaki bütün sayılar 2026-12-04 verisine dayandığı için hocanın README'yle
  sıfırdan çalıştırdığında aynı veriyi alması gerekiyor.
- **Nasıl doğrulandı:** `uretici.py ... --toplu 3000000 --gun 14 --bitis 2026-12-04` 2026-12-05'te çalıştırıldı →
  üretici çıktısı "5.961 tekrar"; `araclar/veri_parmak_izi.py` 8 değerin 8'ini Adım 6 ölçümleriyle birebir
  tuttu (satır, dedup sonrası 2.994.039, eksik 3.005, boş 2.978, kirli 5.983, tarih aralığı, en çok IP).
  Çıktı: `kanit/veri_parmak_izi.txt`.
- **Projedeki üretim komutu (README'ye girecek):**
  `docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --toplu 3000000 --gun 14 --bitis 2026-12-04`
- **Akış kipi etkilenmez** (canlı olaylar her zaman şimdiki zamanla üretilir).

## 3. docker-compose.yml: Spark'a `IP_TUZ` ortam değişkeni (2026-12-06)

- **Ne değişti:** `spark` servisinin `environment` bölümüne `IP_TUZ: ${IP_TUZ:-}` satırı. Docker Compose değeri proje
  kökündeki `.env` dosyasından okuyor. `.env` git'e girmiyor (`.gitignore`); depoda yalnızca örneği var (`.env.ornek`).
- **Neden:** KVKK kararı (rapor/adim3-4.md): toplu iş IP'yi işlenmiş katmana yazmadan önce HMAC-SHA256 ile takma ada
  çeviriyor (`is/kvkk.py`). Tuz depoda olursa takma ad 2.000 IP denenerek geri çevrilebilir. Tuz yoksa iş başlamadan
  duruyor; herkesin bildiği bir yedek değere düşmüyor.
- **Kuruluma etkisi (README'ye girecek):** ilk `docker compose up -d`'den önce
  `cp .env.ornek .env` ve `IP_TUZ`'a uzun, rastgele bir değer. `.env`'yi sonradan değiştirince
  `docker compose up -d spark` (kapsayıcı yeniden oluşur) ve `toplu_is.py`'den başlayarak yeniden çalıştırma gerekir:
  takma adlar tuza bağlı. Başka bir tuzla bütün sayımlar aynı çıkar; yalnızca takma adların kendisi ve onlara bağlı
  hash dağılımları (Adım 7 bölüm oranları, Adım 9 shard payları) değişir.

## Önkoşul notu (Windows)

- WSL güncel olmalı. Docker Desktop "WSL is unresponsive" hatası verirse yönetici
  PowerShell'de `wsl --update` (olmazsa `winget install Microsoft.WSL`), gerekirse yeniden başlat.
