# BSM461 Dönem Projesi — Web sunucu log analizi ve pano (Şablon 1)

Grup **G231210044** · Şube 2A · BSM 461 Büyük Veriye Giriş, 2026-2027 Güz.
Rapor: `rapor/rapor.md` (PDF: `bash rapor/pdf_yap.sh`) · bütün ölçümler: `kanit/olcumler.csv`.

Hat: üretici → Kafka (`web-loglari`, 4 bölüm) → Spark Structured Streaming (5 dk kayan pencere, watermark 10 dk,
MERGE → Delta) · ham JSON (S3) → Spark toplu iş (temizleme, IP takma adı, broadcast join) → Parquet + Delta →
MongoDB (servis deposu) ve Elasticsearch + Kibana (arama, pano). Başlangıç kiti:
https://github.com/sumeyyekaynak/bsm461-proje-kit — kitte yapılan değişiklikler `KITTEN_DEGISIKLIKLER.md`'de.

Bütün komutlar deponun kökünde (docker-compose.yml'nin yanında) çalıştırılır. `.sh` betikleri Git Bash ya da WSL
ister; PowerShell'de yalnızca `docker compose …` satırlarını çalıştırın. **Git Bash'te** önce
`export MSYS_NO_PATHCONV=1` yazın: yoksa Git Bash `/kit/…` ve `^/bsm461-…` gibi argümanları Windows yoluna çevirir
(ör. `dogrula.sh` çalışan kapsayıcıyı "çalışmıyor" sanar). Projenin betikleri bu ayarı kendileri yapıyor.

---

## 1. Gereksinimler

| | En az | Önerilen |
|---|---|---|
| Bellek (RAM) | 8 GB (yalnızca çekirdek) | 16 GB |
| Docker'a ayrılan bellek | 5 GB | 7 GB (Elasticsearch, Kibana ve MongoDB ile) |
| Boş disk | 10 GB | 20 GB |
| Yazılım | Docker Desktop (Windows/macOS) ya da Docker Engine + Compose (Linux) · Git Bash ya da WSL (`.sh` betikleri) | — |
| İsteğe bağlı | Python 3 + `matplotlib` (grafikler), `pandoc` + Chrome + `pypdf` (rapor PDF'i) | — |

Windows'ta (WSL 2) Docker'ın belleği `%UserProfile%\.wslconfig` dosyasıyla ayarlanır (`[wsl2]` altına `memory=7GB`,
sonra `wsl --shutdown`).

---

## 2. Kurulum

```bash
# 1) IP takma adının tuzu (KVKK) — .env git'e girmez. IP_TUZ'a kendi uzun, rastgele değerinizi yazın:
cp .env.ornek .env                     # PowerShell: Copy-Item .env.ornek .env
python -c "import secrets; print(secrets.token_hex(32))"    # örnek değer üretir → .env içindeki IP_TUZ= satırına

# 2) Bütün servisleri başlatın (ilk seferde imajlar indirilir: 5–15 dk)
docker compose --profile arama --profile pano --profile servis up -d
docker compose ps                      # kafka, s3, elasticsearch "healthy" olmalı

# 3) Doğrulayın (Spark tarafı ilk seferde kütüphane indirir: 3–7 dk)
./dogrula.sh --tam                     # Git Bash'te: MSYS_NO_PATHCONV=1 ./dogrula.sh --tam
#   PowerShell'de: docker compose exec araclar python araclar/dogrula.py
#                  docker compose exec spark spark-submit is/dogrula_spark.py
```

Beklenen çıktı `kanit/ortam.png` / `kanit/ortam.txt`'deki gibi (✅ satırları; açılmamış servis için ➖ normal).

> Tuz yoksa ya da `.env.ornek`'teki yer tutucu duruyorsa toplu iş başlamadan durur. `.env`'yi sonradan değiştirirseniz
> `docker compose up -d spark` ile Spark kapsayıcısını yeniden oluşturun ve toplu işten başlayarak yeniden çalıştırın.
> Başka bir tuzla bütün sayımlar aynı çıkar; yalnızca takma adlara bağlı hash dağılımları (Adım 7 bölüm oranları,
> Adım 9 shard payları) değişir.

---

## 3. Hattı sıfırdan çalıştırmak

Sıra önemlidir: toplu iş Delta tablosunu ve servis/arama katmanlarının girdisini üretir.

```bash
# 3.1 Senaryo kartı ve toplu veri (aynı grup kodu + --bitis → her seferinde aynı veri, ≈35 s)
docker compose exec araclar python araclar/senaryo.py --grup G231210044 --sablon log
docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --toplu 3000000 --gun 14 --bitis 2026-12-04
docker compose exec araclar python araclar/veri_parmak_izi.py        # verinin raporla aynı olduğunu denetler

# 3.2 Toplu hat (Adım 8): temizle → IP takma adı → Parquet + Delta → soru 3 ve 4 → analiz/sonuc/*.csv
docker compose exec spark spark-submit is/toplu_is.py --sablon log

# 3.3 Servis deposu (Adım 9): toplu işin sonuçları → MongoDB
docker compose exec araclar python araclar/servis_yukle.py

# 3.4 Arama ve pano (Adım 12): Delta → Elasticsearch, sonra Kibana panosu
docker compose exec spark spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3 is/arama_yukle.py
docker compose exec araclar python araclar/pano_kur.py
#   pano: http://localhost:5601/app/dashboards#/view/web-loglari-pano

# 3.5 Akış hattı (Adım 11) — konu 4 bölüm, iki ayrı terminal
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic web-loglari --if-exists
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic web-loglari --partitions 4
docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --hiz 300      # terminal 1
docker compose exec spark spark-submit is/akis_iskelet.py --sablon log --cikti s3                  # terminal 2
#   "⚠️ UYARI" satırları: 5xx oranı %20'yi aşan 5 dk pencere · Delta tabloları: s3://tablolar/akis/<ad>/
#   konsolda görmek için --cikti vermeyin (konsol kipi) · işi Ctrl+C ile durdurun

# 3.6 Grafikler (bilgisayarda, Python + matplotlib) — akış grafiği için önce is/bulgu_olcum.py (§4)
python analiz/grafikler.py
```

Adresler: Kafka `localhost:9092` · S3 `http://localhost:8333` (anahtar `bsm461` / `bsm461-gizli`) · Spark UI
`http://localhost:4040` (iş çalışırken) · Elasticsearch `http://localhost:9200` · Kibana `http://localhost:5601` ·
MongoDB `mongodb://localhost:27017`.

---

## 4. Ölçümleri ve deneyleri yeniden üretmek

Her betik sonucunu `kanit/<adim>_*.csv` dosyasına yazar (sütunlar `olcumler.csv` ile aynı: ad, değer, birim, nasıl
ölçüldü). Rapordaki sayılar bu dosyalardan `kanit/olcumler.csv`'ye taşındı. Süreler makineye göre değişir; sayımlar
(satır, kayıp, eşleşme) aynı çıkmalıdır. Betiklerin başındaki açıklama ne ölçtüklerini ve önkoşullarını yazar.

| Adım | Ne | Komut |
|---|---|---|
| 3 | Dört kusur (akış örneği) | `docker compose exec araclar python araclar/kusur_bul.py` |
| 6 | Biçim, kodek, kirli sayım · dosya düzeni | `docker compose exec spark spark-submit is/bicim_olcum.py` → `… is/duzen_olcum.py` |
| 7 | Bölüm anahtarları, sıcak nokta, tekrar | `docker compose exec spark spark-submit is/bolum_olcum.py` |
| 8 | Broadcast ↔ sort-merge | `docker compose exec spark spark-submit is/performans_olcum.py` |
| 8 | Spark UI görüntüsü | `docker compose exec spark spark-submit is/toplu_is.py --sablon log --ui-bekle 600` → `http://localhost:4040` |
| 9 | Erişim desenleri, gömme ↔ referans | `docker compose exec araclar python araclar/servis_olcum.py` |
| 10 | İkinci yazma, zaman yolculuğu, RESTORE | `docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --toplu 200000 --gun 1 --bitis 2026-12-05 --ekle` (`--ekle` şart) → `docker compose exec spark spark-submit is/delta_deney.py` |
| 10 | Yazmayı yarıda kesme (Delta ↔ Parquet) | `docker compose exec spark bash is/kesme_deneyi.sh` |
| 11 | Kafka bölüm/anahtar hesabı, 5xx eşiği | `docker compose exec spark spark-submit is/akis_tasarim_olcum.py` · Kafka hızı: `bash is/kafka_olcum.sh` |
| 11 | Watermark, yeniden başlatma, patlama deneyleri | `bash is/akis_deneyi.sh wm05` (ya da `wm30`, `yb`, `patlama`, `uyariyuk`; her biri 10–15 dk) |
| 12 | Analizörler, arama ve toplama sorguları | `docker compose exec araclar python araclar/arama_olcum.py` · pano görüntüsü: `bash is/pano_goruntu.sh` |
| 13 | Kirli veri alan alan, akış grafiğinin verisi | `docker compose exec spark spark-submit is/bulgu_olcum.py` → `python analiz/grafikler.py` |
| 14 | Kırılma deneyleri | `bash is/kirilma_deneyi.sh kafka 120` (ya da `kafka 360`, `tepe 600`, `tepe 3000`, `s3`, `mongo`, `es`) |
| 16 | Rapor PDF'i | `bash rapor/pdf_yap.sh` |

Notlar:
- Adım 10'un yeni günü `delta_deney.py` tarafından `s3://ham/log_yeni_gun/` altına taşınır, tablo sonunda RESTORE ile
  14 güne döner; öteki adımların girdisi değişmez.
- Akış ve kırılma deneyleri ayrı konular kullanır (`web-loglari-<deney>`) ve çalışan başka bir akış işi ya da üretici
  varsa başlamaz. Kırılma deneyleri Kafka, S3, MongoDB ya da Elasticsearch kapsayıcısını bir süre durdurup yeniden başlatır.
- Uzun deneylerde bilgisayar uyursa süre ölçümleri geçersiz olur (betik bunu "GEÇERSİZ" diye yazar).

---

## 5. Kitten farklar (ayrıntı: `KITTEN_DEGISIKLIKLER.md`)

| Ne | Neden |
|---|---|
| `docker-compose.yml`: s3 sağlık denetimi `localhost` → `s3` | kapsayıcı içinde `localhost` çözülmüyordu (§1) |
| `docker-compose.yml`: Spark'a `IP_TUZ` (`.env`'den) | KVKK: IP takma adının tuzu depoda değil (§3) |
| `araclar/uretici.py`: `--bitis` seçeneği | toplu pencere çalıştırılan güne göre kaymasın, aynı grup kodu her gün aynı veriyi üretsin (§2). Yönergedeki `uretici/` klasörü yerine kitin dosyası yerinde değiştirildi; değişiklik yalnızca bu seçenek |
| `is/toplu_is.py`, `is/akis_iskelet.py` | iskeletlerin TODO'ları dolduruldu (kararlar dosyalarda `# KARAR (Adım N, Zx)` yorumlarıyla) |

---

## 6. Depo düzeni

```
README.md · docker-compose.yml · .env.ornek · KITTEN_DEGISIKLIKLER.md · spark-defaults.conf · log4j2.properties · dogrula.sh
is/        Spark işleri: toplu_is.py, akis_iskelet.py, arama_yukle.py, kvkk.py (IP takma adı), *_olcum.py, *_deney*.{py,sh}
araclar/   Python araçları: uretici.py, senaryo.py, servis_yukle.py, pano_kur.py, *_olcum.py, kirilma_*.py
analiz/    grafikler.py · sonuc/ (toplu işin küçültülmüş sonucu) · grafik/ (şekiller)
pano/      Kibana kayıtlı nesneleri (web-loglari.ndjson, pano_kur.py yazar)
rapor/     rapor.md (rapor) · adimN-*.md (adım taslakları, ayrıntılı tablolar) · pdf_yap.sh
kanit/     olcumler.csv · senaryo.txt · ortam.png/.txt · spark-ui-*.png · explain-*.txt · kibana-pano.png
           kirilma-deneyi.{log,csv} · adimN_*.csv (betiklerin ham çıktıları)
```

---

## 7. Durdurmak ve temizlemek

```bash
docker compose --profile arama --profile pano --profile servis stop       # durdur, "start" ile devam
docker compose --profile arama --profile pano --profile servis down       # kapsayıcıları kaldır — VERİ DURUR
docker compose --profile arama --profile pano --profile servis down -v    # kapsayıcıları ve BÜTÜN VERİYİ sil (geri alınamaz)
```

---

## 8. Sık karşılaşılan sorunlar

| Belirti | Neden | Çözüm |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop kapalı | Docker Desktop'ı açın, "running" olana kadar bekleyin |
| `port is already allocated` (9092, 8333, 9200, 5601, 4040, 27017) | başka bir program o portu kullanıyor | o programı kapatın ya da `docker-compose.yml`'deki port satırının **sol** tarafını değiştirin |
| `IP_TUZ yok: proje kökünde .env dosyası oluşturun` | `.env` yok ya da yer tutucu duruyor | §2'nin 1. adımı, sonra `docker compose up -d spark` |
| Kafka ya da Elasticsearch hemen kapanıyor, günlükte `SIGILL` | Apple M4'te Docker içindeki Java'nın bilinen sorunu | `docker-compose.yml`'deki `-XX:UseSVE=0` satırlarını silmeyin |
| Elasticsearch `exited (137)` | Docker'a ayrılan bellek yetmiyor | Docker'ın belleğini 7 GB'a çıkarın |
| Git Bash'te `dogrula.sh` "bsm461-kafka çalışmıyor" diyor ama `docker compose ps` çalışıyor gösteriyor | Git Bash `^/bsm461-kafka$` desenini yola çeviriyor | `MSYS_NO_PATHCONV=1 ./dogrula.sh --tam` |
| `dogrula.sh: /bin/bash^M: bad interpreter` | dosya Windows satır sonlarıyla kaydedilmiş | LF ile kaydedin ya da PowerShell komutlarını kullanın (§2) |
| Spark ilk çalıştırmada uzun bekliyor | kütüphaneler indiriliyor (~300 MB; arama_yukle.py'de ES bağlayıcısı da) | bir kez olur |
| Toplu işteki sayılar rapordakinden farklı | veri `--bitis 2026-12-04` olmadan üretilmiş | §3.1'deki komutu aynen kullanın, `veri_parmak_izi.py` ile denetleyin |
| Akış işi hiçbir şey yazmıyor | üretici çalışmıyor ya da konu adı farklı | iki terminalde de `--sablon log`; konu `web-loglari` |
| Akış işini Ctrl+C ile durdurunca `Py4JError` / `Traceback` satırları | Python sürücüsü kapanırken Spark'la bağlantıyı kesiyor | zararsız; sonuç Delta tablolarında, checkpoint'ten devam eder |
| Kafka durunca akış işi kapanıyor | tek Kafka düğümü (bilinen kırılma, rapor §11) | Kafka açılınca işi aynı komutla yeniden başlatın: checkpoint'ten devam eder |

---

## 9. Bilinçli sadeleştirmeler (rapor §3, Tablo 3.2)

Kit tek bilgisayarda çalışmak için sadeleştirildi: Kafka tek düğüm ve tek kopya, S3 tek düğüm, Spark `local[*]`,
akış checkpoint'i kapsayıcının diskinde, MongoDB tek mongod, Elasticsearch tek düğüm ve kopyasız, güvenlik kapalı
(şifre ve TLS yok — internete açık bir makinede böyle çalıştırmayın). Her birinin riski ve üretimdeki karşılığı
raporun 3. bölümünde; denenenlerin sonuçları 11. bölümde.
