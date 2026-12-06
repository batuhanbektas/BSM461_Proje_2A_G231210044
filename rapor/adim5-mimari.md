# Adım 5 / Adım 15 — Mimari ve garanti tablosu (Z0) · rapor bölüm 3

> Adım 5'te taslak olarak kuruldu (Batuhan), Adım 15'te son hâli: bütün kutular dolu, her bileşenin sürümü yazılı,
> garanti tablosunun her hücresi dolu. Sürümler `docker-compose.yml` imaj etiketlerinden ve kapsayıcıdaki
> kütüphanelerden (Python 3.12.16, confluent-kafka / librdkafka 2.6.1, pymongo 4.10.1).
> ③ sütunundaki "denendi" hücreleri Adım 14'ün deneyleri (`rapor/adim14-kirilma.md`, `kanit/kirilma-deneyi.*`).

## Omurga şeması (bizim sistemimiz)

```
[Olay kaynağı]───▶[Toplama]──────────▶[Günlük/Kuyruk]─────────▶[Akış işleme]──────────────▶[Servis deposu]──▶[Sunum]
 uretici.py        yok (kit: üretici    Kafka 4.0.0 (KRaft)      Spark 3.5.3 Structured     MongoDB 7.0        Elasticsearch 8.15.3
 (kit, Python      doğrudan Kafka'ya    konu web-loglari         Streaming · 5 dk kayan     (bsm461:           + Kibana 8.15.3
 3.12, librdkafka  yazar; gerçekte      4 bölüm, anahtar ip      pencere, watermark 10 dk   saatlik_trafik,    indeks web-loglari
 2.6.1)            web sunucusunda      acks=all + idempotent    tekrar ayıklama · MERGE    bot_grup,          pano web-loglari-pano
 --grup G231210044 log ajanı)                                    → Delta s3://tablolar/akis ip_ozet)
      │                                          │                                               ▲               ▲
      │ --toplu (14 gün, 3 M olay)               │ (Kafka'nın kendi günlüğü, 7 gün)               │               │
      └────────▶[Ham depolama]───────────────────┴──────────▶[Toplu işleme]──────────────────────┴───────────────┘
                 SeaweedFS 4.48 (S3 API)                       Spark 3.5.3 + Delta Lake 3.2.1
                 s3://ham/log/tarih=…/ JSONL (ham IP)          toplu_is.py: temizle → IP takma ad → Parquet zstd
                 s3://ham/boyut/log/ip_bilgisi.csv              s3://islenmis/log/ + Delta s3://tablolar/log (tarih=)
                                                               → soru 3/4 → MongoDB (servis_yukle.py)
                                                               → Elasticsearch (arama_yukle.py, elasticsearch-spark 8.15.3)
```

- Toplama kutusu kitte yok: üretici olayları doğrudan Kafka'ya (akış) ve S3'e (toplu) yazıyor. Gerçek sistemde web
  sunucusundaki bir log ajanı (ör. Fluent Bit) satırları Kafka'ya taşır; ham depolamayı da Kafka'dan okuyan bir S3
  yazıcısı doldurur. [Yorum]
- Akış işinin checkpoint'i kapsayıcının yerel diskinde (`/tmp/akis_checkpoint`, ölçülmüş karar, Adım 11).

## Garanti tablosu

| Ok | ① Kaç kopya? | ② Sıra garantisi var mı? | ③ Ağ bölünürse (bileşen durursa) ne olur? |
|---|---|---|---|
| Kaynak → Kuyruk (uretici → Kafka) | 1 (tek broker, çoğaltma faktörü 1) | Yalnızca bölüm içinde: anahtar `ip` → aynı IP'nin olayları sıralı; bölümler arası sıra yok. Üretici `acks=all` + idempotent: yeniden denemede bölüm içi sıra korunur | **Denendi:** Kafka 120 s durdu → üretici hata vermeden olayları kendi kuyruğunda tuttu, Kafka dönünce teslim etti: kayıp 0 (180.000 = 180.000). Kafka 360 s durdu → librdkafka 300 s'den eski mesajları düşürdü: **sessiz kayıp 23.400 olay (%13,0)**, üreticinin çıktısında kayıp iletisi yok. Üretimde: 3 broker, teslim geri çağrısı, `message.timeout.ms` kesintiye göre |
| Kuyruk → Akış (Kafka → Spark) | Ofsetler checkpoint'te (yerel disk, 1 kopya) | Bölüm içi ofset sırası; pencereler `olay_zamani`'na göre, sıraya güvenmiyor | **Denendi:** Kafka'ya 60 s ulaşamayan akış işi `TimeoutException` ile çöktü; aynı komutla yeniden başlatılınca checkpoint'ten devam etti, sayım eksiksiz. Yeniden başlatma deneyi (Adım 11): yarıda kalan yığın yeniden işlendi, MERGE ile tam bir kez etkisi (144.000 = 144.000) |
| Akış → Delta (`s3://tablolar/akis/…`) | 1 (S3 tek düğüm) | Gerekmiyor: pencere (+ yol) anahtarıyla MERGE, her yığın tek commit | S3 durursa yığın yazılamaz, iş hata verir ya da bekler; yeniden başlatınca commit'i olmayan yığın yeniden yazılır (MERGE idempotent). [Yorum — akış için denenmedi; toplu yazma için denendi, aşağıda] |
| Kaynak → Ham depo (uretici → S3, toplu) | 1 (tek SeaweedFS düğümü, `replication: "000"`) | Gerekmiyor: sıra `olay_zamani` ile sonradan kurulur | Üretici S3'e yazamazsa toplu üretim hata verir; yeniden çalıştırmak aynı veriyi üretir (aynı grup kodu ve `--bitis`). [Yorum — denenmedi] |
| Ham depo → Toplu → Delta (S3 → Spark → `s3://tablolar/log`) | 1 | Delta günlüğünde sürüm sırası (`DESCRIBE HISTORY`) | **Denendi:** 3 M satırlık Delta yazması sürerken S3 120 s durdu → Spark'ın S3 istemcisi yeniden denedi, iş hata vermedi; S3 dönünce yazma tamamlandı, tablo tutarlı bir yeni sürüme geçti (2.994.039 satır). Yazma yarıda kesilince (Ctrl+C, Adım 10) tablo eski sürümde kaldı; çıplak Parquet'te veri kayboldu |
| Toplu → Servis deposu (MongoDB) | 1 (tek mongod) | Gerekmiyor: her yükleme sonucun tamamını `_id` ile upsert ediyor, eskiyi siliyor (idempotent) | **Denendi:** MongoDB durunca IP kartı sorgusu 30 s bekleyip `ServerSelectionTimeoutError` verdi; depo açılınca ilk sorgu 6 ms'de cevap verdi. Yükleme hata verir, yeniden çalıştırmak güvenli |
| Toplu → Sunum (Delta → Elasticsearch → Kibana) | 1 (tek ES düğümü, 1 parça, 0 kopya) | Gerekmiyor: sonuçlar `olay_zamani`'na göre sıralanıyor | **Denendi:** ES durunca A1 araması 15,5 s bekleyip `ConnectionError`, Kibana `degraded` (pano boş); ES açılınca 16 s'de, Kibana 21 s'de hazır, veri yerinde. ES'in verisi Delta'dan türetilmiş: indeks kaybolursa `arama_yukle.py` ile 22 s'de yeniden kurulur |

## Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken

| Sadeleştirme (kitte) | Ne riski var | Üretimde |
|---|---|---|
| Tek Kafka düğümü, çoğaltma faktörü 1 (`*_REPLICATION_FACTOR: 1`) | broker durunca akış işi çöküyor, 5 dk'dan uzun kesintide üretici olay kaybediyor (denendi: %13); disk giderse onaylanmış olay da gider | 3 broker, çoğaltma faktörü 3, `min.insync.replicas=2`, `acks=all` |
| Tek SeaweedFS düğümü (`replication: "000"`) | disk kaybı = 365 günlük ham verinin kaybı | 3 kopya ya da silme kodlaması; ayrıca yedek (çoğaltma ≠ yedek, H03 §8) |
| Spark `local` kip, tek makine | makine durunca toplu ve akış işi durur | küme (YARN/Kubernetes); akış işi otomatik yeniden başlatılan bir servis |
| Akış checkpoint'i kapsayıcının yerel diskinde | kapsayıcı silinirse iş konuyu baştan okur (MERGE sonucu yine doğru) | dayanıklı, paylaşımlı disk (HDFS/kalıcı birim) |
| Tek mongod | depo durunca servis sorgusu 30 s bekleyip hata veriyor (denendi) | 3 üyeli replica set; okuma `primaryPreferred` |
| Tek ES düğümü, 0 kopya, `xpack.security.enabled: false` | düğüm durunca arama ve pano yok (denendi); kimlik doğrulama yok | 3 düğüm, 1 kopya, güvenlik açık (TLS + kullanıcı) |
| Güvenlik kapalı: Kafka PLAINTEXT, S3 tek erişim anahtarı | herkes her konuyu/kovayı okur; ham katmanda IP var | TLS + SASL; kova politikasıyla ham katmana yalnızca toplu işin kimliği |
| IP tuzu `.env` dosyasında | tuz sızarsa takma ad geri çevrilebilir | gizli anahtar yönetimi (ör. Vault, bulut KMS), düzenli tuz değişimi |
| Toplama katmanı yok (üretici doğrudan Kafka'ya) | — (kitte üretici kaynak) | web sunucusunda log ajanı |

## Onay
- [ ] Batuhan
- [ ] Kerem
