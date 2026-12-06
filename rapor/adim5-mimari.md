# Adım 5 — Mimari taslağı (Z0) · rapor bölüm 3'ün taslağı

> Taslak. "?" olan kutular ve hücreler ilgili adımda dolacak, son hâli Adım 15'te.
> Sürümler `docker-compose.yml` imaj etiketlerinden.

## Omurga şeması (bizim sistemimiz)

```
[Olay kaynağı]────▶[Toplama]──────▶[Günlük/Kuyruk]──────▶[Akış işleme]──────────▶[Servis deposu]──▶[Sunum]
 uretici.py          (yok: üretici    Kafka 4.0.0 (KRaft)    Spark 3.5.3              ? (Adım 9;        Elasticsearch 8.15.3
 --sablon log        doğrudan          konu: web-loglari      Structured Streaming     aday: MongoDB      + Kibana 8.15.3
 grup G231210044     Kafka'ya yazar)   anahtar: ip (Adım 11'de watermark: ? (Adım 11)  7.0)               (Adım 12, Z9 zorunlu)
                                       yeniden karar)
      │                                        │                                         ▲
      │ --toplu (14 gün, 3 M olay)             │                                         │
      └──────────────▶[Ham depolama]───────────┴────────▶[Toplu işleme]──────────────────┘
                       SeaweedFS 4.48 (S3 API)            Spark 3.5.3 + Delta Lake 3.2.1
                       s3://ham/log/tarih=…/  JSONL       s3://islenmis/log/ Parquet (tarih=…)
                       s3://ham/boyut/log/ip_bilgisi.csv  s3://tablolar/log  Delta
```

Kit sadeleştirmesi (Adım 15'te tabloya girecek): tek Kafka düğümü, tek SeaweedFS düğümü,
Spark `local` kip, tek makine. Gerçek sistemde Toplama kutusunda bir log toplayıcı
(ör. web sunucusundaki ajan) ve Kuyruk → Ham depolama okunda bir S3 yazıcı olurdu;
kitte ham veriyi üretici doğrudan S3'e yazıyor.

## Garanti tablosu (taslak)

| Ok | ① Kaç kopya? | ② Sıra garantisi var mı? | ③ Ağ bölünürse ne olur? |
|---|---|---|---|
| Kaynak → Kuyruk (uretici → Kafka) | 1 (tek broker; çoğaltma faktörü 1, kit sadeleştirmesi) | Yalnızca bölüm içinde. Anahtar = ip → aynı IP'nin olayları sıralı, bölümler arası sıra yok. Üretici acks=all + idempotent (uretici.py varsayılanı) | ? — Z11 deneyi: `docker compose stop kafka` sırasında üretici ne yapıyor, kayıp var mı |
| Kuyruk → Akış (Kafka → Spark) | — (checkpoint yerel diskte) | Bölüm içi ofset sırası; pencere olay zamanına göre, sıraya güvenmiyor | İş durup yeniden başlayınca checkpoint'teki ofsetten devam ediyor, yarıda kalan yığın yeniden işleniyor → en az bir kez + idempotent MERGE = tam bir kez etkisi (Adım 11 deneyi: iş durduruldu, commit silindi, sayım 144.000 = 144.000) · Kafka'ya ulaşamazsa: ? — Z11 deneyi |
| Kaynak → Ham depo (uretici → S3) | 1 (tek SeaweedFS düğümü) | Gerekmiyor; sıra olay_zamani ile sonradan kurulur | ? — Z11 deneyi: `docker compose stop s3` |
| Ham depo → Toplu (S3 → Spark) | 1 | Gerekmiyor (toplu iş tüm günü okur) | Spark görevi S3'e ulaşamazsa iş hata verir · ? (ölçülecek) |
| Toplu → Tablo (Spark → Delta) | 1 | Delta günlüğünde sürüm sırası (DESCRIBE HISTORY) | Yazma yarıda kalırsa (Adım 10, Ctrl+C deneyi) tablo eski sürümde kalır: yazılan dosyalar `_delta_log`'a girmez, okuyucu görmez · ağ bölünmesi ayrıca denenmedi (Z11) |
| Toplu/Akış → Servis deposu (MongoDB 7.0, Adım 9) | 1 (tek mongod, kit sadeleştirmesi; gerçekte 3 üyeli replica set) | Gerekmiyor: her yükleme sonucun tamamını `_id` ile upsert ediyor (idempotent) | Yükleme hata verir, yeniden çalıştırmak güvenli · ? — Z11 deneyi |
| Servis/Toplu → Sunum (ES + Kibana) | 1 (tek ES düğümü, 1 parça, 0 kopya — Adım 12) | Gerekmiyor; sonuçlar `olay_zamani`'na göre sıralanır | ES'in verisi Delta'dan türetilmiş: indeks kaybolursa `arama_yukle.py` ile 29 s'de yeniden kurulur (Adım 12). ES'e ulaşılamazsa pano ve arama cevap vermez: ? — Z11 deneyi |

## Onay
- [ ] Batuhan
- [ ] (ikinci üye)
