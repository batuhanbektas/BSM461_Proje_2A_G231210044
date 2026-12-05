# Adım 8 — Toplu hat (Z5) · rapor bölüm 7 taslağı · kirli veri ve grafikler bölüm 10'a (Z10)

Bütün sayılar `kanit/olcumler.csv` (ham çıktılar: `kanit/adim8_performans.csv`, `kanit/adim8_grafik.csv`).
Veri: 3.000.000 olay, 14 gün (2026-11-20 … 12-03, `--bitis 2026-12-04`). Makine: Windows 11, Docker Desktop (WSL2),
Spark 3.5.3 local, 20 çekirdek, driver 1 GB, `shuffle.partitions` 8, AQE açık.
İş: `is/toplu_is.py` · ölçüm: `is/performans_olcum.py` · grafikler: `analiz/grafikler.py` (2026-12-05).

## İş akışı
`s3://ham/log/` JSON (elle şema) → temizle (tekrar at, kirli satırı karantinaya kopyala) → Parquet + Delta (`tarih=`) →
soru 3 (toplama) ve soru 4 (`ip_bilgisi.csv` ile broadcast join + toplama) → `s3://islenmis/sonuc/` + `analiz/sonuc/*.csv`.

| Soru | Sorgu | Sonuç |
|---|---|---|
| 3. Günün saatine göre trafik ve 5xx | Türkiye saatine çevir → (gün, saat) başına istek, durumu dolu istek, 5xx | 336 satır (15 TR takvim günü × saat) |
| 4. Bot oranı ülke ve kurum türüne göre | ip ve ajan dolu satırlar → broadcast join → (ulke, kurum_turu) başına istek, bot isteği, IP sayısı | 16 satır |

Bot = `ajan` Googlebot ya da curl ile başlıyor. Saat Türkiye saati: `olay_zamani` UTC, Spark oturumu `Etc/UTC`
(explain-2 (2)), `from_utc_timestamp(…, 'Europe/Istanbul')` ile çevrildi.

## explain() yorumu — soru 4 (`kanit/explain-1.txt`)
Plan aşağıdan yukarı: Scan → Filter → BroadcastHashJoin → HashAggregate ×2 → Exchange → HashAggregate ×2 → Exchange →
HashAggregate → Exchange → Sort.

- **Aşağı itilen filtre:** (1) `PushedFilters: [IsNotNull(ip), IsNotNull(ajan)]` — boş ip/ajan filtresi Parquet
  okuyucusuna itildi. `ReadSchema: struct<ip:string,ajan:string>` — 8 sütunun yalnızca 2'si okunuyor (`tarih` bölüm
  sütunu, dosyadan okunmuyor). Boyut tablosunda da (4) `IsNotNull(ip)` itildi.
- **Join stratejisi: BroadcastHashJoin (7).** (6) `BroadcastExchange`: 2.000 satırlık `ip_bilgisi` bir kez toplanıp her
  göreve gönderiliyor; 3 M satırlık olay tarafı join için hiç shuffle edilmiyor. Her görev kendi payını yerinde join'liyor.
- **Exchange (10) — `hashpartitioning(ulke, kurum_turu, ip, 8)`:** `countDistinct(ip)` yüzünden. Spark farklı IP
  sayımını iki adıma bölüyor: önce (ulke, kurum_turu, ip) grupları, sonra (ulke, kurum_turu). Aynı grubun satırları
  farklı görevlerde olduğu için aynı yere toplanmaları gerekiyor. Öncesinde (9) her görev kendi payını ön-sayıyor
  (`partial_count`, `partial_sum`) → ağdan 3 M satır değil ≈27.800 ara satır geçti (2,1 MiB; `perf_soru4_sonra_broadcast_exchange_sayisi`).
- **Exchange (13) — `hashpartitioning(ulke, kurum_turu, 8)`:** asıl `groupBy(ulke, kurum_turu)`; (12) yine ön-toplama.
- **Exchange (15) — `rangepartitioning(istek DESC, 8)`:** `orderBy` — bütün sonucu sıralamak için değerler aralıklara bölünüyor.
- `ip_sayisi` sütunu olmasaydı (10) kalkardı. [ölçülmedi — sütun rapor için tutuldu]

**Soru 3 (`kanit/explain-2.txt`):** filtre yok, aşağı itilen filtre de yok. `ReadSchema: struct<olay_zamani:timestamp,
durum:bigint>` — 2 sütun. Exchange (4) `hashpartitioning(tr_tarih, tr_saat, 8)` groupBy için, öncesinde (3) ön-toplama;
Exchange (6) `rangepartitioning` orderBy için.

**map / shuffle / reduce:** map = Scan + Filter + Project + join + ön-toplama (her görev kendi dosyasında, ağsız);
shuffle = Exchange'ler; reduce = Exchange sonrası HashAggregate. Shuffle kaçınılmaz: aynı (ulke, kurum_turu) ya da
(gün, saat) satırları farklı dosyalarda; doğru toplam için aynı göreve gelmeleri gerekiyor. Broadcast join join'deki
shuffle'ı kaldırdı, ön-toplama da kalan shuffle'ları küçülttü.

## Spark UI (`kanit/spark-ui-*.png`)
`toplu_is.py --ui-bekle 240` ile iş bitince arayüz açık tutuldu; görüntüler Chrome (headless) ile alındı.
- `spark-ui-isler.png` (işler), `spark-ui-asamalar.png` (aşamalar),
  `spark-ui-asama8-gorevler.png` (Parquet yazma aşaması, `repartition("tarih")` sonrası, görev süresi dağılımı).
- Aşama 8: **7 görev**, görev başına 213.854 – 855.393 kayıt. 14 gün 8 bölüme hash'lenince bir bölüm boş kalıyor, bir
  bölüme 4 gün düşüyor — Adım 7'de ölçülen tarih çakışmasının aynısı (`bolum_tarih_en_dolu_ortalama` 2,29). Bellek
  taşması (spill): 225 MiB bellek / 62 MiB disk.
- Görev süreleri 3 – 8 s (medyan 6 s) ve kayıt sayısıyla orantılı değil: 4 günlük görev 3 s sürdü. Tek makinede
  görevler aynı diski ve S3'ü paylaşıyor; süre kayıt sayısından çok sıraya ve G/Ç'ye bağlı görünüyor. [Yorum — ayrıca ölçülmedi]

## Performans kararı: broadcast join
Aynı sorgu (soru 4, `collect()` dahil), 1 ısınma + 5 tekrar, ikisi dönüşümlü. İki yöntemin sonucu birebir aynı
(betik `assert` ile denetliyor).

| | ÖNCE: sort-merge (broadcast kapalı) | SONRA: broadcast |
|---|---|---|
| Süre, 5 tekrar ortalaması | 1,38 s | **0,67 s** (2,06 kat hızlı) |
| Medyan | 1,27 s | 0,66 s |
| Exchange (Final Plan) | 4 | 3 |
| En büyük shuffle | 175,0 MiB · 2,99 M satır (olay tablosunun tamamı, ip'ye göre) | 2,1 MiB · 27.800 satır |

- Neden: sort-merge'de olay tablosunun tamamı ip'ye göre ağdan karıştırılıyor; sıcak IP (%27,8) yüzünden bir görev
  diğerlerinin 4,7 katı kayıt alıyor (Adım 7, `join_A_sortmerge_gorev_kayit_enbuyuk_medyan`). Broadcast'te o shuffle yok.
- Bedel: küçük tablo her göreve kopyalanır ve driver belleğinde tutulur. `ip_bilgisi` join'de 125,1 KiB
  (explain-1-sortmerge (11), `sizeInBytes`); Spark'ın broadcast eşiğinin (10 MB) çok altında. Boyut tablosu büyürse (ör. milyonlarca IP) broadcast driver'ı zorlar → sort-merge'e
  ve tuzlamaya dönülür (Adım 7).
- Alternatifler: tuzlama (Adım 7: dengeyi düzeltti ama 0,92 → 1,26 s yavaşlattı), AQE çarpıklık çözümü [ölçülmedi].
- Önce planı: `kanit/explain-1-sortmerge.txt` (SortMergeJoin, iki tarafta `Exchange hashpartitioning(ip)`).

## Kirli veri kararı (Z10)
| Kusur | Kaç kayıt | Ne yapıldı | Neden |
|---|---|---|---|
| Birebir tekrar | 5.961 (%0,199) | atıldı (`dropDuplicates`) | sayımları şişiriyor (Adım 7: en çok IP 1.728 fazla) |
| `olay_zamani` boş | 0 | atılırdı | olay zamanı olmadan güne/saate yerleşmez |
| Başka bir alanı boş | 5.968 satır (ham 5.983; 15'i tekrar) | **atılmadı**, karantinaya kopyalandı (`s3://tablolar/log_kirli`, hangi alanın boş olduğuyla) | her satırda tek alan boş, geri kalanı geçerli bir istek |
| ↳ soru 3 | 854 satırda `durum` boş | istek sayımına girdi, 5xx oranının paydasına girmedi | istek oldu ama sonucu bilinmiyor |
| ↳ soru 4 | 1.704 satırda `ip` ya da `ajan` boş | join'e girmedi | ülke/kurum ya da bot olup olmadığı bilinmiyor |

Alternatif: kirli satırı tamamen atmak → soru 3'te 5.968 istek (%0,2) eksik sayılırdı. Düzeltmek (ör. boş `yontem`'e
GET yazmak) → uydurma veri; yapılmadı.

## Grafikler (Z10) — `analiz/grafik/`

**Şekil 1 — `soru3_saatlik.png`: saat başına istek ve 5xx oranı (iki panel, tek eksen).**
Bulgu: Trafik akşam 20:00'de tepe yapıyor (saatte ortalama 17.032 istek), gece 03:00'te dibe iniyor (1.307) — 13 kat;
5xx oranı en düşük saatte %5,83, 14 günün tamamında %7,07, en yüksek saatte (08:00) %12,96.

**Şekil 2 — `soru4_bot_ulke_kurum.png`: ülke × kurum türü başına trafik payı ve bot oranı.**
Bulgu: 15 veri merkezi IP'si trafiğin %68,7'sini üretiyor; bot oranı ise 16 grubun hepsinde %31,98 – %34,06 arasında
(genel %33,31) — botlar belirli bir ülkede ya da kurum türünde yoğunlaşmıyor.

**Şekil 3 (ek) — `soru3_gun_saat_5xx.png`: gün × saat 5xx oranı.**
Bulgu: 13 tam günün her birinde tek bir saatte 5xx oranı %29,9 – %31,3'e çıkıyor ve bu saat günden güne değişiyor
(7 farklı saat; 08:00'e 4 gün, 06:00'ya 3 gün düşüyor) — Şekil 1'deki tepeler günlük bir alışkanlık değil, tek günlük
patlamaların aynı saate denk gelmesi.

Yorumlar:
- Bot oranı her grupta aynıysa `ajan` alanı IP'nin kim olduğuyla ilişkili değil; yalnızca User-Agent'a dayanan bot
  tespiti zayıf (User-Agent'ı istemci istediği gibi yazar). [Yorum]
- Akış sorusu 1'in eşiği için girdi: en düşük saatlik 5xx oranı %5,83, günlük patlama saatleri %29,9 – %31,3.
  Adım 11'de 5 dakikalık pencerede ölçülerek %20 seçildi (rapor/adim11-akis.md).
