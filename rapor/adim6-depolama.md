# Adım 6 — Depolama: biçim ve nesne deposu (Z2, Z4) · rapor bölüm 5 taslağı

Bütün sayılar `kanit/olcumler.csv`. Veri: 3.000.000 olay, 14 gün, grup G231210044.
Makine: Windows 11, Docker Desktop (WSL2), Spark 3.5.3 local, 16 çekirdek, driver 1 GB.
Ölçüm betikleri: `is/bicim_olcum.py`, `is/duzen_olcum.py`. Boyutlar MiB (1024²). [DÜZELT: `kanit/adim6_olcum.csv` birimi MB yazıyor, MiB olmalı]

## Biçim: JSON → Parquet (Z2)
| | JSON (ham) | Parquet snappy |
|---|---|---|
| Toplam boyut | 514,6 MiB | 52,5 MiB (9,8 kat küçük) |
| Aynı sorgu (saate göre istek + 5xx oranı), 3 tekrar medyan | 2,31 s | 0,83 s (2,8 kat hızlı) |

- JSON'da şema çıkarımı her çalıştırmada 4,57 s ek okuma. **Karar:** şema elle veriliyor;
  toplu işin okuma adımı 9,2 s → 4,2 s (tek ölçüm; fark çıkarım süresiyle uyumlu).
- Parquet neden küçük ve hızlı: sütunlu saklama → sorgu yalnızca gereken sütunları okur
  (explain: `ReadSchema: struct<ip:string>`, `kanit/explain-toplu-iskelet.txt`).

## Kodek (Z2)
| Kodek | Boyut | Yazma (tek ölçüm) | Okuma, 3 tekrar medyan |
|---|---|---|---|
| snappy | 51,5 MiB | 9,10 s | 0,67 s |
| zstd | 42,6 MiB | 7,76 s | 0,82 s |
| gzip | 42,3 MiB | 7,83 s | 0,54 s |

**Karar: zstd.** snappy'den %17 küçük. Okuma süreleri 0,54–0,82 s aralığında ve 3 tekrarla
ayırt edilemedi, bu yüzden hız iddiası yok. gzip boyutta zstd ile aynı (%0,7 fark).
Alternatifler: snappy (Spark varsayılanı, en büyük), gzip (eşdeğer boyut).
Ölçek etkisi (hesap): yılda 1,69 TB ham → ≈ 0,17 TB snappy / ≈ 0,14 TB zstd.

## Dizin düzeni ve küçük dosyalar (Z4)
`s3://ham/log/tarih=…/` (günde 1 JSONL) → `s3://islenmis/log/tarih=…/` Parquet.

| | Önce (görev başına dosya) | Sonra (`repartition("tarih")`, günde 1 dosya) |
|---|---|---|
| Dosya sayısı | 90 | 14 |
| Ortalama dosya | 0,47 MiB | 2,62 MiB |
| Toplam (zstd) | 42,3 MiB | 36,7 MiB |
| Aynı sorgu, 5 tekrar dönüşümlü, medyan | 0,83 s | 0,59 s (1,4 kat) |
| Satır | 2.994.039 | 2.994.039 |

- [DÜZELT: "önce" 90 dosya `s3a://islenmis/olcum/kodek=zstd/` klasörü; `parquet_dosya_sayisi` 112 ise ilk toplu_is
  çıktısı (snappy). `toplu_is.py` yorumu ve `duzen_olcum.py`'deki `once_112` adı bunu karıştırıyor — raporda ayır]
- Kodek ikisinde de zstd; fark yalnızca dosya düzeni.
- Birleştirme boyutu da küçülttü (36,7 vs 42,3 MiB): aynı günün satırları tek dosyada, sıkıştırma daha uzun dizilerde çalışıyor. [Yorum — ayrıca ölçülmedi]
- `tarih` bölümü korunduğu için gün budaması çalışıyor (explain: `PartitionFilters: tarih >= …`).
- Gerçek ölçekte (hesap): günde 4,64 GB ham ÷ 9,8 ≈ 0,47 GB/gün Parquet → günde 1 dosya makul boyutta kalır.
- Alternatif: aylık bölüm / bölümsüz → daha az dosya ama gün budaması gider.

## Kirli veri sayımı (Z10'a girdi)
3.000.000 ham satırda: 5.983 kirli satır (%0,199) — 3.005 eksik alan, 2.978 null değer,
7 alana eşit dağılmış, `olay_zamani` hiç bozuk değil. 5.961 birebir tekrar (%0,199);
`dropDuplicates` sonrası 2.994.039 satır.
⚠️ Kit iskeleti yalnızca `olay_zamani` boş olanları atıyor → kirli satırlar Parquet/Delta'ya giriyor. Karar Adım 8'de.
