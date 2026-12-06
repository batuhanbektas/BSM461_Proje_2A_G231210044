# Adım 6 — Depolama: biçim ve nesne deposu (Z2, Z4) · rapor bölüm 5 taslağı

Bütün sayılar `kanit/olcumler.csv` (ham çıktılar: `kanit/adim6_olcum.csv`, `kanit/adim6_duzen.csv`).
Veri: 3.000.000 olay, 14 gün, grup G231210044.
Makine: Windows 11, Docker Desktop (WSL2), Spark 3.5.3 local, 20 çekirdek, driver 1 GB.
Ölçüm betikleri: `is/bicim_olcum.py`, `is/duzen_olcum.py`. Boyutlar MiB (1024²).
Ölçümler KVKK düzeltmesinden sonra yeniden alındı (2026-12-06): Parquet'te `ip` yerine 64 karakterlik takma ad
`ip_takma` var (rapor/adim3-4.md KVKK notu). İlk ölçümler (ham IP'li, 16 çekirdek) git geçmişinde.

## Biçim: JSON → Parquet (Z2)
Parquet tarafı kitin ilk toplu iş düzeni: tekrarlar atılmış, snappy (Spark varsayılanı), `partitionBy("tarih")`,
görev başına dosya (`s3://islenmis/olcum/kit_snappy/`, `bicim_olcum.py` yeniden üretiyor).

| | JSON (ham) | Parquet snappy |
|---|---|---|
| Toplam boyut | 514,6 MiB | 60,6 MiB (8,5 kat küçük) |
| Aynı sorgu (saate göre istek + 5xx oranı), 3 tekrar medyan | 3,25 s | 1,02 s (3,2 kat hızlı) |

- JSON'da şema çıkarımı her çalıştırmada 3,48 s ek okuma. **Karar:** şema elle veriliyor;
  toplu işin okuma adımı 9,2 s → 4,2 s (ilk ölçüm, 16 çekirdek, tek ölçüm; fark çıkarım süresiyle uyumlu).
- Parquet neden küçük ve hızlı: sütunlu saklama → sorgu yalnızca gereken sütunları okur
  (explain: `ReadSchema: struct<ip:string>`, `kanit/explain-toplu-iskelet.txt`).

## Kodek (Z2)
| Kodek | Boyut | Yazma (tek ölçüm) | Okuma, 3 tekrar medyan |
|---|---|---|---|
| snappy | 59,2 MiB | 10,08 s | 0,81 s |
| zstd | 46,4 MiB | 7,40 s | 0,56 s |
| gzip | 46,7 MiB | 6,51 s | 0,71 s |

**Karar: zstd.** snappy'den %22 küçük. Okuma süreleri 0,56–0,81 s aralığında ve 3 tekrarla
ayırt edilemedi, bu yüzden hız iddiası yok. gzip boyutta zstd ile aynı (%0,6 fark).
Alternatifler: snappy (Spark varsayılanı, en büyük), gzip (eşdeğer boyut).
Ölçek etkisi (hesap): yılda 1,69 TB ham → ≈ 0,19 TB snappy / ≈ 0,15 TB zstd.
- Takma ad Parquet'i büyüttü: ilk ölçümde (ham IP) zstd 42,6 MiB idi, şimdi 46,4 MiB (+%9). IP'den uzun bir değer
  (64 karakter), ama yalnızca 2.000 farklı değer → Parquet sözlük kodlamasıyla her satırda değerin kendisi değil
  sözlükteki sırası saklanıyor; fark bu yüzden küçük. [Yorum — sözlük kodlaması ayrıca ölçülmedi]

## Dizin düzeni ve küçük dosyalar (Z4)
`s3://ham/log/tarih=…/` (günde 1 JSONL) → `s3://islenmis/log/tarih=…/` Parquet.

| | Önce (görev başına dosya) | Sonra (`repartition("tarih")`, günde 1 dosya) |
|---|---|---|
| Dosya sayısı | 98 | 14 |
| Ortalama dosya | 0,47 MiB | 2,68 MiB |
| Toplam (zstd) | 46,4 MiB | 37,5 MiB (14 × 2,68, hesap) |
| Aynı sorgu, 5 tekrar dönüşümlü, medyan | 1,38 s | 0,73 s (1,9 kat) |
| Satır | 2.994.039 | 2.994.039 |

- "Önce" klasörü kodek ölçümündeki `s3://islenmis/olcum/kodek=zstd/` (98 dosya). Kitin düzeni
  (`kit_snappy`, yukarıda) 112 dosya: 8 görev × 14 gün. Kodek ölçümü o klasörü okuyup yeniden yazdığı için görev
  sayısı farklı (okuma bölümleri), dosya sayısı da 98. İkisinde de görev başına dosya, günde 7–8 küçük dosya.
- Kodek ikisinde de zstd; fark yalnızca dosya düzeni.
- Süreler dağınık (5 tekrar: önce 6,18 · 1,38 · 1,03 · 1,66 · 0,65 s; sonra 1,03 · 0,73 · 1,43 · 0,60 · 0,44 s; ilk
  okuma ısınma). Medyan ve 5 tekrarın 4'ü günlük düzenden yana; ama 1,9 kat kesin bir hız iddiası değil.
- Birleştirme boyutu da küçülttü (37,5 vs 46,4 MiB): aynı günün satırları tek dosyada, sıkıştırma daha uzun dizilerde çalışıyor. [Yorum — ayrıca ölçülmedi]
- `tarih` bölümü korunduğu için gün budaması çalışıyor (explain: `PartitionFilters: tarih >= …`).
- Gerçek ölçekte (hesap): günde 4,64 GB ham ÷ 8,5 ≈ 0,55 GB/gün Parquet (snappy) → günde 1 dosya makul boyutta kalır.
- Alternatif: aylık bölüm / bölümsüz → daha az dosya ama gün budaması gider.

## Kirli veri sayımı (Z10'a girdi)
3.000.000 ham satırda: 5.983 kirli satır (%0,199) — 3.005 eksik alan, 2.978 null değer,
7 alana eşit dağılmış, `olay_zamani` hiç bozuk değil. 5.961 birebir tekrar (%0,199);
`dropDuplicates` sonrası 2.994.039 satır.
⚠️ Kit iskeleti yalnızca `olay_zamani` boş olanları atıyor → kirli satırlar Parquet/Delta'ya giriyor. Karar Adım 8'de.
