# Adım 10 — Tablo biçimi (Z7) · rapor bölüm 5 taslağı (tablo biçimi kısmı)

Bütün sayılar `kanit/olcumler.csv` (ham çıktılar: `kanit/adim10_delta.csv`, `kanit/adim10_kesme.csv`).
Sürüm geçmişi: `kanit/delta-gecmis.txt` · kesme deneyinin bütün çıktısı: `kanit/adim10_kesme_deneyi.log`.
Makine: Windows 11, Docker Desktop (WSL2), Spark 3.5.3 local + Delta Lake 3.2.1, 20 çekirdek, driver 1 GB.
Betikler: `is/delta_deney.py`, `is/kesme_deneyi.sh` + `is/kesme_deneyi.py` (2026-12-05).

## İkinci yazma: yeni bir gün
Tablo `s3://tablolar/log`, `toplu_is.py`'nin yazdığı 14 gün (2.994.039 satır). İkinci yazma olarak bir gün daha
(2026-12-04) eklendi.
- Neden yeni gün: "hatalı kaydı düzeltmek" için düzeltilecek doğru değer yok. Kirli satırlarda alan boş ve doğrusu
  bilinmiyor (Adım 8 kirli veri kararı); uydurma değer yazmak istemedik.
- Yeni gün aynı üreticiyle: `--toplu 200000 --gun 1 --bitis 2026-12-05 --ekle`. `--ekle` olmadan üretici
  `s3://ham/log/` altındaki 14 günü siliyor. Boyut tablosu `ip_bilgisi.csv` yeniden yazıldı ama içeriği aynı
  (md5 değişmedi).
- `delta_deney.py` bu günü `s3://ham/log_yeni_gun/` altına taşıyor. Böylece `toplu_is.py`'nin girdisi 14 gün kalıyor
  ve önceki adımların sayıları değişmiyor.
- Temizlik `toplu_is.py` ile aynı: 200.000 ham satır → tekrarlar atıldı → 199.613 satır, `mode("append")`, 3,63 s.
  Eklemede yalnızca `tarih=2026-12-04` bölümüne **1 yeni dosya** yazıldı; eski 14 günün dosyalarına dokunulmadı.

## DESCRIBE HISTORY (`kanit/delta-gecmis.txt`)
| Sürüm | İşlem | Parametre | Yazılan satır | Dosya |
|---|---|---|---|---|
| 0 – 3 | WRITE | Overwrite, partitionBy tarih | 2.994.039 | 14 |
| **4** | WRITE | **Append** | 199.613 | 1 |
| **5** | RESTORE | version 3 | — | — |

Sürüm 0 – 3: `toplu_is.py`'nin dört çalıştırması (Adım 8 ve 9). Her biri tabloyu aynı veriyle baştan yazıyor; Delta
her birini yeni bir sürüm olarak tutuyor.

## Zaman yolculuğu
| Okuma | Satır | Gün | Son gün |
|---|---|---|---|
| `versionAsOf 3` (eklemeden önce) | 2.994.039 | 14 | 2026-12-03 |
| `versionAsOf 4` (ekledikten sonra) | 3.193.652 | 15 | 2026-12-04 |
| `timestampAsOf` (sürüm 3'ün zamanı) | 2.994.039 | | |

- İki sürümün farkı (199.613 satır) eklenen satır sayısına eşit; betik `assert` ile denetliyor.
- **RESTORE:** deneyden sonra tablo `RESTORE TABLE … TO VERSION AS OF 3` ile 14 güne döndürüldü (sürüm 5). Sebebi:
  sonraki adımların ölçümleri 14 günlük tabloyla yapılıyor.
  - RESTORE, eklenen dosyayı yalnızca son sürümden çıkardı (`num_removed_files` 1); dosyayı silmedi.
  - Bu yüzden sürüm 4 RESTORE'dan sonra da okunabiliyor (3.193.652 satır).

## Atomik yazma deneyi: yazmayı yarıda kesmek
Kaynak: 3 M satırlık tablo (14 gün). Hedef iki ayrı kopya; asıl tablo ve `s3://islenmis/log/` deneyden etkilenmesin.
- Delta: `s3://tablolar/log_kesme`
- Çıplak Parquet: `s3://islenmis/log_kesme/`

İkisinde de `partitionBy("tarih")` ve `overwrite` kullanıldı.

Deney adımları:
1. **Tam yazma:** sağlam hâl elde ediliyor.
2. **Aynı yazma yeniden, yarıda kesiliyor:** yazma aşamasındaki görevlerden ilki dosyasını bitirdiği anda Ctrl+C.
   - Ctrl+C = SIGINT. Terminaldeki gibi işin bütün süreç grubuna gönderildi.
   - "İlk dosya bitti" anı Spark UI REST API'sinden izlendi (aşamanın `outputRecords > 0` olduğu an).
   - Süreye göre kesmek güvenilir değildi: aynı yazmanın süresi çalıştırmadan çalıştırmaya birkaç saniye değişti
     (son çalıştırmada tam yazma Delta 16,9 s, Parquet 12,8 s — `kanit/adim10_kesme_deneyi.log`). Kesme iki denemede
     yazma başlamadan önceye düştü ve hiç dosya yazılmadı.
   - İkisinde de iş SIGINT ile durdu: çıkış kodu 130 = 128 + 2 (SIGINT).
3. **Hedef okunuyor.**

| | Delta — önce | Delta — kesildikten sonra | Parquet — önce | Parquet — kesildikten sonra |
|---|---|---|---|---|
| Kesildiği an | | 7 yazma görevinden 1'i bitmiş (427.699 satır) | | 7 yazma görevinden 1'i bitmiş (213.873 satır) |
| Okunan satır | 2.994.039 | **2.994.039** | 2.994.039 | **okunamıyor** — `UNABLE_TO_INFER_SCHEMA` |
| Gün | 14 | 14 | 14 | 0 |
| Sürüm | 0 | **0** (yeni sürüm yok) | — | — |
| Klasördeki veri dosyası | 14 (36,6 MiB) | 22 (57,5 MiB) | 14 (36,6 MiB) | **0** |
| ↳ tablonun son sürümündeki | 14 | 14 | — | — |
| ↳ hiçbir sürümde olmayan (yetim) | 0 | **8** (20,9 MiB, hesap) | — | — |
| `_SUCCESS` dosyası | — | — | var | yok |

**Delta: tablo bozulmadı.**
- Kesilen iş 8 dosya yazmış. Sinyal anında bir görev bitmişti; diğer dosyalar süreç kapanana kadar yazılmış olmalı.
  [Yorum]
- Hiçbiri `_delta_log`'a girmedi, sürüm 0'da kaldı. Okuyucu yalnızca günlükte listelenen dosyaları okuyor, yani bu 8
  dosyayı hiç görmüyor; sonuç kesmeden önceki 2.994.039 satır.
- Yetim dosyalar yalnızca yer kaplıyor. `VACUUM` onları saklama süresi (varsayılan 7 gün) dolunca siler. [ölçülmedi]

**Çıplak Parquet: veri kayboldu.**
- Kesmeden sonra klasörde hiç veri dosyası yok, Spark klasörü okuyamıyor.
- Neden (çıktıdan ve Spark'ın yazma yolundan) [Yorum — ara adımlar tek tek izlenmedi]:
  - `overwrite`, iş başlarken hedef klasörü siliyor; eski 14 dosya o anda gitti.
  - Yeni dosyalar önce `_temporary/` altına yazılıyor, iş bitince asıl yere taşınıyor.
  - İş kesilince Spark `_temporary/`'yi temizliyor (kesmeden sonra `gecici_dosya` 0).
  - Sonuç: ne eski veri kaldı ne yeni.
- Kesme taşıma sırasında gelseydi klasörde bazı günler olur, bazıları olmazdı. Okuyucu yarım veriyi hata almadan
  okurdu. S3'te "taşıma" atomik bir yeniden adlandırma değil, dosya dosya kopyala + sil. [Yorum — denenmedi]

## Tablo biçimi olmasaydı hangi hatayı yaşardık
- **Yarım kalan overwrite = veri kaybı** (ölçüldü, yukarıda): gece çalışan toplu iş yarıda kalsaydı tablo boş kalırdı.
  O sırada okuyan pano ya hata verir ya da 0 satır gösterirdi.
- **Yarım kalan append = sessiz eksik ya da tekrar:** yeni günün bir kısmı yazılmış olurdu. İşi yeniden çalıştırınca
  yazılmış kısım ikinci kez eklenirdi (Adım 7'deki tekrar etkisi: sayımlar şişer). Delta'da yarım yazma hiç görünmüyor,
  yeniden çalıştırmak güvenli. [Yorum]
- **Geri dönüş yok:** yanlış bir yazmadan sonra eski hâli okumak ya da geri yüklemek mümkün olmazdı. Delta'da
  `versionAsOf` ve RESTORE ile oldu (yukarıda).
- Bedeli: Delta eski sürümlerin dosyalarını saklıyor. Bu tabloda şu an 6 sürüm var; eski dosyalar `VACUUM` ile
  temizlenmeden yer kaplamaya devam ediyor. [Yorum]
