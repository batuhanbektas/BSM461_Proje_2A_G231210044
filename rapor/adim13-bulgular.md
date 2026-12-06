# Adım 13 — Veri kalitesi ve bulgular (Z10) · rapor bölüm 10 taslağı

Bütün sayılar `kanit/olcumler.csv` (ham çıktılar: `kanit/adim13_bulgu.csv`, `kanit/adim8_grafik.csv`, `kanit/adim6_olcum.csv`).
Veri: 3.000.000 olay, 14 gün (2026-11-20 … 12-03, `--bitis 2026-12-04`), grup G231210044.
Betikler: `is/bulgu_olcum.py` (kirli veri alan alan, akış çıktısının küçültülmesi) · `analiz/grafikler.py` (2026-12-07).

## 10.1 KVKK notu — ne yaptık

- `ip` (istemcinin IP adresi) kişiyi tanımlayabilir → kişisel veri. Verideki öteki alanlar (yol, ajan, durum…) tek başına
  kişiyi göstermiyor.
- **Karar: tuzlu hash (takma ad).** Toplu iş ham JSON'u okuyup tekrarları attıktan sonra, işlenmiş katmana yazmadan önce
  `ip`'yi `ip_takma` = HMAC-SHA256(gizli tuz, ip) ile değiştiriyor (`is/kvkk.py`, `is/toplu_is.py`). `ip_bilgisi.csv`
  de aynı tuzla takma ada çevriliyor; ülke/kurum join'i takma ad üzerinden.
- **Neden takma ad:** eşleme birebir → IP başına sayım (sıcak IP %27,83, bot oranı, Adım 7 sıcak nokta) ve join olduğu
  gibi korunuyor; toplu soruların sonuçları ham IP'yle aynı çıktı (`analiz/sonuc/*.csv` değişmedi).
  Alternatifler: son okteti maskelemek (IP başına analiz /24 ağına düşer, 2.000 IP birbirine karışır), hiç saklamamak
  (IP başına soru ve servis deposundaki IP kartı cevaplanamaz).

| Nerede | IP nasıl | Neden |
|---|---|---|
| Kafka `web-loglari` (anahtar ve değer) | ham | üretici gönderiyor; akış işi IP'yi kullanmıyor, akış tablolarında IP yok. Saklama Kafka varsayılanı (7 gün) |
| `s3://ham/log/`, `s3://ham/boyut/log/ip_bilgisi.csv` | ham | tek doğru kaynak: tuz değişirse (sızarsa) bütün takma adlar buradan yeniden üretilir |
| `s3://islenmis/log/` (Parquet), `s3://tablolar/log` ve `log_kirli` (Delta) | `ip_takma` | işlenmiş katman, bütün analizler buradan |
| `s3://islenmis/sonuc/ip_ozet/`, MongoDB `ip_ozet` | `ip_hash` (= `ip_takma`) | servis deposu (Adım 9) |
| Elasticsearch `web-loglari`, Kibana | `ip_takma` | arama ve pano (Adım 12) |

- **Ham katman:** saklama 365 gün (senaryo kartı). Kişisel veri içerdiği için yalnızca toplu iş okumalı. Kitte S3 tek
  kullanıcılı (tek erişim anahtarı), erişim kısıtı uygulanmadı — kit sadeleştirmesi; gerçek sistemde kova politikasıyla
  yalnızca toplu işin kimliğine okuma izni verilir.
- **Tuz depoda yok:** `.env` dosyasında (git'e girmez, örnek `.env.ornek`), `docker-compose.yml` ile Spark'a geçiyor;
  tuz yoksa iş başlamıyor (KITTEN_DEGISIKLIKLER.md §3). Takma ad Python UDF'siyle hesaplanıyor; Spark ifadesiyle
  hesaplansaydı tuzdan türeyen sabitler depodaki `kanit/explain-*.txt` dosyalarına düşerdi.
- **Bedeli (ölçüldü):** Parquet zstd 42,6 → 46,4 MiB (+%9, takma ad 64 karakter; Adım 6) · boyut tablosunu takma adla
  okumak 0,19 s, takma adsız 0,04 s (`perf_ip_bilgisi_*`, Adım 8).
- **Sınır:** takma ad anonim değildir; KVKK kapsamında kişisel veri olmaya devam eder. Tuzu bilen biri 2.000 IP'yi
  deneyerek geri çevirebilir → koruma tuzun gizliliğine bağlı.
- Kanıt dosyalarındaki örnek IP'ler (`kusur_raporu.txt`, `veri_parmak_izi.txt`, `explain-toplu-iskelet.txt`) ham
  katmanın incelemesinden. Üretici sentetik ve özel ağ aralığında (10.0.0.0/8) IP üretiyor; gerçek bir kişiye ait değil.

## 10.2 Kirli veri — kaç kayıt, hangi kusur, ne yaptık

3.000.000 ham satırın 5.983'ü kirli (%0,199) ve 5.961 satır birebir tekrar (%0,199). Her kirli satırda **tek bir alan**
eksik ya da boş (karantinada birden çok alanı boş satır: 0).

**Tablo 10.1 — Kirli veri kararı (alan alan)**

| Kusur | Ham veride (satır) | Tekrar atıldıktan sonra, karantinada (satır) | Ne yapıldı | Hangi soruyu etkiliyor |
|---|---|---|---|---|
| Birebir tekrar (8 alan aynı) | 5.961 fazla kopya | — | **atıldı** (`dropDuplicates`) | hepsi: sayımları şişiriyor (en çok istek atan IP 1.728 fazla, Adım 7) |
| `olay_zamani` eksik/boş | 0 | 0 | atılırdı | olay güne/saate yerleşmez |
| `ip` eksik / boş | 424 / 388 | 809 | satır tutuldu, karantinaya kopyalandı | soru 4: join'e girmedi |
| `ajan` eksik / boş | 466 / 431 | 895 | aynı | soru 4: bot mu bilinmiyor → dışarıda |
| `durum` eksik / boş | 409 / 448 | 854 | aynı | soru 3: istek sayımına girdi, 5xx oranının paydasına girmedi |
| `yontem` eksik / boş | 451 / 442 | 892 | aynı | toplu sorularda kullanılmıyor |
| `yol` eksik / boş | 432 / 417 | 845 | aynı | toplu sorularda kullanılmıyor (ES'te yol aramasına girmez) |
| `bayt` eksik / boş | 423 / 423 | 845 | aynı | kullanılmıyor |
| `sure_ms` eksik / boş | 400 / 429 | 828 | aynı | kullanılmıyor (akış sorusu 2 yol başına p95: boş süre p95'e girmez) |
| **Toplam** | **5.983 satır** | **5.968 satır** (15'i tekrardı) | | soru 3: 854 · soru 4: 1.704 satır dışarıda |

- **Neden atılmadı:** her satırda yalnızca bir alan boş, geri kalanı geçerli bir istek. Hepsini atmak soru 3'te
  5.968 isteği (%0,2) eksik sayardı. Her soru yalnızca kendi kullandığı alanı boş satırı dışarıda bırakıyor.
- **Neden düzeltilmedi:** doğru değer bilinmiyor (boş `yontem`'e GET yazmak uydurma veri olur).
- **Neden ayrı tabloya kopyalandı:** `s3://tablolar/log_kirli` (Delta, `bos_alanlar` sütunuyla) → kaynağa geri bildirim
  ("hangi alan, ne sıklıkla boş geliyor") ve gerekirse sonradan ayrı inceleme.
- Ham sayımın ayrıntısı: anahtar hiç yok (eksik) 3.005, değer null (boş) 2.978 (Adım 6).
- Akışta aynı kusurlar: tekrarlar `dropDuplicatesWithinWatermark` ile ayıklanıyor (Adım 11), kirli satır sayılıyor; 5xx
  oranının paydası yine yalnızca durumu dolu istekler.

## 10.3 Grafikler (son veriyle; `analiz/grafik/`)

Grafikler KVKK düzeltmesinden sonra son veriyle yeniden çizildi (`analiz/grafikler.py`, 2026-12-07). Toplu soruların
sonucu takma adla değişmediği için Şekil 1–3 bayt bayt aynı çıktı.

**Şekil 10.1 — `soru3_saatlik.png`: saat başına istek (14 günün ortalaması) ve 5xx oranı.**
Bulgu: Trafik akşam 20:00'de tepe yapıyor (saatte ortalama 17.032 istek), gece 03:00'te dibe iniyor (1.307) — 13 kat;
5xx oranı 14 günün tamamında %7,07, saat ortalamalarında %5,83 – %12,96.

**Şekil 10.2 — `soru3_gun_saat_5xx.png`: gün × saat 5xx oranı.**
Bulgu: 13 tam günün her birinde tek bir saatte 5xx oranı %29,9 – %31,3'e çıkıyor ve bu saat günden güne değişiyor
(7 farklı saat). Şekil 10.1'deki 08:00 tepesi (%12,96) günlük bir alışkanlık değil, birkaç günün patlamasının aynı
saate denk gelmesi.

**Şekil 10.3 — `soru4_bot_ulke_kurum.png`: ülke × kurum türü başına trafik payı ve bot oranı.**
Bulgu: 15 veri merkezi IP'si trafiğin %68,7'sini üretiyor (çarpık anahtarın kaynağı). Bot oranı 16 grubun hepsinde
%31,98 – %34,06 (genel %33,31). Bu oran bir keşif değil, üreticinin tasarımı: ajan 6 değerden eşit olasılıkla, IP'den
bağımsız seçiliyor, ikisi bot → 2/6 = %33,3. Grafik sorgunun ve join'in doğru çalıştığını gösteriyor; gerçek bir
logda bot oranının veri merkezi IP'lerinde yüksek çıkması beklenirdi. [Yorum]

**Şekil 10.4 (ek, akıştan) — `akis_patlama_5xx.png`: büyük 5xx patlaması, dakika başına 5xx oranı.**
Akış işinin `sayim` tablosundan (deney `patlama`, Adım 11; 1 dakikalık pencereler).
Bulgu: Dakikalık 5xx oranı 21:59'da %4,1 iken 22:00'de %80,6'ya sıçradı ve patlama boyunca ortalama %80,1'de kaldı.
Son 5 dakikanın oranı 22:01'de eşiği (%20) geçti; ilk uyarı 22:01:00'da, patlamadan 60 s sonra (`akis_patlama_ilk_uyari_suresi`).
Gecikmenin kaynağı "en az 4 dakikası geçmiş pencere" şartı: yanlış alarmı kesmek için bilerek verilen ödün (Adım 11).

## 10.4 Gözden geçirilen bulgu cümleleri
- Şekil 10.3'ün cümlesi değişti: "botlar bir ülkede yoğunlaşmıyor" bir bulgu gibi yazılmıştı, üreticinin tasarımından
  geldiği eklendi.
- Şekil 10.2'nin cümlesine Şekil 10.1'deki 08:00 tepesinin açıklaması eklendi.
- Öteki cümlelerdeki sayılar `kanit/adim8_grafik.csv` ile aynı.
