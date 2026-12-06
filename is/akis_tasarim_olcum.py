# -*- coding: utf-8 -*-
"""Adım 11 · Z8 tasarım ölçümleri (toplu veriden) — Kafka bölüm sayısı/anahtar ve akış sorusu 1'in 5xx eşiği.

Önkoşul: is/toplu_is.py --sablon log çalışmış olmalı (s3a://tablolar/log, 14 gün).
  Bölüm 1 ham katmandan (s3a://ham/log/): Kafka anahtarı ham IP, Delta'da ise takma ad var (KVKK).
Çalıştırma:
  docker compose exec spark spark-submit is/akis_tasarim_olcum.py

1. Bölüm çarpıklığı (HESAP): üretici confluent-kafka (librdkafka) kullanıyor; varsayılan bölümleyici
   consistent_random = CRC32(anahtar) mod bölüm sayısı (Java istemcisinin murmur2'si değil). 14 günün IP başına
   istek sayısıyla, 1–12 bölüm için en dolu bölümün payı. Anahtar = ip (kitteki) ve karşılaştırma için ip|yol.
   Gerçek konudaki dağılım akış deneyinde ofsetlerden ölçülüyor (is/akis_olcum.py).
2. 5xx eşiği: 5 dakikalık kayan pencere (1 dk kayma, Türkiye saati) — akış sorusu 1'in penceresi. Pencere başına
   5xx oranı dağılımı ve aday eşiklerde: kaç pencere eşiği aşıyor, kaçı günün patlama saatinin dışında (yanlış alarm),
   kaç günün patlaması yakalanıyor. Patlama saati = o günün 5xx oranı en yüksek saati (Adım 8, Şekil 3); bir pencere
   o saatle kesişiyorsa "patlamada" sayılır (saat sınırını geçen pencere de patlamayı içerir).
Sonuç: ekrana ve kanit/adim11_tasarim.csv dosyasına.
"""
import csv, os, zlib
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

spark = SparkSession.builder.appName("adim11-akis-tasarim").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
MAKINE = f"Spark {spark.version} local · {os.cpu_count()} çekirdek"
VERI = "3 M olay · 14 gün (--bitis 2026-12-04) · grup G231210044"
satirlar = []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<40} {deger:>10} {birim}")


tablo = spark.read.format("delta").load("s3a://tablolar/log")
toplam = tablo.count()
# Kafka'nın anahtarı ham IP (üretici) → bölüm hesabı ham IP ile yapılmalı. Delta'da IP takma ad (KVKK), bu yüzden
#   bölüm 1 ham katmandan, toplu_is.py ile aynı temizlikle (olay_zamani boş olanı at, tekrarı at) okunuyor.
SEMA = StructType([
    StructField("olay_zamani", StringType()), StructField("ip", StringType()),
    StructField("yontem", StringType()), StructField("yol", StringType()),
    StructField("durum", LongType()), StructField("bayt", LongType()),
    StructField("sure_ms", DoubleType()), StructField("ajan", StringType())])
ham = (spark.read.schema(SEMA).json("s3a://ham/log/").withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .dropna(subset=["olay_zamani"]).dropDuplicates())
assert ham.count() == toplam, "ham katmanın temiz hâli Delta ile aynı satır sayısını vermedi"

# ── 1. Bölüm çarpıklığı ────────────────────────────────────────────────────
# Üretici anahtarı str(o.get("ip", "")) ile yazıyor: boş ip → "None" anahtarı (kirli satır, ihmal edilebilir)
ip_say = [(r["ip"] if r["ip"] is not None else "None", r["n"])
          for r in ham.groupBy("ip").agg(F.count("*").alias("n")).collect()]
ipyol_say = [(f"{r['ip']}|{r['yol']}", r["n"]) for r in ham.groupBy("ip", "yol").agg(F.count("*").alias("n")).collect()]
for ad, sayim in [("ip", ip_say), ("ipyol", ipyol_say)]:
    for n in (1, 2, 3, 4, 6, 8, 12):
        bolum = [0] * n
        for k, c in sayim:
            bolum[zlib.crc32(k.encode()) % n] += c
        en = max(bolum)
        kaydet(f"kafka_{ad}_{n}bolum_en_dolu_ortalama", round(en / (toplam / n), 2), "oran",
               f"HESAP: CRC32(anahtar) mod {n} · anahtar={ad} · en dolu bölüm %{100*en/toplam:.1f} · bölüm payları: "
               + ", ".join(f"%{100*b/toplam:.1f}" for b in bolum))
en_ip = max(ip_say, key=lambda x: x[1])
kaydet("kafka_en_cok_anahtar_payi", round(100 * en_ip[1] / toplam, 2), "%", "en çok olayı olan ip'nin payı · tek anahtar tek bölüme gider")

# ── 2. 5xx eşiği: 5 dk kayan pencere ───────────────────────────────────────
TR = F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")
p = (tablo.withColumn("tr", TR)
          .groupBy(F.window("tr", "5 minutes", "1 minute").alias("w"))
          .agg(F.count("*").alias("istek"), F.count("durum").alias("durumlu"),
               F.sum((F.col("durum") >= 500).cast("int")).alias("hata"))
          .withColumn("oran", F.col("hata") / F.col("durumlu"))
          .withColumn("gun", F.to_date(F.col("w.start")))
          .filter(F.col("w.start") >= F.lit("2026-11-20 03:00:00"))          # ilk/son kısmi pencereler dışarıda
          .filter(F.col("w.end") <= F.lit("2026-12-04 03:00:00")))
saatlik = (tablo.withColumn("tr", TR).groupBy(F.to_date("tr").alias("gun"), F.hour("tr").alias("saat"))
                .agg((F.sum((F.col("durum") >= 500).cast("int")) / F.count("durum")).alias("o")))
patlama = (saatlik.withColumn("s", F.row_number().over(Window.partitionBy("gun").orderBy(F.desc("o"))))
                  .filter("s = 1").select("gun", F.col("saat").alias("patlama_saati")))
bas = F.to_timestamp(F.concat_ws(" ", F.col("p_gun").cast("string"), F.format_string("%02d:00:00", "patlama_saati")))
p = (p.crossJoin(patlama.withColumnRenamed("gun", "p_gun"))                 # her pencere her günün patlamasıyla
      .withColumn("kesisiyor", (F.col("w.end") > bas) & (F.col("w.start") < bas + F.expr("INTERVAL 1 HOUR")))
      .groupBy("w", "istek", "durumlu", "hata", "oran", "gun")
      .agg(F.max("kesisiyor").alias("patlamada"))).cache()
n_pencere = p.count()
yuzde = p.agg(*[F.percentile_approx("oran", q, 10000).alias(f"p{int(q*1000)}") for q in (0.5, 0.9, 0.99, 0.999)],
              F.max("oran").alias("en"), F.min("istek").alias("az")).first()
kaydet("esik_pencere_sayisi", n_pencere, "adet", "5 dk kayan pencere (1 dk kayma) · TR 2026-11-20 03:00 – 2026-12-04 03:00")
kaydet("esik_pencere_en_az_istek", yuzde["az"], "adet", "bir penceredeki en az istek (gece)")
for k, ad in [("p500", "medyan"), ("p900", "p90"), ("p990", "p99"), ("p999", "p99_9")]:
    kaydet(f"esik_5xx_orani_{ad}", round(100 * yuzde[k], 2), "%", "pencere başına 5xx ÷ durumu dolu istek")
kaydet("esik_5xx_orani_en_yuksek", round(100 * yuzde["en"], 2), "%", "aynı · en yüksek pencere")
normal = p.filter(~F.col("patlamada")).agg(F.max("oran")).first()[0]
kaydet("esik_patlama_disi_en_yuksek", round(100 * normal, 2), "%", "günün patlama saatine düşmeyen pencerelerin en yükseği")
gun_sayisi = p.select("gun").distinct().count()
for esik in (0.10, 0.12, 0.15, 0.20, 0.25):
    asan = p.filter(F.col("oran") >= esik)
    yanlis = asan.filter(~F.col("patlamada")).count()
    yakalanan = asan.filter("patlamada").select("gun").distinct().count()       # pencerenin başladığı TR günü
    kaydet(f"esik_{int(esik*100)}_yanlis_alarm", yanlis, "pencere",
           f"eşik %{int(esik*100)} · aşan {asan.count()} pencere · patlama saati dışında aşan (yanlış alarm)")
    kaydet(f"esik_{int(esik*100)}_yakalanan_gun", yakalanan, "gün", f"eşik %{int(esik*100)} · patlaması en az bir pencerede yakalanan gün / {gun_sayisi}")

with open("/kit/kanit/adim11_tasarim.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("✓ kanit/adim11_tasarim.csv yazıldı")
spark.stop()
