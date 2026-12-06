# -*- coding: utf-8 -*-
"""Adım 6 · Z4: küçük dosya birleştirmenin etkisi (önce/sonra), kodek sabit (zstd).
ÖNCE : s3a://islenmis/olcum/kodek=zstd/  (bicim_olcum.py yazdı · görev başına dosya · partitionBy(tarih))
SONRA: s3a://islenmis/log/               (yeni toplu_is.py · repartition("tarih") · zstd)
Aynı sorgu, 5 tekrar, iki düzen sırayla dönüşümlü okunur (sıra etkisi azalsın diye).
  docker compose exec spark spark-submit is/duzen_olcum.py
"""
import os, time, statistics, csv
from pyspark.sql import SparkSession, functions as F

TEKRAR = 5
DUZEN = {"once": "s3a://islenmis/olcum/kodek=zstd/", "sonra_gunluk": "s3a://islenmis/log/"}
spark = SparkSession.builder.appName("adim6-duzen-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
MAKINE = f"Spark {spark.version} local · {os.cpu_count()} çekirdek · driver {spark.conf.get('spark.driver.memory','?')}"

def klasor(uri):
    p = jvm.org.apache.hadoop.fs.Path(uri); it = p.getFileSystem(hconf).listFiles(p, True); n = b = 0
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(".parquet"):
            n += 1; b += f.getLen()
    return n, b

def sorgu(df):
    return (df.withColumn("saat", F.hour("olay_zamani")).groupBy("saat")
              .agg(F.count("*").alias("istek"), F.avg((F.col("durum") >= 500).cast("int")).alias("oran_5xx"))
              .orderBy("saat"))

sure = {k: [] for k in DUZEN}
for _ in range(TEKRAR):
    for k, uri in DUZEN.items():
        t0 = time.time(); sorgu(spark.read.parquet(uri)).collect(); sure[k].append(time.time() - t0)

satirlar = []
for k, uri in DUZEN.items():
    n, b = klasor(uri)
    satir = spark.read.parquet(uri).count()
    for ad, d, birim, nasil in [
        (f"duzen_{k}_dosya_sayisi", n, "adet", uri),
        (f"duzen_{k}_ortalama_dosya", round(b / n / 1024 / 1024, 2), "MiB", "toplam ÷ dosya sayısı"),
        (f"duzen_{k}_satir", satir, "adet", "count() · dropDuplicates sonrası"),
        (f"duzen_{k}_sorgu_medyan", round(statistics.median(sure[k]), 2), "s",
         f"zstd · {TEKRAR} tekrar dönüşümlü: " + ", ".join(f"{s:.2f}" for s in sure[k]))]:
        satirlar.append([ad, d, birim, f"{nasil} · 3 M olay · {MAKINE}"]); print(f"  {ad:<34} {d:>12} {birim}")
with open("/kit/kanit/adim6_duzen.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f); w.writerow(["ad", "deger", "birim", "nasil_olculdu"]); w.writerows(satirlar)
print("✓ kanit/adim6_duzen.csv yazıldı"); spark.stop()
