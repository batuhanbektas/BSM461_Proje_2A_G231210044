# -*- coding: utf-8 -*-
"""Adım 6 ölçümleri · Z2 (dosya biçimi), Z4 (nesne deposu), Z10 (kirli veri sayımı)

Önkoşul: uretici.py --toplu 3000000 --gun 14 ve is/toplu_is.py --sablon log bir kez çalışmış olmalı
(s3a://ham/log/ JSON). Parquet'in "önce" hâli (kitin toplu iş düzeni) bu betikte yeniden üretilir.

Çalıştırma:
  docker compose exec spark spark-submit is/bicim_olcum.py

Ölçtükleri:
  1. JSON ve Parquet toplam boyutu, dosya sayısı, ortalama dosya boyutu
  2. JSON şema çıkarımının maliyeti (elle şema verince ne kazanıyoruz)
  3. Aynı sorgu JSON ve Parquet'te (3 tekrar, medyan)
  4. Parquet snappy / zstd / gzip: boyut, yazma süresi, aynı sorgunun okuma süresi (3 tekrar)
  5. Kirli kayıt: eksik alan, boş (null) değer, birebir tekrar eden satır
Sonuç: ekrana ve kanit/adim6_olcum.csv dosyasına (olcumler.csv ile aynı sütunlar).
"""
import os, time, statistics, csv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from kvkk import takma_ad

TEKRAR = 3
HAM = "s3a://ham/log/"
OLCUM = "s3a://islenmis/olcum/"
# Adım 6'nın "önce"si kitin ilk toplu_is.py düzeni: tekrar atılmış, snappy (Spark varsayılanı), partitionBy(tarih),
#   görev başına dosya. toplu_is.py artık zstd + günde 1 dosya yazdığı için (Adım 6 kararları) bu düzen ölçümden önce
#   burada yeniden üretiliyor. KVKK: ip, toplu_is.py'deki gibi takma ada çevrili (işlenmiş katmanda ham IP yok).
PARQUET = f"{OLCUM}kit_snappy/"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
SEMA = StructType([
    StructField("olay_zamani", StringType()), StructField("ip", StringType()),
    StructField("yontem", StringType()), StructField("yol", StringType()),
    StructField("durum", LongType()), StructField("bayt", LongType()),
    StructField("sure_ms", DoubleType()), StructField("ajan", StringType()),
])

spark = SparkSession.builder.appName("adim6-bicim-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()

satirlar = []
MAKINE = (f"Spark {spark.version} local · {os.cpu_count()} çekirdek · driver "
          f"{spark.conf.get('spark.driver.memory', '?')} · shuffle.partitions "
          f"{spark.conf.get('spark.sql.shuffle.partitions')}")
VERI = "3.000.000 olay · 14 gün · grup G231210044"


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<38} {deger:>14} {birim}")


def klasor(uri, uzanti):
    """Klasördeki veri dosyalarının sayısı ve toplam boyutu (_SUCCESS, _delta_log vb. hariç)."""
    p = jvm.org.apache.hadoop.fs.Path(uri)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    n, b = 0, 0
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(uzanti):
            n += 1
            b += f.getLen()
    return n, b


def sorgu(df):
    """Toplu soru 3'ün çekirdeği: günün saatine göre istek sayısı ve 5xx oranı."""
    return (df.withColumn("saat", F.hour("olay_zamani"))
              .groupBy("saat")
              .agg(F.count("*").alias("istek"),
                   F.avg((F.col("durum") >= 500).cast("int")).alias("oran_5xx"))
              .orderBy("saat"))


def sure_olc(df_fn):
    sureler = []
    for _ in range(TEKRAR):
        t0 = time.time()
        sorgu(df_fn()).collect()
        sureler.append(time.time() - t0)
    return sureler


def json_df():
    return spark.read.schema(SEMA).json(HAM).withColumn("olay_zamani", F.to_timestamp("olay_zamani"))


def mb(b):
    return round(b / 1024 / 1024, 1)


print(f"\n{MAKINE}\n")
(json_df().withColumn("tarih", F.to_date("olay_zamani")).dropna(subset=["olay_zamani"]).dropDuplicates()
          .select("olay_zamani", takma_ad("ip").alias("ip_takma"), "yontem", "yol", "durum", "bayt", "sure_ms", "ajan", "tarih")
          .write.mode("overwrite").option("compression", "snappy").partitionBy("tarih").parquet(PARQUET))

# ── 1. Boyut ve dosya sayısı ──────────────────────────────────────────────
print("[1] Boyut ve dosya sayısı")
jn, jb = klasor(HAM, ".jsonl")
pn, pb = klasor(PARQUET, ".parquet")
kaydet("json_toplam_boyut", mb(jb), "MiB", f"s3a://ham/log/ · {jn} .jsonl dosyası")
kaydet("json_dosya_sayisi", jn, "adet", "s3a://ham/log/ · günde 1 dosya")
kaydet("parquet_snappy_toplam_boyut", mb(pb), "MiB", f"{PARQUET} · kitin toplu iş düzeni (snappy, görev başına dosya) · partitionBy(tarih)")
kaydet("parquet_dosya_sayisi", pn, "adet", f"{PARQUET} · partitionBy(tarih)")
kaydet("parquet_ortalama_dosya_boyutu", round(mb(pb) / max(pn, 1), 2), "MiB", "toplam ÷ dosya sayısı")
kaydet("json_parquet_boyut_orani", round(jb / max(pb, 1), 2), "kat", "JSON boyutu ÷ Parquet (snappy) boyutu")

# ── 2. Şema çıkarımının maliyeti ──────────────────────────────────────────
print("\n[2] Şema çıkarımı")
t0 = time.time()
spark.read.json(HAM).schema
kaydet("json_sema_cikarim_suresi", round(time.time() - t0, 2), "s", "spark.read.json(HAM) şemasız · tek ölçüm · bu süre elle şema verince hiç harcanmaz")

# ── 3. Aynı sorgu JSON ve Parquet'te ──────────────────────────────────────
print("\n[3] Aynı sorgu (saate göre istek + 5xx oranı), " + f"{TEKRAR} tekrar")
sj = sure_olc(json_df)
sp = sure_olc(lambda: spark.read.parquet(PARQUET))
kaydet("sorgu_suresi_json_medyan", round(statistics.median(sj), 2), "s",
       f"elle şema · {TEKRAR} tekrar: " + ", ".join(f"{s:.2f}" for s in sj))
kaydet("sorgu_suresi_parquet_medyan", round(statistics.median(sp), 2), "s",
       f"snappy · {TEKRAR} tekrar: " + ", ".join(f"{s:.2f}" for s in sp))
kaydet("sorgu_hizlanma_json_parquet", round(statistics.median(sj) / statistics.median(sp), 2), "kat",
       "JSON medyan ÷ Parquet medyan")

# ── 4. Üç kodek ───────────────────────────────────────────────────────────
print(f"\n[4] Kodekler (kaynak: {PARQUET} · aynı satırlar · partitionBy(tarih))")
kaynak = spark.read.parquet(PARQUET)
for kodek in ["snappy", "zstd", "gzip"]:
    hedef = f"{OLCUM}kodek={kodek}/"
    t0 = time.time()
    kaynak.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(hedef)
    yaz = time.time() - t0
    n, b = klasor(hedef, ".parquet")
    sr = sure_olc(lambda h=hedef: spark.read.parquet(h))
    kaydet(f"parquet_{kodek}_boyut", mb(b), "MiB", f"{hedef} · {n} dosya")
    kaydet(f"parquet_{kodek}_yazma_suresi", round(yaz, 2), "s", "tek ölçüm")
    kaydet(f"parquet_{kodek}_sorgu_medyan", round(statistics.median(sr), 2), "s",
           f"{TEKRAR} tekrar: " + ", ".join(f"{s:.2f}" for s in sr))

# ── 5. Kirli kayıt (ham satır metninden) ──────────────────────────────────
print("\n[5] Kirli kayıt ve tekrar (ham JSON satırları)")
ham = spark.read.text(HAM).select("value")
ifadeler = [F.count("*").alias("toplam")]
for a in ALANLAR:
    ifadeler.append(F.sum((F.instr("value", f'"{a}":') == 0).cast("int")).alias(f"eksik_{a}"))
    ifadeler.append(F.sum(F.col("value").rlike(f'"{a}":\\s*null').cast("int")).alias(f"bos_{a}"))
s = ham.agg(*ifadeler).first().asDict()
toplam = s["toplam"]
eksik = sum(s[f"eksik_{a}"] for a in ALANLAR)
bos = sum(s[f"bos_{a}"] for a in ALANLAR)
kirli_satir = ham.filter(
    F.greatest(*[(F.instr("value", f'"{a}":') == 0).cast("int") for a in ALANLAR],
               *[F.col("value").rlike(f'"{a}":\\s*null').cast("int") for a in ALANLAR]) == 1).count()
farkli = ham.distinct().count()
kaydet("ham_satir_sayisi", toplam, "adet", "spark.read.text(s3a://ham/log/)")
kaydet("kirli_eksik_alan", eksik, "adet", "anahtarı hiç olmayan alan sayısı (8 alan üzerinden)")
kaydet("kirli_bos_deger", bos, "adet", "değeri null olan alan sayısı")
kaydet("kirli_satir_sayisi", kirli_satir, "adet", "en az bir alanı eksik ya da null olan satır")
kaydet("kirli_satir_orani", round(100 * kirli_satir / toplam, 3), "%", "kirli satır ÷ toplam")
kaydet("tekrar_fazla_kopya", toplam - farkli, "adet", "toplam − birebir farklı satır (distinct)")
kaydet("tekrar_orani_toplu", round(100 * (toplam - farkli) / toplam, 3), "%", "fazla kopya ÷ toplam")
for a in ALANLAR:
    if s[f"eksik_{a}"] or s[f"bos_{a}"]:
        print(f"    {a:<12} eksik {s[f'eksik_{a}']:>5}   boş {s[f'bos_{a}']:>5}")

with open("/kit/kanit/adim6_olcum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("\n✓ kanit/adim6_olcum.csv yazıldı")
spark.stop()
