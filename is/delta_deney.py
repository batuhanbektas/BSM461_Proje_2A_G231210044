# -*- coding: utf-8 -*-
"""Adım 10 · Z7 — Delta tablosuna ikinci yazma (yeni gün), DESCRIBE HISTORY, zaman yolculuğu, RESTORE.

Önkoşul: is/toplu_is.py --sablon log çalışmış olmalı (s3a://tablolar/log, 14 gün).
Çalıştırma:
  # 1) Yeni gün (2026-12-04): --ekle ŞART — yoksa üretici s3://ham/log/ altındaki 14 günü siler
  docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --toplu 200000 --gun 1 --bitis 2026-12-05 --ekle
  # 2) Bu betik
  docker compose exec spark spark-submit is/delta_deney.py

Ne yapar:
  0. Üreticinin s3://ham/log/tarih=2026-12-04/ altına yazdığı günü s3://ham/log_yeni_gun/ altına taşır
     → toplu_is.py'nin girdisi 14 gün kalır, önceki adımların sayıları değişmez.
  1. Yeni günü toplu_is.py ile aynı temizlikle (elle şema, olay_zamani boş olanı at, tekrarı at, ip → ip_takma)
     tabloya EKLER (append).
  2. DESCRIBE HISTORY → kanit/delta-gecmis.txt
  3. versionAsOf ile eklemeden önceki sürümü ve son sürümü okur, gün ve satır sayılarını karşılaştırır.
  4. RESTORE TABLE … TO VERSION AS OF (eklemeden önceki sürüm) → tablo yine 14 gün; sonraki adımların ölçümleri
     14 günlük tabloyla yapıldığı için. Eklenen sürüm geçmişte kalır, zaman yolculuğuyla hâlâ okunabilir.
Sonuç: ekrana, kanit/adim10_delta.csv ve kanit/delta-gecmis.txt dosyalarına.
"""
import csv, os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from kvkk import takma_ad

TABLO = "s3a://tablolar/log"
YENI_GUN = "2026-12-04"
KAYNAK, HEDEF = f"s3a://ham/log/tarih={YENI_GUN}", f"s3a://ham/log_yeni_gun/tarih={YENI_GUN}"

spark = SparkSession.builder.appName("adim10-delta-deney").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")          # toplu_is.py ile aynı (Adım 6 kararı)
MAKINE = f"Spark {spark.version} local · Delta 3.2.1 · {os.cpu_count()} çekirdek · driver {spark.conf.get('spark.driver.memory', '?')}"
VERI = "grup G231210044 · 14 gün (--bitis 2026-12-04) + yeni gün 2026-12-04 (200.000 olay, --bitis 2026-12-05 --ekle)"
satirlar = []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<36} {deger:>12} {birim}")


# ── 0. Yeni günü ham/log'un dışına taşı ────────────────────────────────────
jvm = spark._jvm
conf = spark._jsc.hadoopConfiguration()
yol = lambda s: jvm.org.apache.hadoop.fs.Path(s)
fs = yol(KAYNAK).getFileSystem(conf)
if fs.exists(yol(KAYNAK)):
    fs.mkdirs(yol(HEDEF).getParent())
    if fs.exists(yol(HEDEF)):
        fs.delete(yol(HEDEF), True)
    fs.rename(yol(KAYNAK), yol(HEDEF))
    print(f"✓ {KAYNAK} → {HEDEF} (toplu_is.py'nin girdisi 14 gün kalsın)")
assert fs.exists(yol(HEDEF)), f"{HEDEF} yok — önce üreticiyi --ekle ile çalıştırın (docstring)"

# ── 1. İkinci yazma: yeni günü ekle ────────────────────────────────────────
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
v_once = gecmis.agg(F.max("version")).first()[0]
SEMA = StructType([
    StructField("olay_zamani", StringType()), StructField("ip", StringType()),
    StructField("yontem", StringType()), StructField("yol", StringType()),
    StructField("durum", LongType()), StructField("bayt", LongType()),
    StructField("sure_ms", DoubleType()), StructField("ajan", StringType())])
yeni = (spark.read.schema(SEMA).json(HEDEF)
             .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
             .withColumn("tarih", F.to_date("olay_zamani")))
ham_n = yeni.count()
yeni = yeni.dropna(subset=["olay_zamani"]).dropDuplicates()
# toplu_is.py ile aynı KVKK adımı: ham IP tabloya girmez (aynı tuz → aynı takma ad; Delta şeması da bunu zorlar)
yeni = yeni.select("olay_zamani", takma_ad("ip").alias("ip_takma"), "yontem", "yol", "durum", "bayt", "sure_ms",
                   "ajan", "tarih").repartition("tarih")
t0 = time.time()
yeni.write.format("delta").mode("append").partitionBy("tarih").save(TABLO)
sure_ekle = time.time() - t0
v_sonra = v_once + 1

# ── 2. DESCRIBE HISTORY ────────────────────────────────────────────────────
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
ekleme = gecmis.filter(F.col("version") == v_sonra).first()
assert ekleme["operation"] == "WRITE" and ekleme["operationParameters"]["mode"] == "Append", ekleme

# ── 3. Zaman yolculuğu ─────────────────────────────────────────────────────
def oku(v):
    df = spark.read.format("delta").option("versionAsOf", v).load(TABLO)
    return df.count(), df.select("tarih").distinct().count(), str(df.agg(F.max("tarih")).first()[0])


once_n, once_gun, once_son = oku(v_once)
sonra_n, sonra_gun, sonra_son = oku(v_sonra)
zaman_once = gecmis.filter(F.col("version") == v_once).first()["timestamp"]
ts_n = spark.read.format("delta").option("timestampAsOf", str(zaman_once)).load(TABLO).count()
assert sonra_n - once_n == int(ekleme["operationMetrics"]["numOutputRows"]), "sürüm farkı eklenen satırla tutmuyor"
assert ts_n == once_n, "timestampAsOf ile versionAsOf aynı sürümü vermedi"

kaydet("delta_surum_once", v_once, "sürüm", "DESCRIBE HISTORY · eklemeden önceki son sürüm (önceki sürümler toplu_is.py overwrite'ları)")
kaydet("delta_ekleme_ham_satir", ham_n, "adet", f"yeni gün JSON satırı ({HEDEF})")
kaydet("delta_ekleme_satir", int(ekleme["operationMetrics"]["numOutputRows"]), "adet",
       "DESCRIBE HISTORY operationMetrics.numOutputRows · olay_zamani boş + tekrar atıldıktan sonra")
kaydet("delta_ekleme_dosya", int(ekleme["operationMetrics"]["numFiles"]), "adet",
       "operationMetrics.numFiles · yalnızca tarih=2026-12-04 bölümüne yeni dosya; eski 14 günün dosyalarına dokunulmadı")
kaydet("delta_ekleme_suresi", round(sure_ekle, 2), "s", "append, tek ölçüm")
kaydet("delta_surum_sonra", v_sonra, "sürüm", "DESCRIBE HISTORY · operation WRITE, mode Append")
kaydet("delta_v_once_satir", once_n, "adet", f"versionAsOf {v_once} · count() · {once_gun} gün · son gün {once_son}")
kaydet("delta_v_sonra_satir", sonra_n, "adet", f"versionAsOf {v_sonra} · count() · {sonra_gun} gün · son gün {sonra_son}")
kaydet("delta_v_once_gun", once_gun, "gün", f"versionAsOf {v_once} · farklı tarih sayısı")
kaydet("delta_v_sonra_gun", sonra_gun, "gün", f"versionAsOf {v_sonra} · farklı tarih sayısı")
kaydet("delta_timestampasof_satir", ts_n, "adet", f"timestampAsOf '{zaman_once}' (sürüm {v_once}'in zamanı) · count()")

# ── 4. RESTORE ─────────────────────────────────────────────────────────────
rs = spark.sql(f"RESTORE TABLE delta.`{TABLO}` TO VERSION AS OF {v_once}").first().asDict()
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
v_restore = gecmis.agg(F.max("version")).first()[0]
son = spark.read.format("delta").load(TABLO)
kaydet("delta_restore_surum", v_restore, "sürüm", f"RESTORE TABLE TO VERSION AS OF {v_once} · yeni bir sürüm olarak")
kaydet("delta_restore_kaldirilan_dosya", int(rs["num_removed_files"]), "adet", "RESTORE çıktısı num_removed_files (eklenen günün dosyaları)")
kaydet("delta_restore_sonra_satir", son.count(), "adet", f"son sürüm ({v_restore}) count() · {son.select('tarih').distinct().count()} gün")
kaydet("delta_restore_sonra_v_sonra_satir", oku(v_sonra)[0], "adet", f"RESTORE'dan sonra versionAsOf {v_sonra} hâlâ okunuyor")

with open("/kit/kanit/delta-gecmis.txt", "w", encoding="utf-8") as f:
    f.write(f"# delta_deney.py · DESCRIBE HISTORY delta.`{TABLO}` · {time.strftime('%Y-%m-%d %H:%M:%S')} UTC\n")
    f.write(gecmis.select("version", "timestamp", "operation",
                          F.col("operationParameters").cast("string").alias("parametreler"),
                          F.col("operationMetrics.numOutputRows").alias("yazilan_satir"),
                          F.col("operationMetrics.numFiles").alias("dosya"))
                  .orderBy("version")._jdf.showString(50, 0, False))
gecmis.select("version", "timestamp", "operation").orderBy("version").show(truncate=False)
with open("/kit/kanit/adim10_delta.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("✓ kanit/adim10_delta.csv · kanit/delta-gecmis.txt yazıldı")
spark.stop()
