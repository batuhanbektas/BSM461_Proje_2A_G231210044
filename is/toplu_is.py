# -*- coding: utf-8 -*-
"""TOPLU HAT İSKELETİ — ham JSON (S3) → Parquet → Delta tablosu → sorgu.

Çalıştırma (önce toplu veri üretin):
  docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log --toplu 500000
  docker compose exec spark spark-submit is/toplu_is.py --sablon log

Bu dosya ÇALIŞIR hâlde gelir; ama projeniz değildir. "TODO" ile işaretli yerleri kendi şablonunuza
göre değiştirmeniz ve her kararınızı raporda gerekçelendirmeniz beklenir.
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, çarpıklık) · H9 (tablo biçimi)
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# KARAR (Adım 6, Z2): Parquet kodeği zstd. snappy 51,5 MiB · zstd 42,6 MiB · gzip 42,3 MiB (3 M olay);
#   okuma süreleri 0,54–0,82 s ile ayırt edilemedi → boyuttaki %17 kazanç belirleyici. kanit/olcumler.csv
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")   # Parquet ve Delta yazımlarının ikisi de

HAM = f"s3a://ham/{a.sablon}/"
PARQUET = f"s3a://islenmis/{a.sablon}/"
TABLO = f"s3a://tablolar/{a.sablon}"

# ── 1. Ham veriyi oku ──────────────────────────────────────────────────────
t0 = time.time()
# KARAR (Adım 6, Z2): şema elle veriliyor — çıkarım her çalıştırmada 4,57 s ek okuma yapıyordu (json_sema_cikarim_suresi)
SEMA = {"log": StructType([
    StructField("olay_zamani", StringType()), StructField("ip", StringType()),
    StructField("yontem", StringType()), StructField("yol", StringType()),
    StructField("durum", LongType()), StructField("bayt", LongType()),
    StructField("sure_ms", DoubleType()), StructField("ajan", StringType())])}
ham = spark.read.schema(SEMA[a.sablon]).json(HAM) if a.sablon in SEMA else spark.read.json(HAM)
ham = ham.withColumn("olay_zamani", F.to_timestamp("olay_zamani")) \
         .withColumn("tarih", F.to_date("olay_zamani"))
print(f"ham satır: {ham.count():,}   ({time.time()-t0:.1f} s)")

# ── 2. Temizle ─────────────────────────────────────────────────────────────
# TODO (Z10, H4–H7): kirli kayıtlar var (eksik alan, boş değer, tekrar eden olay). Ne yapacaksınız —
#             atmak mı, düzeltmek mi, ayrı bir tabloya almak mı? Kaç kayıt etkilendi? Raporda yazın.
temiz = ham.dropna(subset=["olay_zamani"]).dropDuplicates()
# KARAR (Adım 6, Z4): günde 1 dosya. Önce 8 görev × 14 gün = 112 dosya, ortalama 0,47 MiB (küçük dosya).
#   repartition("tarih") her günü tek göreve toplar → tarih=… başına 1 dosya; gün budaması korunur.
temiz = temiz.repartition("tarih")

# ── 3. Parquet olarak yaz ──────────────────────────────────────────────────
# TODO (H2, H9): hangi sütuna göre bölümlüyorsunuz, neden? Kaç dosya oluştu (küçük dosya problemi, H4)?
t0 = time.time()
temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
print(f"Parquet yazıldı: {PARQUET}   ({time.time()-t0:.1f} s)")

# ── 4. Delta tablosu ───────────────────────────────────────────────────────
# TODO (H9): tabloya ikinci bir yazma (ör. düzeltme ya da yeni gün) yapın ve zaman yolculuğuyla
#            eski sürümü okuyun. Atomik commit'in sizi hangi hatadan koruduğunu raporda anlatın.
temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
print("Delta sürümleri:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

# ── 5. Bir analiz sorgusu ve fiziksel planı ────────────────────────────────
tablo = spark.read.format("delta").load(TABLO)
ANAHTAR = {"log": "ip", "satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]
# DÜZELTME (Adım 7): "son 3 gün" kitte current_date()'e bağlıydı. Veri 2026-12-03'te bitiyor (--bitis 2026-12-04);
#   2026-12-05'te çalışınca 2 gün, 2026-12-07'den sonra 0 gün yakalıyordu. Artık verinin son gününe bağlı:
#   SON_GUN − 2 … SON_GUN = 3 gün (Adım 6'daki explain'le aynı aralık: 2026-12-01 … 2026-12-03).
SON_GUN = tablo.agg(F.max("tarih")).first()[0]
SON3 = F.col("tarih") >= F.date_sub(F.lit(SON_GUN), 2)
print(f"son 3 gün: {SON_GUN} dahil geriye 3 gün")

# TODO (H6–H7): bu sorguyu kendi sorunuzla değiştirin. explain() çıktısını raporda satır satır
#               yorumlayın: hangi aşamalar var, shuffle nerede, hangi filtre aşağı itildi (pushdown)?
sorgu = (tablo.filter(SON3)
              .groupBy(ANAHTAR).count()
              .orderBy(F.desc("count")))
sorgu.explain(mode="formatted")
t0 = time.time()
sorgu.show(10, truncate=False)
print(f"sorgu süresi: {time.time()-t0:.2f} s")

# ── 6. Çarpıklık kontrolü (H3, H7) ─────────────────────────────────────────
# En büyük anahtar toplamın yüzde kaçı? Bölümlere eşit dağılıyor mu? (en dolu ÷ ortalama)
# DÜZELTME: kitte payda tüm tabloydu (14 gün), pay ise son 3 günün sayımıydı → %5,9 yanlış çıkıyordu.
toplam = tablo.filter(SON3).count()
en_buyuk = sorgu.first()["count"]
print(f"en büyük anahtarın payı: %{100*en_buyuk/toplam:.1f}   (ideal dağılımda her anahtar eşit pay alırdı)")
# TODO (H7): bu anahtara göre join ya da groupBy yapan bir işte ne olur? Spark UI'da (localhost:4040)
#            görev sürelerine bakın; gerekiyorsa tuzlama uygulayıp ÖNCE/SONRA süresini ölçün.

spark.stop()
