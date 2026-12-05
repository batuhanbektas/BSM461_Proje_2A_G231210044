# -*- coding: utf-8 -*-
"""TOPLU HAT — ham JSON (S3) → temizle → Parquet → Delta tablosu → iki toplu soru (join + toplama).

Çalıştırma (önce toplu veri üretin, KITTEN_DEGISIKLIKLER.md §2):
  docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --toplu 3000000 --gun 14 --bitis 2026-12-04
  docker compose exec spark spark-submit is/toplu_is.py --sablon log
  (Spark UI görüntüsü için iş sonunda bekletmek: ... --ui-bekle 180 → http://localhost:4040)

Toplu sorular (rapor/adim3-4.md):
  Soru 3 — Günün saatine göre trafik ve hata deseni (saat başına istek ve 5xx oranı, Türkiye saati)
  Soru 4 — Bot trafiğinin oranı ülke ve kurum türüne göre (ajan = Googlebot/curl · ip_bilgisi.csv ile join)
  IP özeti  — servis deposu için IP başına özet (Adım 9, araclar/servis_yukle.py MongoDB'ye yükler)
Çıktılar: s3a://islenmis/sonuc/{soru3,soru4}/ (Parquet) · analiz/sonuc/*.csv (grafikler için, küçük)
          s3a://islenmis/sonuc/ip_ozet/ (Parquet, IP tuzlu hash'li — IP_TUZ ortam değişkeni)
          kanit/explain-1.txt (soru 4) · kanit/explain-2.txt (soru 3)
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, çarpıklık) · H9 (tablo biçimi)
"""
import argparse, csv, hashlib, hmac, os, time
from functools import reduce
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI açık kalsın diye kaç saniye beklensin")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# KARAR (Adım 6, Z2): Parquet kodeği zstd. snappy 51,5 MiB · zstd 42,6 MiB · gzip 42,3 MiB (3 M olay);
#   okuma süreleri 0,54–0,82 s ile ayırt edilemedi → boyuttaki %17 kazanç belirleyici. kanit/olcumler.csv
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")   # Parquet ve Delta yazımlarının ikisi de

HAM = f"s3a://ham/{a.sablon}/"
PARQUET = f"s3a://islenmis/{a.sablon}/"
TABLO = f"s3a://tablolar/{a.sablon}"
KIRLI = f"s3a://tablolar/{a.sablon}_kirli"
SONUC = f"s3a://islenmis/sonuc/"
YEREL = "/kit/analiz/sonuc"                 # repo kökü kapsayıcıda /kit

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
# KARAR (Adım 8, Z10): tekrarlar atılıyor (5.961, birebir aynı satır); olay_zamani boş olan atılıyor (0 satır).
#   Başka bir alanı boş satırlar (5.983, %0,2) ATILMIYOR: her birinde yalnızca bir alan boş, geri kalanı geçerli bir
#   istek — atılsaydı soru 3'ün istek sayısı eksilirdi. Her sorgu yalnızca kendi kullandığı alanın boş olduğu satırı
#   dışarıda bırakıyor (soru 3: durum · soru 4: ip, ajan). Kirli satırların kopyası karantina tablosuna yazılıyor
#   (hangi alanın boş olduğuyla) → kaynağa geri bildirim için. Sayılar: kanit/olcumler.csv (kirli_*).
temiz = ham.dropna(subset=["olay_zamani"]).dropDuplicates()
# KARAR (Adım 6, Z4): günde 1 dosya. Önce 8 görev × 14 gün = 112 dosya, ortalama 0,47 MiB (küçük dosya).
#   repartition("tarih") her günü tek göreve toplar → tarih=… başına 1 dosya; gün budaması korunur.
temiz = temiz.repartition("tarih")

# ── 3. Parquet olarak yaz ──────────────────────────────────────────────────
t0 = time.time()
temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
print(f"Parquet yazıldı: {PARQUET}   ({time.time()-t0:.1f} s)")

# ── 4. Delta tablosu ───────────────────────────────────────────────────────
# KARAR (Adım 10, Z7): toplu çıktı Delta tablosu. İkinci yazma (yeni gün), zaman yolculuğu ve RESTORE:
#   is/delta_deney.py · yarıda kesme deneyi (Delta ↔ çıplak Parquet): is/kesme_deneyi.sh · rapor/adim10-delta.md
temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
print("Delta sürümleri:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)
tablo = spark.read.format("delta").load(TABLO)

ALANLAR = ["ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
kirli = (tablo.filter(reduce(lambda x, y: x | y, [F.col(c).isNull() for c in ALANLAR]))
              .withColumn("bos_alanlar", F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c)) for c in ALANLAR])))
kirli.write.format("delta").mode("overwrite").save(KIRLI)          # Delta'dan okunuyor: JSON yeniden işlenmiyor
print(f"karantina: {spark.read.format('delta').load(KIRLI).count():,} kirli satır → {KIRLI}")

# ── 5. İki toplu soru ──────────────────────────────────────────────────────
ipb = spark.read.option("header", True).csv(f"s3a://ham/boyut/{a.sablon}/ip_bilgisi.csv")
TR = F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")       # site Türkiye'de; olay_zamani UTC
BOT = F.col("ajan").rlike("^(Googlebot|curl)")

# Soru 3: tarih × saat başına istek ve 5xx. Saatlik ortalama ve gün-saat ısı haritası analiz/'de bundan çıkıyor.
#   istek = bütün satırlar; 5xx oranının paydası yalnızca durum'u dolu satırlar (count("durum") boşları saymaz).
soru3 = (tablo.withColumn("tr_tarih", F.to_date(TR)).withColumn("tr_saat", F.hour(TR))
              .groupBy("tr_tarih", "tr_saat")
              .agg(F.count("*").alias("istek"),
                   F.count("durum").alias("durumlu"),
                   F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"))
              .orderBy("tr_tarih", "tr_saat"))

# Soru 4: bot oranı ülke ve kurum türüne göre.
# KARAR (Adım 7→8, Z5): boyut tablosu broadcast ediliyor (2.000 satır). Adım 7: broadcast 0,50 s · sort-merge 0,92 s;
#   olay tarafı ip'ye göre shuffle edilmediği için sıcak IP (%27,8) tek göreve yığılmıyor. Ölçüm: is/performans_olcum.py
soru4 = (tablo.filter(F.col("ip").isNotNull() & F.col("ajan").isNotNull())
              .join(F.broadcast(ipb), "ip")
              .groupBy("ulke", "kurum_turu")
              .agg(F.count("*").alias("istek"),
                   F.sum(BOT.cast("int")).alias("bot_istek"),
                   F.countDistinct("ip").alias("ip_sayisi"))
              .orderBy(F.desc("istek")))

# IP özeti (Adım 9, Z6): servis deposundaki ip_ozet koleksiyonunun kaynağı — IP başına toplamlar, ülke/kurum ve
#   Türkiye takvim günü başına istek dizisi (en çok 15 gün → belgeye gömülebilecek kadar küçük).
# KARAR (Adım 3-4 KVKK notu → Adım 9): işlenmiş katmana ham IP yazılmıyor; join'den SONRA HMAC-SHA256(IP_TUZ) ile
#   takma ada çevriliyor. Tuz depoda değil, ortam değişkeninde: docker compose exec -e IP_TUZ=… spark spark-submit …
TUZ = os.environ.get("IP_TUZ")
if not TUZ:
    TUZ = "gelistirme-tuzu"
    print("UYARI: IP_TUZ verilmedi, geliştirme tuzu kullanılıyor — gerçek sistemde gizli bir tuz verin")


@F.udf("string")
def ip_takma(ip):
    return hmac.new(TUZ.encode(), ip.encode(), hashlib.sha256).hexdigest()


gunluk_ip = (tablo.filter(F.col("ip").isNotNull())
                  .withColumn("tr_tarih", F.to_date(TR))
                  .groupBy("ip", "tr_tarih")
                  .agg(F.count("*").alias("istek"),
                       F.count("durum").alias("durumlu"),
                       F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"),
                       F.sum(BOT.cast("int")).alias("bot_istek"),
                       F.min("olay_zamani").alias("ilk"), F.max("olay_zamani").alias("son")))
ip_ozet = (gunluk_ip.groupBy("ip")
                    .agg(F.sum("istek").alias("istek"), F.sum("durumlu").alias("durumlu"),
                         F.sum("hata_5xx").alias("hata_5xx"), F.sum("bot_istek").alias("bot_istek"),
                         F.min("ilk").alias("ilk_gorulme"), F.max("son").alias("son_gorulme"),
                         F.sort_array(F.collect_list(F.struct("tr_tarih", "istek", "hata_5xx"))).alias("gunluk"))
                    .join(F.broadcast(ipb), "ip", "left")                  # 2.000 IP'lik özet, birkaç saniye
                    .withColumn("ip_hash", ip_takma("ip")).drop("ip"))


def plan(df):
    return df._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))


for ad, df, dosya in [("soru 4", soru4, "explain-1.txt"), ("soru 3", soru3, "explain-2.txt")]:
    with open(f"/kit/kanit/{dosya}", "w", encoding="utf-8") as f:
        f.write(f"# toplu_is.py · {ad} · Delta s3a://tablolar/log · 3 M olay / 14 gün (--bitis 2026-12-04)\n{plan(df)}")
    print(f"✓ kanit/{dosya} ({ad} planı)")

os.makedirs(YEREL, exist_ok=True)
for ad, df in [("soru3", soru3), ("soru4", soru4)]:
    t0 = time.time()
    satirlar = df.collect()
    sure = time.time() - t0
    spark.createDataFrame(satirlar, df.schema).coalesce(1).write.mode("overwrite").parquet(f"{SONUC}{ad}/")
    with open(f"{YEREL}/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([[str(v) for v in r] for r in satirlar])
    print(f"{ad}: {len(satirlar)} satır · sorgu {sure:.2f} s → {SONUC}{ad}/ · analiz/sonuc/{ad}.csv")
spark.createDataFrame(soru4.collect(), soru4.schema).show(20, truncate=False)
t0 = time.time()
ip_ozet.coalesce(1).write.mode("overwrite").parquet(f"{SONUC}ip_ozet/")   # analiz/'e yazılmıyor (yalnızca servis için)
print(f"ip_ozet: {spark.read.parquet(f'{SONUC}ip_ozet/').count():,} IP · {time.time()-t0:.2f} s → {SONUC}ip_ozet/")

# ── 6. Çarpıklık kontrolü (H3, H7) ─────────────────────────────────────────
# DÜZELTME (Adım 7): "son 3 gün" kitte current_date()'e bağlıydı. Veri 2026-12-03'te bitiyor (--bitis 2026-12-04);
#   artık verinin son gününe bağlı: SON_GUN − 2 … SON_GUN (Adım 6'daki explain'le aynı aralık: 2026-12-01 … 12-03).
SON_GUN = tablo.agg(F.max("tarih")).first()[0]
SON3 = F.col("tarih") >= F.date_sub(F.lit(SON_GUN), 2)
# DÜZELTME: kitte payda tüm tabloydu (14 gün), pay ise son 3 günün sayımıydı → %5,9 yanlış çıkıyordu.
toplam = tablo.filter(SON3).count()
en_buyuk = tablo.filter(SON3).groupBy("ip").count().agg(F.max("count")).first()[0]
print(f"son 3 gün ({SON_GUN} dahil): en büyük IP'nin payı %{100*en_buyuk/toplam:.1f} · ayrıntı: is/bolum_olcum.py (Adım 7)")

if a.ui_bekle:
    print(f"Spark UI açık: http://localhost:4040 · {a.ui_bekle} s bekleniyor")
    time.sleep(a.ui_bekle)
spark.stop()
