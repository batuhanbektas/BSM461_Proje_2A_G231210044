# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka → Spark Structured Streaming → pencereli sayım → çıktı (Adım 11, Z8).

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --hiz 300
  2) docker compose exec spark spark-submit is/akis_iskelet.py --sablon log                # konsol
     docker compose exec spark spark-submit is/akis_iskelet.py --sablon log --cikti s3     # Delta tabloları

Akış soruları (rapor/adim3-4.md):
  Soru 1 — Son 5 dakikada 5xx oranı eşiği aştı mı? Cevap en geç 5 sn'de (senaryo kartı) → sorgu "uyari"
  Soru 2 — Son 5 dakikada en yavaş yol hangisi (yol başına p95 sure_ms)?                  → sorgu "yol"
  Ek     — Dakika başına istek / 5xx sayımı (watermark ve yeniden başlatma deneyleri)      → sorgu "sayim"
Çıktı (--cikti s3): s3a://tablolar/akis/<ad>/{uyarilar,yol_p95,sayim}  ·  kalınan yer: /tmp/akis_checkpoint/<ad>/
İlerleme günlüğü (gecikme ölçümü için): /tmp/akis_ilerleme_<ad>.jsonl (kapsayıcıda) → is/akis_olcum.py okur
Deneyler: rapor/adim11-akis.md · bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka, ofset, teslim) · H11 (pencere, watermark)
"""
import argparse, json
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="konsol: ekrana yaz · s3: Delta tabloları s3a://tablolar/akis/<ad>/")
ap.add_argument("--konu", default=None, help="Kafka konusu (varsayılan şablonunki: web-loglari)")
ap.add_argument("--ad", default="akis", help="çalıştırmanın adı: tablo ve checkpoint yolları bununla ayrılır")
ap.add_argument("--watermark", default="10 minutes", help="geç veri için bekleme süresi")
ap.add_argument("--karsilastirma-wm", default=None,
                help="deney: ikinci bir sayım sorgusu bu watermark ile (ör. '2 minutes') → tablo sayim_karsilastirma")
ap.add_argument("--esik", type=float, default=0.20, help="soru 1: 5xx oranı eşiği")
ap.add_argument("--checkpoint", default="yerel", choices=["yerel", "s3"],
                help="yerel: /tmp/akis_checkpoint/<ad> (kapsayıcı diski) · s3: s3a://islenmis/_checkpoint/<ad>")
ap.add_argument("--durum-bolum", type=int, default=4, help="durum deposu bölüm sayısı (spark.sql.shuffle.partitions)")
a = ap.parse_args()

KONU = a.konu or {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]
SEMA = "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING"
assert a.sablon == "log", "bu iş şablon 1 (log) için yazıldı"
TABLO = f"s3a://tablolar/akis/{a.ad}"
# KARAR (Adım 11, Z8): checkpoint kapsayıcının yerel diskinde. S3'te (SeaweedFS) durum deposu her yığında bölüm başına
#   dosya yazıyor: uyarı yığını medyanı 6,5 s (4 bölüm) – 10,9 s (8 bölüm) → 5 s sınırı tutmuyor; yerelde 1,0 s.
#   Bedel: kapsayıcı silinirse checkpoint gider → iş en baştan (earliest) okur; MERGE üzerine yazdığı için sonuç yine
#   doğru, yalnızca yeniden hesaplanır (Kafka'nın saklama süresi içinde). Gerçek sistemde paylaşımlı/dayanıklı disk.
CHECKPOINT = f"s3a://islenmis/_checkpoint/{a.ad}" if a.checkpoint == "s3" else f"/tmp/akis_checkpoint/{a.ad}"

spark = SparkSession.builder.appName(f"akis-{a.ad}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", str(a.durum_bolum))   # checkpoint'e yazılır; sonradan değişmez
#   KARAR (Adım 11, Z8): 4 (toplu işin 8'i değil) — her durumlu işlem her yığında bölüm başına durum dosyası yazıyor;
#   saniyede 300 olayda 4 bölüm yetiyor. Ölçüm: kanit/olcumler.csv akis_onceki_*


# İlerleme günlüğü: her mikro-yığının süresi, girdi satırı, olay zamanı ve watermark (uyarı gecikmesi ölçümü)
class Gunluk(StreamingQueryListener):
    def __init__(self, yol):
        self.yol = yol

    def onQueryStarted(self, e): pass
    def onQueryIdle(self, e): pass
    def onQueryTerminated(self, e): pass

    def onQueryProgress(self, e):
        with open(self.yol, "a", encoding="utf-8") as f:
            f.write(e.progress.json.replace("\n", "") + "\n")


spark.streams.addListener(Gunluk(f"/tmp/akis_ilerleme_{a.ad}.jsonl"))

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
# KARAR (Adım 11, Z8): startingOffsets "earliest". İlk çalıştırmada konuda iş başlamadan önce birikmiş olaylar da
#   sayılsın (kayıp sınırı %1). Sonraki çalıştırmalarda bu ayar okunmaz: iş checkpoint'teki ofsetten devam eder.
# KARAR (Adım 11, Z8): konu web-loglari 4 bölüm, anahtar ip (kitteki üretici). Tek bölüm saniyede ~159 bin olay
#   taşıyor, tepe 600 olay/s → hız için 1 bölüm yeterdi. 4 bölüm: Spark 4 görevle okur; CRC32(ip) ile 2 ve 4
#   bölüm neredeyse eşit dengede (en dolu ÷ ortalama 1,54 ve 1,55), 4 iki kat paralellik veriyor. kanit/olcumler.csv kafka_*
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "earliest")
       .load())

olaylar = (ham.select(F.col("value").cast("string").alias("deger"),
                      F.col("timestamp").alias("islem_zamani"))                    # Kafka'ya ulaştığı an
              .withColumn("o", F.from_json("deger", SEMA))
              .select("deger", "islem_zamani", "o.*")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))           # olayın gerçekte olduğu an
              .withColumn("anahtar", F.xxhash64("deger")))                         # tekrar ayıklama anahtarı


def temiz(wm):
    """Watermark + tekrar ayıklama. Her sorgu kendi watermark'ıyla kurar (karşılaştırma deneyi için)."""
    # KARAR (Adım 11, Z8): watermark 10 dakika. Senaryo kartı: olayların %5'i en fazla 10 dk geç; kayıp sınırı %1.
    #   Üretici gecikmeyi 30 s – 10 dk arasında düzgün dağıtıyor → %1 sınırı için watermark ≥ ~8 dk gerekirdi (hesap);
    #   10 dk ile kartın en geç olayı da sayılıyor. Bedel: pencerenin KESİN sonucu ve durum belleği 10 dk tutuluyor.
    #   Uyarı (soru 1) bundan beklemiyor: update kipi açık pencerenin ara sonucunu her tetikte yazıyor.
    #   2 dakika (iskeletin varsayılanı) ile karşılaştırma: --karsilastirma-wm, sonuç rapor/adim11-akis.md
    # KARAR (Adım 11, Z8): üretici olayların %0,2'sini birebir iki kez gönderiyor (olay kimliği yok). Aynı mesaj
    #   watermark süresi içinde bir kez sayılır: dropDuplicatesWithinWatermark(mesajın xxhash64'ü).
    return olaylar.withWatermark("olay_zamani", wm).dropDuplicatesWithinWatermark(["anahtar"])


# ── 2. Pencereler ──────────────────────────────────────────────────────────
# KARAR (Adım 11, Z8): soru 1 ve 2 "son 5 dakika" → 5 dk kayan pencere, 1 dk kayma (her dakika son 5 dk'nın sonucu).
#   Sabit 5 dk pencere 5 dakikada bir cevap verirdi; oturum penceresi kullanıcı oturumu için, burada anlamsız.
#   Sayım için 1 dk sabit pencere: her olay tek pencerede → toplamlar doğrudan karşılaştırılabilir.
UYARI = (temiz(a.watermark)
         .groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("p"))
         .agg(F.count("*").alias("istek"), F.count("durum").alias("durumlu"),
              F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx")))
YOL = (temiz(a.watermark).filter(F.col("yol").isNotNull() & F.col("sure_ms").isNotNull())
       .groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("p"), "yol")
       .agg(F.count("*").alias("istek"), F.percentile_approx("sure_ms", 0.95, 100).alias("p95_ms")))


def sayim(wm):
    return (temiz(wm).groupBy(F.window("olay_zamani", "1 minute").alias("p"))
            .agg(F.count("*").alias("istek"), F.count("durum").alias("durumlu"),
                 F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx")))


# ── 3. Çıktı ───────────────────────────────────────────────────────────────
# KARAR (Adım 11, Z8): çıktı Delta tablosu, her mikro-yığın MERGE ile (pencere [+ yol] anahtarıyla) yazılıyor.
#   update kipi pencerenin o ana kadarki TAM değerini verir → MERGE "üzerine yaz" yapar, "ekle" değil. Aynı yığın
#   yeniden işlenirse (çöküş: ofset yazıldı, commit yazılmadı) sonuç değişmez → checkpoint (en az bir kez) +
#   idempotent yazma = tam bir kez. Deney: yeniden başlatma (rapor/adim11-akis.md).
def duz(df):
    return df.select(F.col("p.start").alias("pencere_bas"), F.col("p.end").alias("pencere_bit"), "*").drop("p")


def birlestir(df, ad, anahtar, yigin):
    yol = f"{TABLO}/{ad}"
    oturum = df.sparkSession                                    # sorgunun kendi oturumu (sorgular arası paylaşılmaz)
    oturum.conf.set("spark.databricks.delta.commitInfo.userMetadata", f"{ad} yığın {yigin}")   # DESCRIBE HISTORY'de görünür
    if not oturum._jvm.io.delta.tables.DeltaTable.isDeltaTable(oturum._jsparkSession, yol):
        df.limit(0).write.format("delta").save(yol)                              # boş tablo, şema için
    df.createOrReplaceTempView(f"y_{ad}")
    kosul = " AND ".join(f"t.{k} = s.{k}" for k in anahtar)
    oturum.sql(f"MERGE INTO delta.`{yol}` t USING y_{ad} s ON {kosul} "
               "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


UYARILAN = set()                                                # uyarısı verilmiş pencerelerin başlangıcı (sürücüde)


def uyari_yigini(df, yigin):
    df = duz(df).withColumn("oran", F.col("hata_5xx") / F.col("durumlu"))
    # KARAR (Adım 11, Z8): yalnızca en az 4 dakikası geçmiş pencereler. Kayan pencere başlar başlamaz güncelleniyor; yeni
    #   açılmış pencerede yalnızca ilk dakika var ve üreticinin küçük patlaması (her 10 dakikanın ilk dakikası, %25'i 5xx)
    #   tam oraya düşüyor → ilk deneyde her 10 dakikada bir %22–24 yanlış alarm. "Son 5 dakika" = 4–5 dakikası dolmuş pencere.
    asan = df.filter((F.col("oran") >= a.esik) & (F.col("durumlu") >= 100)                 # az istekli pencere gürültülü
                     & (F.col("pencere_bas") <= F.current_timestamp() - F.expr("INTERVAL 4 MINUTES"))).cache()
    # KARAR (Adım 11, Z8): bir pencere için uyarı bir kez — eşiği İLK aştığı yığında yazılır ve basılır. Patlama deneyinde
    #   her yığın eşiği aşan bütün pencereleri yeniden MERGE ediyordu: uyarı yığını 1 s'den 5–7 s'ye çıktı, gecikme p95
    #   6,8 s (5 s sınırının üstünde). Artık dakikada en fazla bir yeni pencere yazılıyor. Tabloda pencerenin ilk uyarı
    #   anındaki değeri kalır. İş yeniden başlarsa küme boşalır, o pencereler bir kez daha yazılır — MERGE, sonuç aynı.
    yeni = [r for r in asan.collect() if r["pencere_bas"] not in UYARILAN]
    for r in yeni:
        print(f"⚠️  UYARI {datetime.now(timezone.utc):%H:%M:%S} UTC yığın {yigin}: {r['pencere_bas']}–{r['pencere_bit']} 5xx oranı %{100*r['oran']:.1f} "
              f"({r['hata_5xx']}/{r['durumlu']}) ≥ %{100*a.esik:.0f}", flush=True)
    if a.cikti == "s3" and yeni:
        birlestir(asan.filter(F.col("pencere_bas").isin([r["pencere_bas"] for r in yeni])), "uyarilar", ["pencere_bas"], yigin)
    elif a.cikti == "konsol":
        df.orderBy(F.desc("pencere_bas")).show(3, truncate=False)
    UYARILAN.update(r["pencere_bas"] for r in yeni)
    asan.unpersist()


def yol_yigini(df, yigin):
    df = duz(df)
    if a.cikti == "s3":
        birlestir(df, "yol_p95", ["pencere_bas", "yol"], yigin)
    else:
        df.filter("istek >= 30").orderBy(F.desc("pencere_bas"), F.desc("p95_ms")).show(5, truncate=False)


def sayim_yigini(ad):
    def f(df, yigin):
        df = duz(df)
        if a.cikti == "s3":
            birlestir(df, ad, ["pencere_bas"], yigin)
        else:
            df.orderBy(F.desc("pencere_bas")).show(3, truncate=False)
    return f


# Soru 1'in tetiği 2 s: cevap gecikmesi ≈ tetik aralığı + yığın süresi ≤ 5 s olmalı (ölçüm: is/akis_olcum.py)
sorgular = [("uyari", UYARI, uyari_yigini, "2 seconds"),
            ("yol", YOL, yol_yigini, "5 seconds"),
            ("sayim", sayim(a.watermark), sayim_yigini("sayim"), "5 seconds")]
if a.karsilastirma_wm:
    sorgular.append(("sayim_karsilastirma", sayim(a.karsilastirma_wm), sayim_yigini("sayim_karsilastirma"), "5 seconds"))
for ad, df, fonk, tetik in sorgular:
    (df.writeStream.queryName(ad).outputMode("update").foreachBatch(fonk)
       .option("checkpointLocation", f"{CHECKPOINT}/{ad}")
       .trigger(processingTime=tetik).start())
print(f"✓ {len(sorgular)} sorgu başladı · konu {KONU} · watermark {a.watermark}"
      + (f" (karşılaştırma {a.karsilastirma_wm})" if a.karsilastirma_wm else "") + f" · çıktı {a.cikti}", flush=True)
spark.streams.awaitAnyTermination()
