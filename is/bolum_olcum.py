# -*- coding: utf-8 -*-
"""Adım 7 ölçümleri · Z3 (bölümleme, sıcak nokta, idempotentlik)

Önkoşul: uretici.py --toplu 3000000 --gun 14 --bitis 2026-12-04 ve is/toplu_is.py --sablon log bir kez çalışmış olmalı
(s3a://ham/log/ JSON, s3a://tablolar/log Delta — temizlenmiş: dropna(olay_zamani) + dropDuplicates).

Çalıştırma:
  docker compose exec spark spark-submit is/bolum_olcum.py

Ölçtükleri:
  1. Aday bölüm anahtarları (ip, yol, tarih, saat, ip+yol, ip+tuz): farklı değer sayısı, en büyük anahtarın payı,
     8 bölüme hash'lenince (Spark'ın kendi hashpartitioning'i, repartition(8, anahtar)) en dolu bölüm ÷ ortalama
  2. Sıcak noktanın bir işe etkisi: olaylar × ip_bilgisi join'i (ulke, kurum_turu başına istek)
       A) sort-merge join, ip'ye göre shuffle (broadcast kapalı — sıcak nokta görünsün diye)
       B) aynı join, tuzlama: olay tarafına tuz = pmod(xxhash64(olay_zamani, yol, sure_ms), 8),
          boyut tablosu 8 kez çoğaltılır, join anahtarı (ip, tuz)
       C) broadcast join (Spark'ın bu boyutta kendiliğinden seçtiği) — shuffle yok
     Her biri 1 ısınma + 3 ölçüm (dönüşümlü), medyan. Join aşamasının görev dağılımı Spark UI REST'inden
     (taskSummary: görev başına okunan shuffle kaydı ve çalışma süresi, medyan ve en büyük).
  3. Tekrar eden olaylar sonucu değiştiriyor mu: ham (tekrarlı) ve tekilleştirilmiş veride aynı sorgular
Sonuç: ekrana ve kanit/adim7_bolum.csv dosyasına (olcumler.csv ile aynı sütunlar).
"""
import json, os, statistics, time, csv, urllib.request
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from kvkk import takma_ad

TEKRAR = 3
BOLUM = 8                      # spark.sql.shuffle.partitions (spark-defaults.conf) ile aynı
TUZ = 8
HAM = "s3a://ham/log/"
TABLO = "s3a://tablolar/log"
IPB = "s3a://ham/boyut/log/ip_bilgisi.csv"
SEMA = StructType([
    StructField("olay_zamani", StringType()), StructField("ip", StringType()),
    StructField("yontem", StringType()), StructField("yol", StringType()),
    StructField("durum", LongType()), StructField("bayt", LongType()),
    StructField("sure_ms", DoubleType()), StructField("ajan", StringType()),
])

spark = SparkSession.builder.appName("adim7-bolum-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext

satirlar = []
MAKINE = (f"Spark {spark.version} local · {os.cpu_count()} çekirdek · driver "
          f"{spark.conf.get('spark.driver.memory', '?')} · shuffle.partitions "
          f"{spark.conf.get('spark.sql.shuffle.partitions')}")
VERI = "3 M olay · 14 gün (2026-11-20…12-03, --bitis 2026-12-04) · grup G231210044"


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<44} {deger:>12} {birim}")


tablo = spark.read.format("delta").load(TABLO).withColumn("saat", F.hour("olay_zamani"))   # saat: UTC
N = tablo.count()
print(f"\n{MAKINE}\ntemiz tablo: {N:,} satır\n")

# ── 1. Aday anahtarlar ────────────────────────────────────────────────────
print(f"[1] Aday bölüm anahtarları · {BOLUM} bölüm · repartition({BOLUM}, anahtar) → spark_partition_id başına satır")
tuz_ifade = F.pmod(F.xxhash64("olay_zamani", "yol", "sure_ms"), F.lit(TUZ))   # deterministik: yeniden çalışınca aynı tuz
tablo = tablo.withColumn("tuz", tuz_ifade)
# ip: Delta'da takma ad (ip_takma, KVKK) — birebir eşleme, IP başına sayım ham IP'yle aynı; bölüme düşüş hash'e göre
ADAYLAR = {"ip": ["ip_takma"], "yol": ["yol"], "tarih": ["tarih"], "saat": ["saat"],
           "ip_yol": ["ip_takma", "yol"], "ip_tuz": ["ip_takma", "tuz"]}
for ad, sutunlar in ADAYLAR.items():
    anahtar_sayim = tablo.groupBy(*sutunlar).count()
    farkli = anahtar_sayim.count()
    en_buyuk = anahtar_sayim.agg(F.max("count")).first()[0]
    bolumler = [r["count"] for r in tablo.repartition(BOLUM, *sutunlar)
                .groupBy(F.spark_partition_id().alias("b")).count().collect()]
    bolumler += [0] * (BOLUM - len(bolumler))                     # hiç satır almayan bölüm de sayılır
    oran = max(bolumler) / (N / BOLUM)
    kaydet(f"bolum_{ad}_farkli_deger", farkli, "adet", f"anahtar = {'+'.join(sutunlar)} · temiz tablo")
    kaydet(f"bolum_{ad}_en_buyuk_anahtar_payi", round(100 * en_buyuk / N, 2), "%", "en büyük anahtarın satırı ÷ toplam")
    kaydet(f"bolum_{ad}_en_dolu_ortalama", round(oran, 2), "oran",
           f"{BOLUM} bölüm · en dolu ÷ ortalama · bölüm satırları: " + ", ".join(str(b) for b in sorted(bolumler, reverse=True)))

# ── 2. Sıcak noktanın bir işe etkisi: join ────────────────────────────────
print("\n[2] Join: olaylar × ip_bilgisi → (ulke, kurum_turu) başına istek")
ipb = (spark.read.option("header", True).csv(IPB)                   # toplu_is.py ile aynı: takma ad üzerinden join
            .select(takma_ad("ip").alias("ip_takma"), "ulke", "kurum_turu").cache())
ipb.count()
olay = spark.read.format("delta").load(TABLO).select("ip_takma", "olay_zamani", "yol", "sure_ms")
olay_tuzlu = olay.withColumn("tuz", tuz_ifade)
ipb_tuzlu = ipb.crossJoin(spark.range(TUZ).select(F.col("id").cast("long").alias("tuz")))


def is_A():   # sort-merge, ip_takma'ya göre shuffle
    return olay.join(ipb, "ip_takma").groupBy("ulke", "kurum_turu").count()


def is_B():   # tuzlama
    return olay_tuzlu.join(ipb_tuzlu, ["ip_takma", "tuz"]).groupBy("ulke", "kurum_turu").count()


def is_C():   # broadcast
    return olay.join(F.broadcast(ipb), "ip_takma").groupBy("ulke", "kurum_turu").count()


ISLER = {"A_sortmerge": is_A, "B_tuzlama": is_B, "C_broadcast": is_C}
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")          # A ve B sort-merge olsun (C açıkça broadcast)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")   # 8 bölüm sabit kalsın, karşılaştırma adil olsun
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")        # AQE'nin kendi çarpıklık çözümü karışmasın

with open("/kit/kanit/explain-adim7-join.txt", "w", encoding="utf-8") as f:
    for ad, fn in ISLER.items():
        f.write(f"# ==== {ad} ====\n{fn()._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString('formatted'))}\n")
print("  ✓ kanit/explain-adim7-join.txt yazıldı (üç planın explain(formatted) çıktısı)")

UI = sc.uiWebUrl
APP = sc.applicationId


def rest(yol):
    with urllib.request.urlopen(f"{UI}/api/v1/applications/{APP}/{yol}", timeout=10) as y:
        return json.loads(y.read())


def calistir(ad, fn, grup):
    sc.setJobGroup(grup, ad)
    t0 = time.time()
    fn().collect()
    return time.time() - t0


def join_asamasi(grup):
    """Grubun işlerindeki aşamalardan görev başına en çok shuffle kaydı okuyanı: medyan/en büyük kayıt ve süre."""
    en_iyi = None
    for j in rest("jobs"):
        if j.get("jobGroup") != grup:
            continue
        for s in j["stageIds"]:
            try:
                ozet = rest(f"stages/{s}/0/taskSummary?quantiles=0.5,1.0")
            except Exception:
                continue                                              # atlanan (skipped) aşama
            kayit = ozet["shuffleReadMetrics"]["readRecords"]
            if en_iyi is None or kayit[1] > en_iyi[0][1]:
                en_iyi = (kayit, ozet["executorRunTime"], s)
    return en_iyi


for ad, fn in ISLER.items():                                         # ısınma (ölçüme girmez)
    calistir(ad, fn, f"isinma-{ad}")
sure = {ad: [] for ad in ISLER}
for i in range(TEKRAR):
    for ad, fn in ISLER.items():
        sure[ad].append(calistir(ad, fn, f"olcum-{ad}-{i}"))
for ad in ISLER:
    kaydet(f"join_{ad}_sure_medyan", round(statistics.median(sure[ad]), 2), "s",
           f"1 ısınma + {TEKRAR} tekrar dönüşümlü: " + ", ".join(f"{s:.2f}" for s in sure[ad]))
    a = join_asamasi(f"olcum-{ad}-{TEKRAR - 1}")
    if a and a[0][1] > 0:
        (k_med, k_max), (t_med, t_max), s = a
        kaydet(f"join_{ad}_gorev_kayit_enbuyuk_medyan", round(k_max / max(k_med, 1), 2), "oran",
               f"son ölçümün en çok shuffle okuyan aşaması (stage {s}) · görev başına okunan kayıt: medyan {int(k_med)}, en büyük {int(k_max)}")
        kaydet(f"join_{ad}_gorev_sure_enbuyuk", round(t_max / 1000, 2), "s",
               f"aynı aşama · görev çalışma süresi: medyan {t_med / 1000:.2f} s, en büyük {t_max / 1000:.2f} s")
    else:
        kaydet(f"join_{ad}_gorev_kayit_enbuyuk_medyan", 0, "oran", "büyük shuffle okuyan aşama yok (broadcast: olay tarafı shuffle edilmiyor)")

# ── 3. Tekrar eden olaylar sonucu değiştiriyor mu? ───────────────────────
print("\n[3] Tekrarların etkisi · ham (tekrarlı) ↔ tekilleştirilmiş")
ham = spark.read.schema(SEMA).json(HAM).withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
tekil = ham.dropDuplicates()


def saatlik(df):
    return (df.withColumn("saat", F.hour("olay_zamani")).groupBy("saat")
              .agg(F.count("*").alias("istek"), F.avg((F.col("durum") >= 500).cast("int")).alias("oran_5xx")))


k = (saatlik(ham).alias("h").join(saatlik(tekil).alias("t"), "saat")
     .select(F.max(F.col("h.istek") - F.col("t.istek")).alias("fark_istek"),
             F.max(F.abs(F.col("h.oran_5xx") - F.col("t.oran_5xx"))).alias("fark_oran"),
             F.sum("h.istek").alias("ham"), F.sum("t.istek").alias("tekil")).first())
kaydet("tekrar_ham_satir", k["ham"], "adet", "spark.read.json · 24 saatin toplamı")
kaydet("tekrar_tekil_satir", k["tekil"], "adet", "dropDuplicates() (8 alanın hepsi aynı) sonrası")
kaydet("tekrar_saatlik_istek_en_buyuk_fark", k["fark_istek"], "adet", "toplu soru 3 · saat başına istek: ham − tekil, 24 saatin en büyüğü")
kaydet("tekrar_saatlik_5xx_orani_en_buyuk_fark", round(100 * k["fark_oran"], 4), "yüzde puanı",
       "toplu soru 3 · saat başına 5xx oranı: |ham − tekil|, 24 saatin en büyüğü")
# Ham katman (ham IP burada var, KVKK notu): en çok istek atan IP bulunur, IP'nin kendisi kanıta yazılmaz
sicak = ham.groupBy("ip").count().orderBy(F.desc("count")).first()["ip"]
ip_ham = ham.filter(F.col("ip") == sicak).count()
ip_tekil = tekil.filter(F.col("ip") == sicak).count()
kaydet("tekrar_en_cok_ip_fazla_sayim", ip_ham - ip_tekil, "adet", f"en çok istek atan IP · ham {ip_ham} − tekil {ip_tekil}")

with open("/kit/kanit/adim7_bolum.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("\n✓ kanit/adim7_bolum.csv yazıldı")
spark.stop()
