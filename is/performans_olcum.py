# -*- coding: utf-8 -*-
"""Adım 8 · Z5 performans kararı: soru 4'ün join'i broadcast mı, sort-merge mi?

Önkoşul: is/toplu_is.py --sablon log bir kez çalışmış olmalı (s3a://tablolar/log Delta).
Çalıştırma:
  docker compose exec spark spark-submit is/performans_olcum.py

ÖNCE : sort-merge join (autoBroadcastJoinThreshold=-1 → Spark broadcast'i seçemez; iki taraf da ip_takma'ya göre shuffle)
SONRA: broadcast join (toplu_is.py'deki hâli; F.broadcast(ip_bilgisi))
Sorgu toplu_is.py soru 4'ün birebir aynısı, collect() dahil. 1 ısınma + 5 tekrar, ikisi dönüşümlü; ortalama ve medyan.
Ek: boyut tablosunun takma adının (KVKK, Python UDF) maliyeti — UDF'li ve UDF'siz okuma.
Sonuç: ekrana, kanit/adim8_performans.csv ve kanit/explain-1-sortmerge.txt (ÖNCE planı) dosyalarına.
"""
import os, statistics, time, csv
from pyspark.sql import SparkSession, functions as F
from kvkk import takma_ad

TEKRAR = 5
spark = SparkSession.builder.appName("adim8-performans-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
MAKINE = (f"Spark {spark.version} local · {os.cpu_count()} çekirdek · driver "
          f"{spark.conf.get('spark.driver.memory', '?')} · shuffle.partitions "
          f"{spark.conf.get('spark.sql.shuffle.partitions')} · AQE açık")
VERI = "3 M olay · 14 gün (--bitis 2026-12-04) · grup G231210044"

tablo = spark.read.format("delta").load("s3a://tablolar/log")
ipb = (spark.read.option("header", True).csv("s3a://ham/boyut/log/ip_bilgisi.csv")       # toplu_is.py ile aynı:
           .select(takma_ad("ip").alias("ip_takma"), "ulke", "kurum_turu"))              # takma ad üzerinden join
BOT = F.col("ajan").rlike("^(Googlebot|curl)")


def soru4(broadcast):
    sag = F.broadcast(ipb) if broadcast else ipb
    return (tablo.filter(F.col("ip_takma").isNotNull() & F.col("ajan").isNotNull())
                 .join(sag, "ip_takma")
                 .groupBy("ulke", "kurum_turu")
                 .agg(F.count("*").alias("istek"), F.sum(BOT.cast("int")).alias("bot_istek"),
                      F.countDistinct("ip_takma").alias("ip_sayisi"))
                 .orderBy(F.desc("istek")))


def plan(df):
    return df._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))


DURUM = {"once_sortmerge": False, "sonra_broadcast": True}


def calistir(ad):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760" if DURUM[ad] else "-1")
    df = soru4(DURUM[ad])
    t0 = time.time()
    sonuc = df.collect()
    return time.time() - t0, df, sonuc


satirlar, sure, sonuclar, planlar = [], {k: [] for k in DURUM}, {}, {}
for ad in DURUM:                                                       # ısınma (ölçüme girmez)
    _, df, sonuclar[ad] = calistir(ad)
    planlar[ad] = plan(df)
for _ in range(TEKRAR):
    for ad in DURUM:
        sure[ad].append(calistir(ad)[0])

assert sorted(map(tuple, sonuclar["once_sortmerge"])) == sorted(map(tuple, sonuclar["sonra_broadcast"])), "sonuçlar farklı!"
with open("/kit/kanit/explain-1-sortmerge.txt", "w", encoding="utf-8") as f:
    f.write(f"# performans_olcum.py · ÖNCE (sort-merge, broadcast kapalı) · soru 4\n{planlar['once_sortmerge']}")

for ad in DURUM:
    p = planlar[ad]
    # Plan çalıştıktan sonra alındığı için AQE iki ağaç yazar (Final + Initial) → yalnızca Final Plan ağacı sayılır
    agac = p.split("== Final Plan ==")[1].split("== Initial Plan ==")[0] if "== Final Plan ==" in p else p.split("\n\n")[0]
    exchange = sum(1 for s in agac.splitlines() if " Exchange (" in s and "BroadcastExchange" not in s)
    shuffle_buyuk = [s.strip() for s in agac.splitlines() if "ShuffleQueryStage" in s and "MiB" in s]
    strateji = "BroadcastHashJoin" if "BroadcastHashJoin" in p else ("SortMergeJoin" if "SortMergeJoin" in p else "?")
    ort, med = statistics.mean(sure[ad]), statistics.median(sure[ad])
    for a, d, b, n in [
        (f"perf_soru4_{ad}_ortalama", round(ort, 2), "s", f"1 ısınma + {TEKRAR} tekrar dönüşümlü: " + ", ".join(f"{s:.2f}" for s in sure[ad])),
        (f"perf_soru4_{ad}_medyan", round(med, 2), "s", "aynı ölçüm"),
        (f"perf_soru4_{ad}_exchange_sayisi", exchange, "adet", f"explain(formatted) Final Plan · {strateji} · BroadcastExchange sayılmadı"
         + (" · MiB düzeyinde shuffle: " + " | ".join(shuffle_buyuk) if shuffle_buyuk else " · MiB düzeyinde shuffle yok"))]:
        satirlar.append([a, d, b, f"{n} · {VERI} · {MAKINE}"])
        print(f"  {a:<44} {d:>8} {b}")
hiz = statistics.mean(sure["once_sortmerge"]) / statistics.mean(sure["sonra_broadcast"])
satirlar.append(["perf_soru4_hizlanma", round(hiz, 2), "kat", f"ÖNCE ortalama ÷ SONRA ortalama · iki yöntemin sonucu birebir aynı (assert) · {VERI} · {MAKINE}"])
print(f"  {'perf_soru4_hizlanma':<44} {hiz:>8.2f} kat")

# KVKK'nın bedeli: boyut tablosunun takma adı Python UDF'siyle (is/kvkk.py) — 2.000 satır, UDF'li ve UDF'siz okuma
ham_ipb = spark.read.option("header", True).csv("s3a://ham/boyut/log/ip_bilgisi.csv")
for ad, df in [("udfsiz", ham_ipb.select("ip", "ulke", "kurum_turu")), ("takma_ad", ipb)]:
    s = []
    for i in range(TEKRAR + 1):                                       # ilki ısınma
        t0 = time.time()
        df.collect()
        s.append(time.time() - t0)
    s = s[1:]
    satirlar.append([f"perf_ip_bilgisi_{ad}_medyan", round(statistics.median(s), 2), "s",
                     f"ip_bilgisi.csv (2.000 satır) collect() · {'takma_ad(ip) Python UDF' if ad == 'takma_ad' else 'UDF yok'} · "
                     f"1 ısınma + {TEKRAR} tekrar: " + ", ".join(f"{x:.2f}" for x in s) + f" · {MAKINE}"])
    print(f"  {'perf_ip_bilgisi_' + ad + '_medyan':<44} {statistics.median(s):>8.2f} s")

with open("/kit/kanit/adim8_performans.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("\n✓ kanit/adim8_performans.csv · kanit/explain-1-sortmerge.txt yazıldı")
spark.stop()
