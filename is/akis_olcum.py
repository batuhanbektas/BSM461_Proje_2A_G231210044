# -*- coding: utf-8 -*-
"""Adım 11 · Z8 — akış deneylerinin ölçümü: Kafka'daki gerçek ↔ akış işinin Delta tablosu.

is/akis_deneyi.sh çağırır (bir deney bittikten sonra, spark kapsayıcısında):
  spark-submit is/akis_olcum.py --ad wm05 --konu web-loglari-wm05 --gonderilen 180000 --gec-orani 0.05
  spark-submit is/akis_olcum.py --ilerleme-ozet "yerel4=yerel checkpoint, 4 durum bölümü" …   # checkpoint denemeleri

Gerçek (ground truth): konunun tamamı toplu okunur (spark.read.format("kafka"), earliest → latest).
  mesaj = Kafka'daki bütün kayıtlar · farklı = mesajın xxhash64'üne göre tekil (akış işiyle aynı ayıklama)
  üreticinin "gönderilen" sayısı tekrarları saymıyor → farklı ile karşılaştırılır.
Akış sonucu: s3a://tablolar/akis/<ad>/sayim (ve sayim_karsilastirma) — 1 dk pencere başına istek.
  sayıma girmeyen = farklı − tablodaki toplam (watermark'ın attığı geç olaylar)
  pencere başına gerçek ↔ tablo: tablo > gerçek olan pencere = iki kez sayma.
Gecikme (soru 1): /tmp/akis_ilerleme_<ad>.jsonl — uyari sorgusunun her yığını: yığın bitişi − yığındaki en yeni olay zamanı.
Yeniden yazılan yığın: Delta geçmişinde aynı "<tablo> yığın N" etiketi (userMetadata) birden çok kez.
Sonuç: kanit/adim11_akis.csv'ye eklenir (aynı adlı satırlar değiştirilir); Adım 14'te --csv kanit/kirilma-deneyi.csv.
"""
import argparse, csv, json, os, statistics
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--ad")
ap.add_argument("--konu")
ap.add_argument("--gonderilen", type=int)
ap.add_argument("--gec-orani", type=float)
ap.add_argument("--watermark", default="10 dk")
ap.add_argument("--karsilastirma-wm", default=None)
ap.add_argument("--not", dest="aciklama", default="")
ap.add_argument("--satir-adi", default=None, help="csv satır adlarındaki deney adı (varsayılan --ad)")
ap.add_argument("--ilerleme-ozet", nargs="*", default=None)
ap.add_argument("--csv", default="/kit/kanit/adim11_akis.csv", help="Adım 14 kırılma deneyleri: /kit/kanit/kirilma-deneyi.csv")
ap.add_argument("--hiz", type=int, default=300, help="üreticinin saniyedeki olay sayısı (yalnızca açıklama için)")
a = ap.parse_args()

CSV = a.csv
spark = SparkSession.builder.appName("adim11-akis-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
MAKINE = f"Spark {spark.version} local · {os.cpu_count()} çekirdek · Kafka 4.0.0 tek düğüm · üretici saniyede ~{a.hiz} olay"
satirlar = []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {MAKINE}"])
    print(f"  {ad:<46} {deger:>10} {birim}")


def zaman(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def ilerleme(ad):
    d = {}
    for satir in open(f"/tmp/akis_ilerleme_{ad}.jsonl", encoding="utf-8"):
        p = json.loads(satir)
        if p["numInputRows"] > 0:
            d.setdefault(p["name"], []).append(p)
    return d


def yuzdelik(x, q):
    s = sorted(x)
    return s[max(0, -(-len(s) * q // 100) - 1)]


if a.ilerleme_ozet is not None:
    for oge in a.ilerleme_ozet:
        ad, _, aciklama = oge.partition("=")
        for sorgu, ps in sorted(ilerleme(ad).items()):
            t = [p["durationMs"]["triggerExecution"] for p in ps]
            kaydet(f"akis_onceki_{ad}_{sorgu}_yigin_medyan", round(statistics.median(t) / 1000, 2), "s",
                   f"{ad} denemesi ({aciklama}) · {len(t)} yığın · en uzun {max(t)/1000:.2f} s · durationMs.triggerExecution")
else:
    P = a.satir_adi or a.ad
    VERI = f"deney {a.ad} · konu {a.konu} · geç oranı {a.gec_orani} · grup G231210044" + (f" · {a.aciklama}" if a.aciklama else "")
    # ── Kafka'daki gerçek ──────────────────────────────────────────────────
    k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
              .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
              .select("partition", F.col("timestamp").alias("kafka_zamani"), F.col("value").cast("string").alias("deger"))
              .withColumn("olay_zamani", F.to_timestamp(F.get_json_object("deger", "$.olay_zamani")))
              .withColumn("anahtar", F.xxhash64("deger"))).cache()
    mesaj = k.count()
    tekil = k.dropDuplicates(["anahtar"]).cache()
    farkli = tekil.count()
    kaydet(f"akis_{P}_uretici_gonderilen", a.gonderilen, "adet", f"üreticinin son satırı '✓ toplam … olay' (tekrarlar hariç) · {VERI}")
    kaydet(f"akis_{P}_kafka_mesaj", mesaj, "adet", f"konudaki bütün kayıtlar (toplu okuma) · {VERI}")
    kaydet(f"akis_{P}_kafka_farkli", farkli, "adet", f"xxhash64(mesaj) ile tekil · {VERI}")
    kaydet(f"akis_{P}_kafka_tekrar", mesaj - farkli, "adet", f"mesaj − farklı: üreticinin iki kez gönderdiği · {VERI}")
    bolum = sorted(k.groupBy("partition").count().collect())
    kaydet(f"akis_{P}_kafka_en_dolu_bolum_ortalama", round(max(r["count"] for r in bolum) / (mesaj / len(bolum)), 2), "oran",
           f"{len(bolum)} bölüm · anahtar ip · bölüm payları: " + ", ".join(f"%{100*r['count']/mesaj:.1f}" for r in bolum) + f" · {VERI}")
    gec = tekil.withColumn("gecikme_s", F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double"))
    for esik, ad in [(25, "gec"), (120, "2dk_ustu"), (600, "10dk_ustu")]:
        n = gec.filter(F.col("gecikme_s") > esik).count()
        kaydet(f"akis_{P}_gecikme_{ad}", n, "adet",
               f"Kafka zamanı − olay zamanı > {esik} s (üretici geç olayı 30 s – 10 dk geç yazıyor) · %{100*n/farkli:.2f} · {VERI}")
    gercek = {r["p"]: r["n"] for r in tekil.groupBy(F.window("olay_zamani", "1 minute").start.alias("p")).agg(F.count("*").alias("n")).collect()}

    # ── Akış sonucu ────────────────────────────────────────────────────────
    for tablo, wm in [("sayim", a.watermark), ("sayim_karsilastirma", a.karsilastirma_wm)]:
        if not wm:
            continue
        yol = f"s3a://tablolar/akis/{a.ad}/{tablo}"
        t = {r["pencere_bas"]: r["istek"] for r in spark.read.format("delta").load(yol).collect()}
        sayilan = sum(t.values())
        fazla = sum(1 for p, n in t.items() if n > gercek.get(p, 0))
        eksik = sum(1 for p, n in gercek.items() if t.get(p, 0) < n)
        e = f"watermark {wm} · {yol}"
        kaydet(f"akis_{P}_{tablo}_toplam", sayilan, "adet", f"tablodaki istek toplamı · {e} · {VERI}")
        kaydet(f"akis_{P}_{tablo}_sayima_girmeyen", farkli - sayilan, "adet",
               f"Kafka farklı − tablo toplamı · %{100*(farkli-sayilan)/farkli:.2f} · {e} · {VERI}")
        kaydet(f"akis_{P}_{tablo}_sayima_girmeyen_orani", round(100 * (farkli - sayilan) / farkli, 2), "%", f"aynı · {e} · {VERI}")
        kaydet(f"akis_{P}_{tablo}_fazla_sayilan_pencere", fazla, "pencere",
               f"tabloda gerçekten çok sayılan 1 dk pencere (iki kez sayma) · {len(t)} pencere · {e} · {VERI}")
        kaydet(f"akis_{P}_{tablo}_eksik_pencere", eksik, "pencere", f"tabloda gerçekten az sayılan pencere · {e} · {VERI}")
        gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").filter("operation = 'MERGE'")
        etiket = gecmis.filter("userMetadata IS NOT NULL").groupBy("userMetadata").count()
        iki = etiket.filter("count > 1").collect()
        kaydet(f"akis_{P}_{tablo}_iki_kez_yazilan_yigin", len(iki), "yığın",
               f"Delta geçmişinde aynı '<tablo> yığın N' etiketli MERGE birden çok kez · {gecmis.count()} MERGE"
               + (" · " + ", ".join(r["userMetadata"] for r in iki) if iki else "") + f" · {VERI}")

    # ── Gecikme (soru 1) ve yığın süreleri ─────────────────────────────────
    for sorgu, ps in sorted(ilerleme(a.ad).items()):
        t = [p["durationMs"]["triggerExecution"] / 1000 for p in ps]
        kaydet(f"akis_{P}_{sorgu}_yigin_medyan", round(statistics.median(t), 2), "s",
               f"{len(t)} yığın · p95 {yuzdelik(t, 95):.2f} s · en uzun {max(t):.2f} s · durationMs.triggerExecution · {VERI}")
        if sorgu == "uyari":
            g = [(zaman(p["timestamp"]).timestamp() + p["durationMs"]["triggerExecution"] / 1000
                  - zaman(p["eventTime"]["max"]).timestamp()) for p in ps if "max" in p.get("eventTime", {})]
            for q in (50, 95, 99):
                kaydet(f"akis_{P}_uyari_gecikme_p{q}", round(yuzdelik(g, q), 2), "s",
                       f"yığın bitişi − yığındaki en yeni olayın zamanı · {len(g)} yığın · tetik 2 s · {VERI}")
            kaydet(f"akis_{P}_uyari_gecikme_en_buyuk", round(max(g), 2), "s", f"aynı · {VERI}")
            kaydet(f"akis_{P}_uyari_5s_asan_yigin", sum(1 for x in g if x > 5), "yığın",
                   f"gecikmesi senaryo kartının 5 s sınırını aşan uyarı yığını / {len(g)} · {VERI}")
            # Adım 14: veri gelmeyen aralık (Kafka kesintisi) — iki dolu yığının başlangıçları arasındaki en uzun süre
            bas = sorted(zaman(p["timestamp"]).timestamp() for p in ps)
            ara = [(y - x, x) for x, y in zip(bas, bas[1:])]
            if ara:
                en, t0 = max(ara)
                kaydet(f"akis_{P}_uyari_en_uzun_bosluk", round(en, 1), "s",
                       f"veri içeren iki uyarı yığınının başlangıcı arasındaki en uzun süre (tetik 2 s) · "
                       f"{datetime.utcfromtimestamp(t0).strftime('%H:%M:%S')} UTC'den sonra · {VERI}")

eski = []
if os.path.exists(CSV):
    with open(CSV, encoding="utf-8", newline="") as f:
        eski = [r for r in list(csv.reader(f))[1:] if r[0] not in {s[0] for s in satirlar}]
with open(CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(eski + satirlar)
print(f"✓ {CSV} · {len(satirlar)} satır")
spark.stop()
