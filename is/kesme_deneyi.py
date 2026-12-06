# -*- coding: utf-8 -*-
"""Adım 10 · Z7 — atomik yazma deneyi: 3 M satırlık bir yazmayı yarıda kes, Delta ↔ çıplak Parquet.

Tek başına değil, is/kesme_deneyi.sh ile çalışır (hazırla → kontrol → yaz + Ctrl+C → kontrol):
  docker compose exec spark bash is/kesme_deneyi.sh

Kaynak: s3a://tablolar/log son sürüm (14 gün, 2.994.039 satır). Hedefler ayrı kopyalar — asıl tablo ve
s3a://islenmis/log/ (toplu_is.py çıktısı) deneyden etkilenmesin:
  delta   → s3a://tablolar/log_kesme      (Delta, partitionBy tarih, overwrite)
  parquet → s3a://islenmis/log_kesme/     (çıplak Parquet klasörü, partitionBy tarih, overwrite)
Aşamalar:
  hazirla  hedefi siler, tam yazma yapar (deneyden önceki sağlam hâl)
  yaz      aynı yazma → kesme_deneyi.sh ilk yazma görevi bitince SIGINT gönderir
  kontrol  hedefi okur: satır sayısı (ya da hata), dosyalar, Delta sürümü → kanit/adim10_kesme.csv
           Delta'da dosyalar üçe ayrılır: son sürümde · yalnızca eski sürümlerde (zaman yolculuğu için saklanıyor) ·
           hiçbir sürümün _delta_log'unda yok (yetim: yazılmış ama commit edilmemiş)
"""
import argparse, csv, os, time
from urllib.parse import unquote
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--hedef", required=True, choices=["delta", "parquet"])
ap.add_argument("--asama", required=True, choices=["hazirla", "yaz", "kontrol"])
ap.add_argument("--etiket", default="", help="kontrol: once / sonra")
ap.add_argument("--not", dest="aciklama", default="", help="kontrol: kesmenin nasıl yapıldığı (csv'ye yazılır)")
ap.add_argument("--csv", default="/kit/kanit/adim10_kesme.csv", help="Adım 14 (S3 kesintisi): /kit/kanit/kirilma-deneyi.csv")
a = ap.parse_args()

KAYNAK = "s3a://tablolar/log"
HEDEF = {"delta": "s3a://tablolar/log_kesme", "parquet": "s3a://islenmis/log_kesme"}[a.hedef]
CSV = a.csv
spark = SparkSession.builder.appName(f"adim10-kesme-{a.hedef}-{a.asama}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")
MAKINE = f"Spark {spark.version} local · Delta 3.2.1 · {os.cpu_count()} çekirdek · driver {spark.conf.get('spark.driver.memory', '?')}"
VERI = "kaynak s3a://tablolar/log (14 gün, --bitis 2026-12-04) · grup G231210044"


def yaz():
    df = spark.read.format("delta").load(KAYNAK).repartition("tarih")      # toplu_is.py ile aynı düzen: günde 1 dosya
    w = df.write.mode("overwrite").partitionBy("tarih")
    (w.format("delta").save(HEDEF) if a.hedef == "delta" else w.parquet(HEDEF))


jvm = spark._jvm
yol = jvm.org.apache.hadoop.fs.Path(HEDEF)
fs = yol.getFileSystem(spark._jsc.hadoopConfiguration())

if a.asama == "hazirla":
    if fs.exists(yol):
        fs.delete(yol, True)                                                  # her deney boş klasörden
    t0 = time.time()
    yaz()
    sure = time.time() - t0
    print(f"✓ {a.hedef}: tam yazma {sure:.1f} s → {HEDEF}")

elif a.asama == "yaz":
    print(f"YAZMA BAŞLADI ({a.hedef} → {HEDEF}) — Ctrl+C bekleniyor", flush=True)
    yaz()
    print("YAZMA BİTTİ (kesme yetişmedi)", flush=True)

else:
    dosyalar = []
    it = fs.listFiles(yol, True)
    while it.hasNext():
        d = it.next()
        dosyalar.append((d.getPath().toString().replace("s3a://", ""), d.getLen()))
    veri = [(p, n) for p, n in dosyalar if p.endswith(".parquet") and "/_delta_log/" not in p]
    gecici = [p for p, _ in veri if "/_temporary/" in p]
    kalici = [p for p, _ in veri if "/_temporary/" not in p]
    sonuc = {"veri_dosyasi": len(kalici), "gecici_dosya": len(gecici),
             "veri_mib": round(sum(n for p, n in veri if "/_temporary/" not in p) / 2**20, 1)}
    try:
        df = spark.read.format("delta").load(HEDEF) if a.hedef == "delta" else spark.read.parquet(HEDEF)
        sonuc["satir"] = df.count()
        sonuc["gun"] = df.select("tarih").distinct().count()
        hata = ""
    except Exception as e:                                                    # çıplak Parquet okunamayabilir
        sonuc["satir"], sonuc["gun"] = 0, 0
        hata = str(e).strip().splitlines()[0][:160]
    if a.hedef == "delta":
        gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{HEDEF}`")
        sonuc["surum"] = gecmis.agg(F.max("version")).first()[0]
        kok = HEDEF.replace("s3a://", "") + "/"
        son = {p.replace("s3a://", "") for p in df.inputFiles()}
        log = spark.read.json(HEDEF + "/_delta_log/*.json")
        hic = {kok + unquote(r["path"]) for r in log.where("add is not null").select("add.path").collect()}
        sonuc["son_surum_dosyasi"] = sum(1 for p in kalici if p in son)
        sonuc["eski_surum_dosyasi"] = sum(1 for p in kalici if p in hic and p not in son)
        sonuc["yetim_dosya"] = sum(1 for p in kalici if p not in hic)          # yazılmış ama hiçbir sürümde yok
    else:
        sonuc["success_dosyasi"] = int(fs.exists(jvm.org.apache.hadoop.fs.Path(HEDEF + "/_SUCCESS")))
    print(f"── {a.hedef} · {a.etiket}: " + " · ".join(f"{k}={v}" for k, v in sonuc.items()) + (f" · HATA: {hata}" if hata else ""))

    yeni = not os.path.exists(CSV)
    with open(CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
        nasil = f"kesme_deneyi.py kontrol · {HEDEF} · {a.etiket}" + (f" · {a.aciklama}" if a.aciklama else "") \
                + (f" · okuma hatası: {hata}" if hata else "") + f" · {VERI} · {MAKINE}"
        birim = {"veri_dosyasi": "adet", "gecici_dosya": "adet", "veri_mib": "MiB", "satir": "adet", "gun": "gün",
                 "surum": "sürüm", "son_surum_dosyasi": "adet", "eski_surum_dosyasi": "adet", "yetim_dosya": "adet",
                 "success_dosyasi": "var=1"}
        for k, v in sonuc.items():
            w.writerow([f"kesme_{a.hedef}_{a.etiket}_{k}", v, birim[k], nasil])
spark.stop()
