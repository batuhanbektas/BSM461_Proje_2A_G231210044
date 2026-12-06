# -*- coding: utf-8 -*-
"""Adım 13 · Z10 — kirli veri tek tabloda (alan alan) + akış çıktısından grafik için küçültülmüş veri.

Önkoşul: is/toplu_is.py --sablon log (Delta + karantina), Adım 11'in patlama deneyi (s3a://tablolar/akis/patlama/).
Çalıştırma:
  docker compose exec spark spark-submit is/bulgu_olcum.py
  python analiz/grafikler.py          # bilgisayarda: grafikler (Şekil 4 akıştan)

1. Ham JSON satırlarında alan başına eksik (anahtar yok) ve boş (null) satır — Adım 6'nın sayımının alan alan dökümü.
2. Karantina tablosu (s3a://tablolar/log_kirli, tekrarlar atıldıktan sonra): hangi alan boş, kaç satır; birden fazla
   alanı boş satır var mı. Toplu soruların dışarıda bıraktığı satırlar bundan çıkıyor (soru 3: durum · soru 4: ip, ajan).
3. Akış (Adım 11, deney patlama): 1 dakikalık sayım ve uyarı pencereleri → analiz/sonuc/akis_patlama_*.csv (Türkiye saati).
Sonuç: ekrana ve kanit/adim13_bulgu.csv dosyasına.
"""
import csv, os
from pyspark.sql import SparkSession, functions as F

HAM, TABLO, KIRLI = "s3a://ham/log/", "s3a://tablolar/log", "s3a://tablolar/log_kirli"
AKIS = "s3a://tablolar/akis/patlama"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]

spark = SparkSession.builder.appName("adim13-bulgu-olcum").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
MAKINE = f"Spark {spark.version} local · {os.cpu_count()} çekirdek"
VERI = "3 M olay · 14 gün (--bitis 2026-12-04) · grup G231210044"
satirlar = []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<40} {deger:>10} {birim}")


# ── 1. Ham satırlarda alan alan kusur ──────────────────────────────────────
print("[1] Ham JSON · alan başına eksik / boş satır")
ham = spark.read.text(HAM)
ifadeler = []
for a in ALANLAR:
    ifadeler += [F.sum((F.instr("value", f'"{a}":') == 0).cast("int")).alias(f"eksik_{a}"),
                 F.sum(F.col("value").rlike(f'"{a}":\\s*null').cast("int")).alias(f"bos_{a}")]
s = ham.agg(F.count("*").alias("n"), *ifadeler).first()
for a in ALANLAR:
    kaydet(f"kirli_ham_{a}_eksik", s[f"eksik_{a}"], "satır", f"ham JSON · '\"{a}\":' anahtarı yok")
    kaydet(f"kirli_ham_{a}_bos", s[f"bos_{a}"], "satır", f"ham JSON · \"{a}\": null")

# ── 2. Karantina: tekrar atıldıktan sonra hangi alan boş ───────────────────
print("\n[2] Karantina tablosu · bos_alanlar başına satır")
kirli = spark.read.format("delta").load(KIRLI)
toplam = kirli.count()
coklu = kirli.filter(F.col("bos_alanlar").contains(",")).count()
dagilim = {r["bos_alanlar"]: r["count"] for r in kirli.groupBy("bos_alanlar").count().collect()}
kaydet("kirli_karantina_toplam", toplam, "satır", f"{KIRLI} · count()")
kaydet("kirli_karantina_birden_cok_alan", coklu, "satır", "bos_alanlar'da birden çok alan olan satır")
for a in ["ip_takma", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]:
    kaydet(f"kirli_karantina_{a}", dagilim.get(a, 0), "satır", f"yalnızca {a} boş (Delta'da ip → ip_takma, KVKK)")
tablo_n = spark.read.format("delta").load(TABLO).count()
kaydet("kirli_delta_satir", tablo_n, "satır", f"{TABLO} · count() · kirli satırlar da içinde (atılmadı)")

# ── 3. Akış çıktısı (patlama deneyi) → grafik için küçük CSV ────────────────
print("\n[3] Akış · patlama deneyi")
TR = lambda c: F.date_format(F.from_utc_timestamp(c, "Europe/Istanbul"), "yyyy-MM-dd HH:mm")
sayim = (spark.read.format("delta").load(f"{AKIS}/sayim")
              .select(TR("pencere_bas").alias("dakika_tr"), "istek", "durumlu", "hata_5xx").orderBy("dakika_tr"))
uyari = (spark.read.format("delta").load(f"{AKIS}/uyarilar")
              .select(TR("pencere_bas").alias("pencere_bas_tr"), TR("pencere_bit").alias("pencere_bit_tr"),
                      "istek", "hata_5xx", F.round("oran", 4).alias("oran")).orderBy("pencere_bas_tr"))
os.makedirs("/kit/analiz/sonuc", exist_ok=True)
for ad, df in [("akis_patlama_sayim", sayim), ("akis_patlama_uyarilar", uyari)]:
    rows = df.collect()
    with open(f"/kit/analiz/sonuc/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([[str(v) for v in r] for r in rows])
    kaydet(f"{ad}_satir", len(rows), "satır", f"{AKIS} → analiz/sonuc/{ad}.csv")

with open("/kit/kanit/adim13_bulgu.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("\n✓ kanit/adim13_bulgu.csv yazıldı")
spark.stop()
