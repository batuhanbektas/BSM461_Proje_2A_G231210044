# -*- coding: utf-8 -*-
"""Adım 12 · Z9 — toplu tablodan Elasticsearch indeksi (arama ve Kibana panosu için).

Çalıştırma (Elasticsearch açık olmalı: docker compose --profile arama up -d · Kibana ile: --profile pano):
  docker compose exec spark spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3 is/arama_yukle.py
  (--packages, spark-defaults.conf'taki listenin yerine geçer → kitin üç paketi de yazılmalı; dördüncüsü ES bağlayıcısı)

Kaynak: Delta s3a://tablolar/log (14 gün, Adım 8–10) · boyut: s3a://ham/boyut/log/ip_bilgisi.csv
Hedef: indeks web-loglari (her çalıştırmada silinip yeniden kurulur → yeniden çalıştırmak tekrar üretmez)
Ölçüm: yükleme süresi, belge sayısı (Delta ile karşılaştırma), indeks boyutu → kanit/adim12_arama.csv
Sorgular ve analizör karşılaştırması: araclar/arama_olcum.py
Bağlantılı hafta: H8 (ters indeks, analiz zinciri, BM25, eşleme)
"""
import csv, json, os, time, urllib.request
from pyspark.sql import SparkSession, functions as F
from kvkk import takma_ad

ES, INDEKS = "http://elasticsearch:9200", "web-loglari"
CSV = "/kit/kanit/adim12_arama.csv"


def istek(yontem, yol, govde=None):
    v = None if govde is None else json.dumps(govde).encode()
    r = urllib.request.Request(ES + yol, data=v, method=yontem, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r) as c:
            return json.loads(c.read() or b"{}")
    except urllib.error.HTTPError as h:
        if yontem == "DELETE" and h.code == 404:
            return {}
        raise RuntimeError(f"{yontem} {yol}: {h.code} {h.read().decode()[:500]}")


# KARAR (Adım 12, Z9): eşleme bizim — dinamik eşleme kapalı ("strict"): beklenmeyen alan gelirse yükleme hata verir,
#   ES alan türünü kendisi tahmin etmez (ör. durum'u long, yol'u text+keyword ikilisi yapardı → boşa yer).
#   - yol: keyword (tam eşleşme, toplama) + yol.agac (path_hierarchy: "/urun/241" → "/urun", "/urun/241";
#     "/urun" araması bütün ürün sayfalarını bulur) + yol.standart (standard analizör, karşılaştırma için).
#   - ajan: text, standard analizör ("Googlebot/2.1" → googlebot, 2.1) + ajan.ham keyword (tam değer, toplama).
#   - ip yok: KVKK (Adım 3-4) → Delta'daki ip_takma = HMAC-SHA256(IP_TUZ, ip) olduğu gibi gelir (MongoDB ip_ozet ile aynı).
#   - Türkçe analizör yok: yol ve ajan değerleri ASCII ve İngilizce kalıplar; kök bulacak Türkçe metin yok (şablon 4'ün işi).
#   - 1 birincil parça, 0 kopya: tek düğüm (kopya konacak ikinci düğüm yok); 3 M belge tek parçaya rahat sığıyor.
AYAR = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1",   # yüklerken yenileme yok
                 "analysis": {"tokenizer": {"yol_agaci": {"type": "path_hierarchy", "delimiter": "/"}},
                              "analyzer": {"yol_agaci": {"type": "custom", "tokenizer": "yol_agaci"}}}},
    "mappings": {"dynamic": "strict", "properties": {
        "olay_zamani": {"type": "date"},
        "ip_takma": {"type": "keyword"},
        "ulke": {"type": "keyword"}, "kurum_turu": {"type": "keyword"},
        "yontem": {"type": "keyword"},
        "yol": {"type": "keyword", "fields": {
            "agac": {"type": "text", "analyzer": "yol_agaci", "search_analyzer": "keyword"},
            "standart": {"type": "text", "analyzer": "standard"}}},
        "durum": {"type": "short"},
        "bayt": {"type": "integer"},
        "sure_ms": {"type": "integer"},
        "ajan": {"type": "text", "analyzer": "standard", "fields": {"ham": {"type": "keyword"}}}}},
}

spark = SparkSession.builder.appName("adim12-arama-yukle").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
MAKINE = f"Spark {spark.version} local · {os.cpu_count()} çekirdek · Elasticsearch 8.15.3 tek düğüm (heap 768 MiB)"

tablo = spark.read.format("delta").load("s3a://tablolar/log")            # ip_takma zaten takma ad (toplu_is.py)
# ülke/kurum: boyut tablosu da aynı tuzla takma ada çevrilip takma ad üzerinden join (toplu_is.py soru 4 ile aynı)
ipb = (spark.read.option("header", True).csv("s3a://ham/boyut/log/ip_bilgisi.csv")
            .select(takma_ad("ip").alias("ip_takma"), "ulke", "kurum_turu"))
belgeler = (tablo.join(F.broadcast(ipb), "ip_takma", "left")
                 .select("olay_zamani", "ip_takma", "ulke", "kurum_turu", "yontem", "yol",
                         F.col("durum").cast("short").alias("durum"), F.col("bayt").cast("int").alias("bayt"),
                         F.col("sure_ms").cast("int").alias("sure_ms"), "ajan"))
kaynak = tablo.count()

istek("DELETE", f"/{INDEKS}")
istek("PUT", f"/{INDEKS}", AYAR)
t0 = time.time()
(belgeler.write.format("org.elasticsearch.spark.sql")
         .option("es.nodes", "elasticsearch").option("es.port", "9200").option("es.nodes.wan.only", "true")
         .option("es.batch.size.entries", "5000").option("es.batch.write.refresh", "false")
         .mode("append").save(INDEKS))
sure = time.time() - t0
istek("PUT", f"/{INDEKS}/_settings", {"index": {"refresh_interval": "1s"}})
istek("POST", f"/{INDEKS}/_refresh")
istek("POST", f"/{INDEKS}/_forcemerge?max_num_segments=1")   # boyut ölçümü kararlı olsun (yükleme sonrası birleştirme)
istek("POST", f"/{INDEKS}/_flush")
# Birleştirme dönünce eski segmentlerin dosyaları hemen silinmeyebiliyor: boyut ve sorgu ölçümü (arama_olcum.py) eski
#   dosyalar diskten kalkmadan alınırsa indeks olduğundan büyük, sorgular yavaş çıkıyor (bir çalıştırmada 502 MiB
#   ölçüldü, sonra 315 MiB). Tek segment kalana ve boyut iki okumada aynı olana kadar bekleniyor.
onceki = None
for _ in range(120):
    ist = istek("GET", f"/{INDEKS}/_stats/store,segments")["indices"][INDEKS]["primaries"]
    simdiki = (ist["segments"]["count"], ist["store"]["size_in_bytes"])
    if simdiki[0] == 1 and simdiki == onceki:
        break
    onceki = simdiki
    time.sleep(5)
sayi = istek("GET", f"/{INDEKS}/_count")["count"]
ist = istek("GET", f"/{INDEKS}/_stats/store,docs")["indices"][INDEKS]["primaries"]
boyut = ist["store"]["size_in_bytes"] / 2**20

satirlar = []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {MAKINE}"])
    print(f"  {ad:<40} {deger:>12} {birim}")


V = "kaynak Delta s3a://tablolar/log (14 gün, --bitis 2026-12-04) · grup G231210044"
kaydet("es_yukleme_suresi", round(sure, 1), "s", f"Spark → ES (elasticsearch-spark 8.15.3, 5.000'lik toplu yazma, yenileme kapalı) · {V}")
kaydet("es_yukleme_hizi", round(sayi / sure), "belge/s", f"belge ÷ yükleme süresi · {V}")
kaydet("es_belge_sayisi", sayi, "adet", f"_count, yenilemeden sonra · Delta satır sayısı {kaynak} · {V}")
kaydet("es_kaynak_fark", kaynak - sayi, "adet", f"Delta satırı − ES belgesi (0 = eksiksiz) · {V}")
kaydet("es_indeks_boyutu", round(boyut, 1), "MiB", f"_stats store (birincil, forcemerge 1 segmentten sonra) · Parquet zstd aynı veri 46,4 MiB (Adım 6) · {V}")
kaydet("es_belge_basina_bayt", round(boyut * 2**20 / sayi, 1), "B", f"indeks boyutu ÷ belge · JSON olay ortalaması 178,9 B · {V}")

eski = []
if os.path.exists(CSV):
    with open(CSV, encoding="utf-8", newline="") as f:
        eski = [r for r in list(csv.reader(f))[1:] if r[0] not in {s[0] for s in satirlar}]
with open(CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(eski + satirlar)
print(f"✓ {sayi} belge · indeks {INDEKS} · {CSV}")
spark.stop()
