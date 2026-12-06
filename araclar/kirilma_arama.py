# -*- coding: utf-8 -*-
"""Adım 14 · Z11 — arama deposu (tek Elasticsearch düğümü) durunca arama sorgusu ve Kibana ne yapıyor?

is/kirilma_deneyi.sh çağırır: önce → docker compose stop elasticsearch → kesik → start → sonra
  docker compose exec araclar python araclar/kirilma_arama.py --asama once|kesik|sonra
Arama: Adım 12'nin A1 sorgusu (3 Aralık, ürün sayfaları, 5xx, en yavaş 10) — elasticsearch istemcisi, varsayılan
ayarlar. Kibana: /api/status (panonun sunucusu). Sonuç: ekrana ve kanit/kirilma-deneyi.csv (aynı adlı satırlar değişir).
"""
import argparse, csv, json, os, time, urllib.request
from elasticsearch import Elasticsearch

ap = argparse.ArgumentParser()
ap.add_argument("--asama", required=True, choices=["once", "kesik", "sonra"])
a = ap.parse_args()
CSV = "/kit/kanit/kirilma-deneyi.csv"
A1 = {"bool": {"filter": [{"match": {"yol.agac": "/urun"}}, {"range": {"durum": {"gte": 500}}},      # arama_olcum.py A1
                          {"range": {"olay_zamani": {"gte": "2026-12-03T00:00:00+03:00", "lt": "2026-12-04T00:00:00+03:00"}}}]}}
satirlar = []


def olc(ad, fn, nasil):
    t0 = time.perf_counter()
    try:
        sonuc, hata = fn(), ""
    except Exception as e:
        sonuc, hata = "HATA", f"{type(e).__name__}: {str(e).splitlines()[0][:160]}"
    sure = (time.perf_counter() - t0) * 1000
    print(f"  {ad} {a.asama}: {sonuc} · {sure:.1f} ms" + (f" · {hata}" if hata else ""))
    satirlar.append([f"kirilma_{ad}_{a.asama}_sure", round(sure, 1), "ms", f"{sonuc}{' · ' + hata if hata else ''} · {nasil}"])
    satirlar.append([f"kirilma_{ad}_{a.asama}_basarili", int(hata == ""), "evet=1", nasil])


es = Elasticsearch("http://elasticsearch:9200")
olc("es_arama", lambda: f"{es.search(index='web-loglari', query=A1, size=10, sort=[{'sure_ms': 'desc'}], track_total_hits=True)['hits']['total']['value']} eşleşme",
    "A1 arama (Adım 12) · elasticsearch-py varsayılan ayarlar · Elasticsearch 8.15.3 tek düğüm")
olc("kibana", lambda: json.loads(urllib.request.urlopen("http://kibana:5601/api/status", timeout=30).read())["status"]["overall"]["level"],
    "Kibana /api/status overall.level · Kibana 8.15.3")

eski = []
if os.path.exists(CSV):
    with open(CSV, encoding="utf-8", newline="") as f:
        eski = [r for r in list(csv.reader(f))[1:] if r[0] not in {s[0] for s in satirlar}]
with open(CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(eski + satirlar)
