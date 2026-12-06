# -*- coding: utf-8 -*-
"""Adım 12 · Z9 ölçümleri — Elasticsearch indeksi web-loglari: analizör karşılaştırması, arama ve toplama sorguları.

Önkoşul: is/arama_yukle.py çalışmış olmalı (indeks web-loglari, 14 gün).
Çalıştırma:
  docker compose exec araclar python araclar/arama_olcum.py

1. Alan başına disk kullanımı (_disk_usage): indeks neden Parquet'ten büyük, hangi alan ne kadar tutuyor.
2. Analizör karşılaştırması: aynı sorgu dört alanda (yol keyword / yol.agac path_hierarchy / yol.standart standard,
   ajan standard / ajan.ham keyword) kaç sonuç getiriyor; doğru sayı keyword alanından (Delta ile aynı).
3. Arama sorguları A1, A2 ve toplama sorguları T1–T3: 5 ısınma + 50 tekrar, istek önbelleği kapalı
   (request_cache=false) → took (ES'nin kendi süresi) ve istemci süresi p50 / p95.
4. Doğruluk: T1 ↔ toplu işin soru 3'ü (analiz/sonuc/soru3.csv, 336 saat), T2 ↔ soru 4 (soru4.csv) birebir.
Sonuç: ekrana, kanit/adim12_arama.csv ve kanit/adim12_sorgular.txt (sorguların gövdesi ve ilk sonuçları).
Bağlantılı hafta: H8 (ters indeks, analiz zinciri, eşleme)
"""
import csv, json, os, statistics, time
from elasticsearch import Elasticsearch
from ortak import ES_ADRES

INDEKS, ISINMA, TEKRAR = "web-loglari", 5, 50
CSV, METIN = "/kit/kanit/adim12_arama.csv", "/kit/kanit/adim12_sorgular.txt"
es = Elasticsearch(ES_ADRES, request_timeout=120)
MAKINE = (f"Elasticsearch {es.info()['version']['number']} tek düğüm (Docker, heap 768 MiB) · 1 parça, 0 kopya · "
          f"istemci elasticsearch-py, araclar kapsayıcısı · Windows 11, Docker Desktop (WSL2)")
VERI = "indeks web-loglari · 2.994.039 belge · 14 gün (--bitis 2026-12-04) · grup G231210044"
TR = "+03:00"
satirlar, metin = [], []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<46} {deger:>12} {birim}")


def yuzdelik(x, q):
    s = sorted(x)
    return s[max(0, -(-len(s) * q // 100) - 1)]


def ara(**g):
    return es.search(index=INDEKS, request_cache=False, **g)


def olc(ad, aciklama, govde):
    """Sorguyu 5 ısınma + 50 kez çalıştırır, süreleri kaydeder, son cevabı döndürür."""
    for _ in range(ISINMA):
        ara(**govde)
    took, istemci = [], []
    for _ in range(TEKRAR):
        t0 = time.perf_counter()
        c = ara(**govde)
        istemci.append((time.perf_counter() - t0) * 1000)
        took.append(c["took"])
    n = f"{aciklama} · {TEKRAR} tekrar ({ISINMA} ısınma), request_cache=false"
    kaydet(f"es_{ad}_took_p50", statistics.median(took), "ms", f"ES'nin bildirdiği süre (took) · {n}")
    kaydet(f"es_{ad}_took_p95", yuzdelik(took, 95), "ms", f"aynı · {n}")
    kaydet(f"es_{ad}_istemci_p50", round(statistics.median(istemci), 1), "ms", f"istemcide ölçülen (HTTP + JSON dahil) · {n}")
    kaydet(f"es_{ad}_istemci_p95", round(yuzdelik(istemci, 95), 1), "ms", f"aynı · {n}")
    metin.append(f"\n## {ad} — {aciklama}\n{json.dumps(govde, ensure_ascii=False, indent=1)}")
    return c


def say(sorgu):
    return es.count(index=INDEKS, query=sorgu)["count"]


# ── 1. Alan başına disk kullanımı ───────────────────────────────────────────
du = es.perform_request("POST", f"/{INDEKS}/_disk_usage", params={"run_expensive_tasks": "true"},
                        headers={"accept": "application/json"}).body[INDEKS]
print(f"indeks (disk kullanımı analizi): {du['store_size_in_bytes']/2**20:.1f} MiB")
for alan, d in sorted(du["fields"].items(), key=lambda x: -x[1]["total_in_bytes"]):
    if d["total_in_bytes"] < 2**19:
        continue
    parca = {"ters indeks": d["inverted_index"]["total_in_bytes"], "saklanan": d["stored_fields_in_bytes"],
             "doc_values": d["doc_values_in_bytes"], "points": d["points_in_bytes"], "norms": d["norms_in_bytes"]}
    kaydet(f"es_disk_{alan.replace('.', '_')}", round(d["total_in_bytes"] / 2**20, 1), "MiB",
           "_disk_usage?run_expensive_tasks=true · MiB: " + " · ".join(f"{k} {v/2**20:.1f}" for k, v in parca.items() if v >= 2**16))

# ── 2. Analizör karşılaştırması ─────────────────────────────────────────────
metin.append("# Adım 12 · arama_olcum.py — analizör çıktıları, sorgu gövdeleri, ilk sonuçlar\n")
for alan, deger in [("yol.agac", "/urun/241"), ("yol.standart", "/urun/241"), ("yol.standart", "/static/app.js"),
                    ("ajan", "Googlebot/2.1"), ("ajan", "Mozilla/5.0 (Windows NT 10.0)")]:
    b = [t["token"] for t in es.indices.analyze(index=INDEKS, field=alan, text=deger)["tokens"]]
    metin.append(f"_analyze {alan:<13} {deger!r:<34} → {b}")
    print(f"  _analyze {alan:<13} {deger!r:<34} → {b}")

URUN = say({"prefix": {"yol": "/urun/"}})       # doğru sayı: keyword alanında önek (Delta ile aynı değerler)
STATIK = say({"prefix": {"yol": "/static/"}})
BOT_G = say({"term": {"ajan.ham": "Googlebot/2.1"}})
karsilastirma = [
    # (ad, açıklama, sorgu, doğru sayı)
    ("yol_urun_keyword", "term yol = '/urun' (keyword, tam eşleşme)", {"term": {"yol": "/urun"}}, URUN),
    ("yol_urun_agac", "match yol.agac '/urun' (path_hierarchy)", {"match": {"yol.agac": "/urun"}}, URUN),
    ("yol_urun_standart", "match yol.standart '/urun' (standard)", {"match": {"yol.standart": "/urun"}}, URUN),
    ("yol_urun241_keyword", "term yol = '/urun/241'", {"term": {"yol": "/urun/241"}}, say({"term": {"yol": "/urun/241"}})),
    ("yol_urun241_agac", "match yol.agac '/urun/241'", {"match": {"yol.agac": "/urun/241"}}, say({"term": {"yol": "/urun/241"}})),
    ("yol_urun241_standart", "match yol.standart '/urun/241' (belirteçler urun, 241 — VEYA)",
     {"match": {"yol.standart": "/urun/241"}}, say({"term": {"yol": "/urun/241"}})),
    ("yol_static_agac", "match yol.agac '/static'", {"match": {"yol.agac": "/static"}}, STATIK),
    ("yol_app_standart", "match yol.standart 'app' (app.js tek belirteç)", {"match": {"yol.standart": "app"}},
     say({"term": {"yol": "/static/app.js"}})),
    ("ajan_bot_standart", "match ajan 'bot' (standard: googlebot tek belirteç)", {"match": {"ajan": "bot"}}, BOT_G),
    ("ajan_googlebot_standart", "match ajan 'googlebot'", {"match": {"ajan": "googlebot"}}, BOT_G),
    ("ajan_googlebot_keyword", "term ajan.ham = 'Googlebot' (keyword, sürüm eksik)", {"term": {"ajan.ham": "Googlebot"}}, BOT_G),
    ("ajan_googlebot_onek", "prefix ajan.ham 'Googlebot'", {"prefix": {"ajan.ham": "Googlebot"}}, BOT_G),
    ("ajan_bot_joker", "wildcard ajan.ham '*bot*' (baştan joker)", {"wildcard": {"ajan.ham": "*bot*"}}, BOT_G),
    ("ajan_windows_standart", "match ajan 'windows'", {"match": {"ajan": "windows"}}, say({"term": {"ajan.ham": "Mozilla/5.0 (Windows NT 10.0)"}})),
]
metin.append("\n# Analizör karşılaştırması: sorgu → sonuç (doğru sayı)")
for ad, aciklama, sorgu, dogru in karsilastirma:
    n = say(sorgu)
    durum = "doğru" if n == dogru else ("0 — bulamadı" if n == 0 else f"yanlış ({n - dogru:+,})")
    kaydet(f"es_analiz_{ad}", n, "belge", f"{aciklama} · doğru sayı {dogru} → {durum} · _count")
    metin.append(f"{aciklama:<60} {n:>10,} (doğru {dogru:,}) {durum}")

# ── 3. Arama sorguları ─────────────────────────────────────────────────────
# A1 — sorun giderme: "3 Aralık'ta ürün sayfalarında 5xx alan en yavaş 10 istek". Hepsi filtre bağlamında (puan yok,
#      önbelleklenebilir); yol.agac sayesinde 1.000 ayrı ürün yolu tek koşulla geliyor.
A1 = {"query": {"bool": {"filter": [
          {"match": {"yol.agac": "/urun"}},
          {"range": {"durum": {"gte": 500}}},
          {"range": {"olay_zamani": {"gte": f"2026-12-03T00:00:00{TR}", "lt": f"2026-12-04T00:00:00{TR}"}}}]}},
      "sort": [{"sure_ms": "desc"}], "size": 10, "track_total_hits": True,
      "_source": ["olay_zamani", "yol", "durum", "sure_ms", "ajan", "ulke"]}
c = olc("a1", "A1 arama: 2026-12-03 (TR) ürün sayfalarında 5xx alan en yavaş 10 istek", A1)
dogru = say({"bool": {"filter": [{"prefix": {"yol": "/urun/"}}, {"range": {"durum": {"gte": 500}}},
                                 {"range": {"olay_zamani": {"gte": f"2026-12-03T00:00:00{TR}", "lt": f"2026-12-04T00:00:00{TR}"}}}]}})
kaydet("es_a1_eslesen", c["hits"]["total"]["value"], "belge", f"A1'in toplam eşleşmesi · keyword öneki ile sayım {dogru}")
kaydet("es_a1_en_yavas", c["hits"]["hits"][0]["_source"]["sure_ms"], "ms", "A1'in ilk sonucunun sure_ms değeri")
metin += [f"→ {c['hits']['total']['value']:,} eşleşme; ilk 10:"] + [f"  {json.dumps(h['_source'], ensure_ascii=False)}" for h in c["hits"]["hits"]]

# A2 — güvenlik: "en çok istek atan IP'nin son 20 isteği" (IP yerine takma ad; ham IP indekste yok)
sicak = ara(size=0, aggs={"ip": {"terms": {"field": "ip_takma", "size": 1}}})["aggregations"]["ip"]["buckets"][0]
A2 = {"query": {"bool": {"filter": [{"term": {"ip_takma": sicak["key"]}}]}},
      "sort": [{"olay_zamani": "desc"}], "size": 20, "track_total_hits": True,
      "_source": ["olay_zamani", "yontem", "yol", "durum", "ajan", "ulke", "kurum_turu"]}
c = olc("a2", "A2 arama: en çok istek atan IP'nin (takma adla) son 20 isteği", A2)
kaydet("es_a2_eslesen", c["hits"]["total"]["value"], "belge", f"sıcak IP'nin istek sayısı · payı %{100*sicak['doc_count']/2994039:.2f}")
metin += [f"→ {c['hits']['total']['value']:,} eşleşme (ip_takma {sicak['key'][:12]}…); ilk 5:"] + \
         [f"  {json.dumps(h['_source'], ensure_ascii=False)}" for h in c["hits"]["hits"][:5]]

# ── 4. Toplama sorguları (+ toplu işle karşılaştırma) ──────────────────────
# T1 — soru 3'ün aynısı: Türkiye saatine göre saat başına istek, durumu dolu istek, 5xx.
T1 = {"size": 0, "aggs": {"saat": {
          "date_histogram": {"field": "olay_zamani", "calendar_interval": "1h", "time_zone": "Europe/Istanbul",
                             "format": "yyyy-MM-dd HH", "min_doc_count": 1},
          "aggs": {"durumlu": {"value_count": {"field": "durum"}},
                   "hata": {"filter": {"range": {"durum": {"gte": 500}}}}}}}}
c = olc("t1", "T1 toplama: Türkiye saatine göre saat başına istek ve 5xx (date_histogram, 14 gün)", T1)
es_saat = {b["key_as_string"]: (b["doc_count"], b["durumlu"]["value"], b["hata"]["doc_count"])
           for b in c["aggregations"]["saat"]["buckets"]}
with open("/kit/analiz/sonuc/soru3.csv", encoding="utf-8") as f:
    s3 = {f"{r['tr_tarih']} {int(r['tr_saat']):02d}": (int(r["istek"]), int(r["durumlu"]), int(r["hata_5xx"]))
          for r in csv.DictReader(f)}
fark = sorted(k for k in set(es_saat) | set(s3) if es_saat.get(k) != s3.get(k))
kaydet("es_t1_kova", len(es_saat), "saat", f"date_histogram kova sayısı · soru3.csv {len(s3)} saat")
kaydet("es_t1_soru3_fark", len(fark), "saat", "istek, durumlu veya 5xx değeri soru3.csv'den farklı olan saat (0 = birebir aynı)"
       + (f" · ilk farklar {fark[:3]}" if fark else ""))
# Her günün 5xx oranı en yüksek saati = üreticinin büyük patlaması
gunler = {}
for k, (n, d, h) in es_saat.items():
    g, s = k.split()
    if d >= 100 and (g not in gunler or h / d > gunler[g][1]):
        gunler[g] = (s, h / d)
metin.append("→ her günün 5xx oranı en yüksek saati (TR): " + " · ".join(f"{g[5:]} {s}:00 %{100*o:.0f}" for g, (s, o) in sorted(gunler.items())))
kaydet("es_t1_patlamali_gun", sum(o >= 0.20 for _, o in gunler.values()), "gün",
       f"saatlik 5xx oranı uyarı eşiğini (%20) aşan saati olan TR günü · {len(gunler)} TR takvim günü (sonuncusu 3 saat) · "
       f"durumlu ≥ 100 · patlama saatin 20 dakikası → saatlik oran ≈ (20 × %80 + 40 × %6) ÷ 60 ≈ %31 (hesap)")
diger = max(h / d for k, (n, d, h) in es_saat.items() if d >= 100 and k.split()[1] != gunler[k.split()[0]][0])
kaydet("es_t1_patlama_disi_en_yuksek", round(100 * diger, 2), "%", "günün en yüksek saati dışındaki saatlerin en yüksek 5xx oranı")

# T2 — soru 4'ün aynısı: ülke × kurum türü başına istek, bot isteği, IP sayısı (ip ve ajan dolu olanlar).
BOT = {"bool": {"should": [{"prefix": {"ajan.ham": "Googlebot"}}, {"prefix": {"ajan.ham": "curl"}}]}}
T2 = {"size": 0, "query": {"bool": {"filter": [{"exists": {"field": "ip_takma"}}, {"exists": {"field": "ajan.ham"}}]}},
      "aggs": {"ulke": {"terms": {"field": "ulke", "size": 50}, "aggs": {"kurum": {
          "terms": {"field": "kurum_turu", "size": 10},
          "aggs": {"bot": {"filter": BOT},
                   "ip": {"cardinality": {"field": "ip_takma", "precision_threshold": 3000}}}}}}}}
c = olc("t2", "T2 toplama: ülke × kurum türü başına bot oranı (terms + filter + cardinality)", T2)
es_bot = {(u["key"], k["key"]): (k["doc_count"], k["bot"]["doc_count"], k["ip"]["value"])
          for u in c["aggregations"]["ulke"]["buckets"] for k in u["kurum"]["buckets"]}
with open("/kit/analiz/sonuc/soru4.csv", encoding="utf-8") as f:
    s4 = {(r["ulke"], r["kurum_turu"]): (int(r["istek"]), int(r["bot_istek"]), int(r["ip_sayisi"])) for r in csv.DictReader(f)}
fark = sorted(k for k in set(es_bot) | set(s4) if es_bot.get(k) != s4.get(k))
kaydet("es_t2_grup", len(es_bot), "grup", f"ülke × kurum türü · soru4.csv {len(s4)} grup")
kaydet("es_t2_soru4_fark", len(fark), "grup", "istek, bot veya IP sayısı soru4.csv'den farklı olan grup (0 = birebir aynı; "
       "IP sayısı cardinality ile — 3.000'in altında kesin)" + (f" · farklar {fark[:3]}" if fark else ""))
metin.append("→ " + " · ".join(f"{u}/{k}: %{100*b/n:.1f} bot" for (u, k), (n, b, _) in sorted(es_bot.items(), key=lambda x: -x[1][0])[:6]))

# T3 — "en çok hata üreten yollar" (şablon 1'in örnek toplu sorusu): 5xx sayısına göre ilk 10 yol.
T3 = {"size": 0, "query": {"bool": {"filter": [{"range": {"durum": {"gte": 500}}}]}},
      "aggs": {"yol": {"terms": {"field": "yol", "size": 10}}}}
c = olc("t3", "T3 toplama: 5xx sayısına göre ilk 10 yol (terms)", T3)
b = c["aggregations"]["yol"]["buckets"]
kaydet("es_t3_ilk_yol_5xx", b[0]["doc_count"], "adet", f"ilk yol {b[0]['key']} · sum_other_doc_count {c['aggregations']['yol']['sum_other_doc_count']}"
       f" · doc_count_error_upper_bound {c['aggregations']['yol']['doc_count_error_upper_bound']} (tek parça → 0)")
metin.append("→ " + " · ".join(f"{x['key']} {x['doc_count']:,}" for x in b))

eski = []
if os.path.exists(CSV):
    with open(CSV, encoding="utf-8", newline="") as f:
        eski = [r for r in list(csv.reader(f))[1:] if r[0] not in {s[0] for s in satirlar}]
with open(CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(eski + satirlar)
with open(METIN, "w", encoding="utf-8") as f:
    f.write("\n".join(metin) + "\n")
print(f"✓ {CSV} · {len(satirlar)} satır · {METIN}")
