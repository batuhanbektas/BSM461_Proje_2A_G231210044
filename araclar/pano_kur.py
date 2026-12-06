# -*- coding: utf-8 -*-
"""Adım 12 · Z9 — Kibana panosu: web-loglari indeksinden operasyon panosu (kodla, elle tıklamadan).

Önkoşul: is/arama_yukle.py çalışmış, Kibana açık olmalı (docker compose --profile pano up -d).
Çalıştırma:
  docker compose exec araclar python araclar/pano_kur.py
  → pano/web-loglari.ndjson (Kibana kayıtlı nesneleri) yazılır ve Kibana'ya yüklenir (_import, üzerine yazar)
  → http://localhost:5601/app/dashboards#/view/web-loglari-pano

Pano (Türkiye saati, 14 gün):
  1. Saat başına istek                         — date_histogram
  2. Saat başına 5xx oranı, %20 uyarı eşiğiyle — date_histogram + filter (Adım 11'in eşiği)
  3. 5xx sayısına göre ilk 10 yol              — filter + terms (arama_olcum.py T3)
  4. Kurum türüne göre bot oranı               — terms + filter (toplu işin soru 4'ü)
  5. 5xx istekler tablosu                      — kayıtlı arama (Discover), en yeniden eskiye
Grafikler Vega-Lite (Kibana'nın Vega görselleştirmesi): sorgu gövdesi elle yazılıyor → arama_olcum.py'deki
sorgularla aynı toplama; "%context%" panonun zaman aralığını ve filtresini sorguya ekliyor.
Güncelleme: pano her açılışta ve yenilemede indeksi sorgular; indeks toplu işten sonra arama_yukle.py ile yenilenir.
"""
import json, os, urllib3

KIBANA = os.environ.get("KIBANA_ADRES", "http://kibana:5601")
NDJSON = "/kit/pano/web-loglari.ndjson"
DV = "web-loglari-dv"
BAS, SON = "2026-11-19T21:00:00.000Z", "2026-12-04T00:00:00.000Z"     # 14 gün, Türkiye saatiyle 20 Kas 00:00 – 4 Ara 03:00
MAVI, KIRMIZI, GRI = "#4c78a8", "#d62728", "#7f7f7f"


def vega(baslik, govde, ozellik, donusum, isaret, x, y, katman=None):
    # başlık panelin başlığı olur; Vega'ya "title" verilmiyor (iki kez yazılmasın)
    spec = {"$schema": "https://vega.github.io/schema/vega-lite/v5.json",
            "description": baslik, "autosize": {"type": "fit", "contains": "padding"},
            "data": {"url": {"index": "web-loglari", "%context%": True, "%timefield%": "olay_zamani", "body": govde},
                     "format": {"property": ozellik}},
            "transform": donusum}
    ana = {"mark": isaret, "encoding": {"x": x, "y": y, "tooltip": [x, y]}}
    spec.update({"layer": [ana] + katman} if katman else ana)
    return spec


SAAT = {"date_histogram": {"field": "olay_zamani", "fixed_interval": "1h", "time_zone": "Europe/Istanbul", "min_doc_count": 1}}
ZAMAN = {"field": "zaman", "type": "temporal", "title": None,
         "axis": {"format": "%d %b", "tickCount": {"interval": "day", "step": 1}}}
BOT = {"bool": {"should": [{"prefix": {"ajan.ham": "Googlebot"}}, {"prefix": {"ajan.ham": "curl"}}]}}
grafikler = {
    "web-loglari-istek": vega(
        "Saat başına istek (Türkiye saati)", {"size": 0, "aggs": {"saat": SAAT}}, "aggregations.saat.buckets",
        [{"calculate": "toDate(datum.key)", "as": "zaman"}],
        {"type": "bar", "color": MAVI}, ZAMAN, {"field": "doc_count", "type": "quantitative", "title": "istek / saat"}),
    "web-loglari-5xx": vega(
        "Saat başına 5xx oranı — kesikli çizgi: uyarı eşiği %20",
        {"size": 0, "aggs": {"saat": {**SAAT, "aggs": {"hata": {"filter": {"range": {"durum": {"gte": 500}}}}}}}},
        "aggregations.saat.buckets",
        [{"calculate": "toDate(datum.key)", "as": "zaman"}, {"calculate": "datum.hata.doc_count / datum.doc_count", "as": "oran"}],
        {"type": "line", "color": KIRMIZI, "strokeWidth": 2}, ZAMAN,
        {"field": "oran", "type": "quantitative", "title": "5xx oranı", "axis": {"format": "%"}},
        katman=[{"mark": {"type": "rule", "color": GRI, "strokeDash": [4, 4]}, "encoding": {"y": {"datum": 0.2}}}]),
    "web-loglari-yol": vega(
        "5xx sayısına göre ilk 10 yol",
        {"size": 0, "aggs": {"h": {"filter": {"range": {"durum": {"gte": 500}}},
                                   "aggs": {"yol": {"terms": {"field": "yol", "size": 10}}}}}},
        "aggregations.h.yol.buckets", [],
        {"type": "bar", "color": KIRMIZI}, {"field": "doc_count", "type": "quantitative", "title": "5xx istek"},
        {"field": "key", "type": "nominal", "title": None, "sort": "-x"}),
    "web-loglari-bot": vega(
        "Kurum türüne göre bot oranı (Googlebot, curl)",
        {"size": 0, "aggs": {"k": {"terms": {"field": "kurum_turu", "size": 10}, "aggs": {"bot": {"filter": BOT}}}}},
        "aggregations.k.buckets", [{"calculate": "datum.bot.doc_count / datum.doc_count", "as": "oran"}],
        {"type": "bar", "color": MAVI}, {"field": "oran", "type": "quantitative", "title": "bot oranı", "axis": {"format": "%"}},
        {"field": "key", "type": "nominal", "title": None, "sort": "-x"}),
}
ARAMA = "web-loglari-5xx-istekler"


def kaynak(sorgu):
    return {"searchSourceJSON": json.dumps({"query": {"query": sorgu, "language": "kuery"}, "filter": [],
                                            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}


DV_REF = [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DV}]
nesneler = [{"type": "index-pattern", "id": DV, "attributes": {"title": "web-loglari", "name": "web-loglari",
                                                              "timeFieldName": "olay_zamani"}, "references": []}]
for id_, spec in grafikler.items():
    nesneler.append({"type": "visualization", "id": id_, "references": [], "attributes": {
        "title": spec["description"], "description": "", "uiStateJSON": "{}", "version": 1,
        "visState": json.dumps({"title": spec["description"], "type": "vega", "aggs": [],
                                "params": {"spec": json.dumps(spec, ensure_ascii=False, indent=1)}}, ensure_ascii=False),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}}})
nesneler.append({"type": "search", "id": ARAMA, "references": DV_REF, "attributes": {
    "title": "5xx istekler (en yeni önce)", "description": "",
    "columns": ["yol", "durum", "sure_ms", "yontem", "ajan", "ulke", "kurum_turu"], "sort": [["olay_zamani", "desc"]],
    "kibanaSavedObjectMeta": kaynak("durum >= 500")}})

# Yerleşim: 48 sütunluk ızgara. Üstte iki zaman serisi (tam genişlik), altta iki çubuk yan yana, en altta tablo.
yerlesim = [("web-loglari-istek", "visualization", 0, 0, 48, 11), ("web-loglari-5xx", "visualization", 0, 11, 48, 11),
            ("web-loglari-yol", "visualization", 0, 22, 24, 13), ("web-loglari-bot", "visualization", 24, 22, 24, 13),
            (ARAMA, "search", 0, 35, 48, 15)]
paneller, refler = [], []
for i, (id_, tur, x, y, w, h) in enumerate(yerlesim, 1):
    paneller.append({"version": "8.15.3", "type": tur, "panelIndex": str(i), "panelRefName": f"panel_{i}",
                     "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)}, "embeddableConfig": {"enhancements": {}}})
    refler.append({"name": f"{i}:panel_{i}", "type": tur, "id": id_})
nesneler.append({"type": "dashboard", "id": "web-loglari-pano", "references": refler, "attributes": {
    "title": "Web logları — operasyon panosu (14 gün)",
    "description": "Adım 12 · Z9 · indeks web-loglari · araclar/pano_kur.py",
    "panelsJSON": json.dumps(paneller), "timeRestore": True, "timeFrom": BAS, "timeTo": SON,
    "refreshInterval": {"pause": True, "value": 0},
    "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}}})

os.makedirs(os.path.dirname(NDJSON), exist_ok=True)
metin = "\n".join(json.dumps(n, ensure_ascii=False) for n in nesneler) + "\n"
with open(NDJSON, "w", encoding="utf-8", newline="\n") as f:
    f.write(metin)
c = urllib3.request("POST", f"{KIBANA}/api/saved_objects/_import?overwrite=true", headers={"kbn-xsrf": "true"},
                    fields={"file": ("web-loglari.ndjson", metin.encode(), "application/ndjson")})
sonuc = json.loads(c.data)
if c.status != 200 or not sonuc.get("success"):
    raise SystemExit(f"Kibana içe aktarma başarısız ({c.status}): {json.dumps(sonuc, ensure_ascii=False)[:800]}")
print(f"✓ {sonuc['successCount']} nesne Kibana'ya yüklendi · {NDJSON}")
print("  http://localhost:5601/app/dashboards#/view/web-loglari-pano")
