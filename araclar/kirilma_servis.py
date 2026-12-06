# -*- coding: utf-8 -*-
"""Adım 14 · Z11 — servis deposu (tek mongod) durunca IP kartı sorgusu (E1, Adım 9) ne yapıyor?

is/kirilma_deneyi.sh çağırır: önce → docker compose stop mongo → kesik → docker compose start mongo → sonra
  docker compose exec araclar python araclar/kirilma_servis.py --asama once|kesik|sonra
İstemci servis_olcum.py ile aynı: pymongo, varsayılan ayarlar (sunucu seçme zaman aşımı 30 s). Sorgu: rastgele bir
ip_hash için find_one. Sonuç: ekrana ve kanit/kirilma-deneyi.csv dosyasına (aynı adlı satırlar değiştirilir).
"""
import argparse, csv, os, random, time
from pymongo import MongoClient
from ortak import MONGO_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--asama", required=True, choices=["once", "kesik", "sonra"])
a = ap.parse_args()
CSV = "/kit/kanit/kirilma-deneyi.csv"
NASIL = "E1 IP kartı · find_one(_id = ip_hash) · pymongo varsayılan ayarlar (serverSelectionTimeoutMS 30000) · " \
        "MongoDB 7.0 tek mongod (Docker) · istemci araclar kapsayıcısı"

if a.asama == "kesik":
    hashler = open("/tmp/kirilma_ip_hash.txt").read().split()
else:
    hashler = [d["_id"] for d in MongoClient(MONGO_ADRES)["bsm461"].ip_ozet.find({}, {"_id": 1})]
    open("/tmp/kirilma_ip_hash.txt", "w").write("\n".join(hashler))     # depo kapalıyken de bir anahtar sorulabilsin
vt = MongoClient(MONGO_ADRES)["bsm461"]                                  # her aşamada yeni istemci (yeni bağlantı)
t0 = time.perf_counter()
try:
    belge = vt.ip_ozet.find_one({"_id": random.choice(hashler)})
    sonuc, hata = ("belge geldi" if belge else "belge yok"), ""
except Exception as e:
    sonuc, hata = "HATA", f"{type(e).__name__}: {str(e).splitlines()[0][:160]}"
sure = (time.perf_counter() - t0) * 1000
print(f"  mongo {a.asama}: {sonuc} · {sure:.1f} ms" + (f" · {hata}" if hata else ""))

satirlar = [[f"kirilma_mongo_{a.asama}_sure", round(sure, 1), "ms", f"{sonuc}{' · ' + hata if hata else ''} · {NASIL}"],
            [f"kirilma_mongo_{a.asama}_basarili", int(sonuc == "belge geldi"), "evet=1", NASIL]]
eski = []
if os.path.exists(CSV):
    with open(CSV, encoding="utf-8", newline="") as f:
        eski = [r for r in list(csv.reader(f))[1:] if r[0] not in {s[0] for s in satirlar}]
with open(CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(eski + satirlar)
