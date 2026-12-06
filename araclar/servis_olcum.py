# -*- coding: utf-8 -*-
"""Adım 9 · Z6 ölçümleri — servis deposunun erişim desenleri p99 ≤ 200 ms sınırını tutuyor mu, gömme mi referans mı?

Önkoşul: araclar/servis_yukle.py çalışmış olmalı (bu betik yüklemeyi bir kez daha yapıp süresini de ölçer).
Çalıştırma:
  docker compose exec araclar python araclar/servis_olcum.py

1. Erişim desenleri E1–E4: her biri 100 ısınma + 1.000 sorgu, rastgele anahtarla (tohum 461); p50 / p95 / p99 / en büyük.
2. E4'ün indekssiz hâli ($natural ipucu → koleksiyon taraması + bellekte sıralama) ve explain'deki taranan belge sayısı.
3. Gömme ↔ referans: aynı "IP kartı" (toplamlar + ülke/kurum + günlük dizi) iki modelde:
     gömülü     → ip_ozet'ten tek find_one
     referans   → ref_ip_ozet + ref_ip_bilgisi + ref_ip_gunluk (3 koleksiyon), $lookup ile tek sorgu
                  ve uygulamada 3 ayrı find (ikisi de ölçülür). Referans koleksiyonları ölçümden sonra silinir.
4. Belge boyutu (BSON) ve 365 günlük saklamada gömülü dizinin büyümesi (hesap).
5. Shard taslağı: ip_hash'e göre 4 shard'a dağıtılsaydı trafik payları (hesap — gerçek shard kurulmadı).
Sonuç: ekrana ve kanit/adim9_servis.csv dosyasına.
"""
import csv, math, random, statistics, time
import bson
from pymongo import MongoClient
from ortak import MONGO_ADRES
from servis_yukle import VT, yukle

ISINMA, TEKRAR, SHARD = 100, 1000, 4
random.seed(461)
istemci = MongoClient(MONGO_ADRES)
vt = istemci[VT]
SURUM = istemci.server_info()["version"]
MAKINE = (f"MongoDB {SURUM} tek düğüm (Docker) · istemci pymongo, araclar kapsayıcısı (aynı makine, ağ gecikmesi yok) · "
          f"Windows 11, Docker Desktop (WSL2)")
VERI = "toplu_is.py sonuçları · 3 M olay · 14 gün (--bitis 2026-12-04) · grup G231210044"
satirlar = []


def kaydet(ad, deger, birim, nasil):
    satirlar.append([ad, deger, birim, f"{nasil} · {VERI} · {MAKINE}"])
    print(f"  {ad:<42} {deger:>10} {birim}")


def olc(sorgu, parametreler):
    """Her çağrı: parametre üret → sorgu → sonucu tamamen al. ms cinsinden süre listesi."""
    for _ in range(ISINMA):
        sorgu(parametreler())
    sureler = []
    for _ in range(TEKRAR):
        p = parametreler()
        t0 = time.perf_counter()
        sorgu(p)
        sureler.append((time.perf_counter() - t0) * 1000)
    return sureler


def yuzdelik(sureler, q):
    s = sorted(sureler)
    return s[math.ceil(q / 100 * len(s)) - 1]                       # en yakın sıra (nearest-rank) yöntemi


def rapor_et(kisa, sureler, aciklama):
    for q in (50, 95, 99):
        kaydet(f"servis_{kisa}_p{q}", round(yuzdelik(sureler, q), 2), "ms", f"{aciklama} · {ISINMA} ısınma + {TEKRAR} sorgu")
    kaydet(f"servis_{kisa}_en_buyuk", round(max(sureler), 2), "ms", "aynı ölçüm")


# ── 0. Yükleme (ikinci kez → idempotent) ───────────────────────────────────
sayilar, sure = yukle()
kaydet("servis_yukleme_suresi", round(sure, 2), "s",
       "servis_yukle.yukle(): S3 Parquet oku + 3 koleksiyona upsert + indeks · " +
       ", ".join(f"{k} {v}" for k, v in sayilar.items()) + " belge (tekrar çalıştırınca sayılar değişmiyor)")
for ad, n in sayilar.items():
    kaydet(f"servis_{ad}_belge", n, "adet", "count_documents")

# ── 1. Erişim desenleri ────────────────────────────────────────────────────
hashler = [d["_id"] for d in vt.ip_ozet.find({}, {"_id": 1})]
gunler = sorted({d["tr_tarih"] for d in vt.saatlik_trafik.find({}, {"tr_tarih": 1})})


def ertesi(gun):
    return f"{gun}T99"                     # "YYYY-MM-DDT00" … "T23" < "T99" → günün 24 saati


E = {
    "e1_ip_ozet": (lambda h: vt.ip_ozet.find_one({"_id": h}), lambda: random.choice(hashler),
                   "E1 bir IP'nin özeti · find_one(_id = ip_hash)"),
    "e2_gun_saatlik": (lambda g: list(vt.saatlik_trafik.find({"_id": {"$gte": g, "$lt": ertesi(g)}}).sort("_id", 1)),
                       lambda: random.choice(gunler), "E2 bir günün saatlik trafiği · _id aralığı, ≤ 24 belge"),
    "e3_bot_grup": (lambda _: list(vt.bot_grup.find({}).sort("istek", -1)), lambda: None,
                    "E3 ülke × kurum bot oranı · 16 belgenin tamamı"),
    "e4_en_cok_ip": (lambda _: list(vt.ip_ozet.find({}, {"gunluk": 0}).sort("istek", -1).limit(10)), lambda: None,
                     "E4 en çok istek atan 10 IP · istek_azalan indeksi"),
}
for kisa, (sorgu, param, aciklama) in E.items():
    rapor_et(kisa, olc(sorgu, param), aciklama)

# ── 2. E4 indekssiz ────────────────────────────────────────────────────────
rapor_et("e4_indekssiz", olc(lambda _: list(vt.ip_ozet.find({}, {"gunluk": 0}).sort("istek", -1).limit(10)
                                             .hint([("$natural", 1)])), lambda: None),
         "E4 indekssiz · hint($natural) → koleksiyon taraması + bellekte sıralama")
for kisa, ipucu in [("e4", "istek_azalan"), ("e4_indekssiz", [("$natural", 1)])]:
    plan = vt.ip_ozet.find({}, {"gunluk": 0}).sort("istek", -1).limit(10).hint(ipucu).explain()
    kaydet(f"servis_{kisa}_taranan_belge", plan["executionStats"]["totalDocsExamined"], "adet",
           "explain() executionStats.totalDocsExamined")

# ── 3. Gömme ↔ referans: IP kartı ──────────────────────────────────────────
for ad in ("ref_ip_ozet", "ref_ip_bilgisi", "ref_ip_gunluk"):
    vt[ad].drop()
gomulu = list(vt.ip_ozet.find({}))
vt.ref_ip_ozet.insert_many([{k: v for k, v in d.items() if k not in ("ulke", "kurum_turu", "gunluk")} for d in gomulu])
vt.ref_ip_bilgisi.insert_many([{"_id": d["_id"], "ulke": d["ulke"], "kurum_turu": d["kurum_turu"]} for d in gomulu])
vt.ref_ip_gunluk.insert_many([{"_id": f"{d['_id']}|{g['tarih']}", "ip_hash": d["_id"], **g}
                              for d in gomulu for g in d["gunluk"]])
vt.ref_ip_gunluk.create_index([("ip_hash", 1), ("tarih", 1)])
LOOKUP = [{"$lookup": {"from": "ref_ip_bilgisi", "localField": "_id", "foreignField": "_id", "as": "bilgi"}},
          {"$lookup": {"from": "ref_ip_gunluk", "localField": "_id", "foreignField": "ip_hash", "as": "gunluk",
                       "pipeline": [{"$sort": {"tarih": 1}}, {"$project": {"_id": 0, "ip_hash": 0}}]}}]


def ref_uygulama(h):
    return (vt.ref_ip_ozet.find_one({"_id": h}), vt.ref_ip_bilgisi.find_one({"_id": h}),
            list(vt.ref_ip_gunluk.find({"ip_hash": h}, {"_id": 0, "ip_hash": 0}).sort("tarih", 1)))


ornek = random.choice(hashler)
a = vt.ip_ozet.find_one({"_id": ornek})
b = list(vt.ref_ip_ozet.aggregate([{"$match": {"_id": ornek}}] + LOOKUP))[0]
assert a["gunluk"] == b["gunluk"] and a["ulke"] == b["bilgi"][0]["ulke"], "iki model aynı kartı vermiyor!"
rapor_et("kart_gomulu", olc(lambda h: vt.ip_ozet.find_one({"_id": h}), lambda: random.choice(hashler)),
         "IP kartı · gömülü model · tek find_one")
rapor_et("kart_ref_lookup", olc(lambda h: list(vt.ref_ip_ozet.aggregate([{"$match": {"_id": h}}] + LOOKUP)),
                                lambda: random.choice(hashler)),
         "IP kartı · referans model · aggregate $match + 2 × $lookup (ref_ip_gunluk ip_hash indeksli)")
rapor_et("kart_ref_uygulama", olc(ref_uygulama, lambda: random.choice(hashler)),
         "IP kartı · referans model · uygulamada 3 ayrı find (3 gidiş-dönüş)")
# collStats'ın indeks boyutu diske yazılmış hâli gösteriyor; yazma noktası (checkpoint) ~60 s'de bir. Yeni yüklenmiş
#   koleksiyon o ana kadar küçük, silme yapılmış koleksiyon büyük görünüyordu (aynı veride 32 / 200 / 560 KiB).
#   fsync her iki modeli de diske yazdırıyor → karşılaştırma aynı koşulda.
vt.client.admin.command("fsync")
for model, kols in [("gomulu", ["ip_ozet"]), ("referans", ["ref_ip_ozet", "ref_ip_bilgisi", "ref_ip_gunluk"])]:
    st = [vt.command("collStats", k) for k in kols]
    kaydet(f"servis_model_{model}_veri_boyutu", round(sum(s["size"] for s in st) / 1024, 1), "KiB",
           "collStats size (sıkıştırmasız BSON) · " + ", ".join(f"{k} {s['count']} belge" for k, s in zip(kols, st)))
    kaydet(f"servis_model_{model}_indeks_boyutu", round(sum(s["totalIndexSize"] for s in st) / 1024, 1), "KiB",
           "collStats totalIndexSize")
for ad in ("ref_ip_ozet", "ref_ip_bilgisi", "ref_ip_gunluk"):
    vt[ad].drop()

# ── 4. Belge boyutu ve 365 günlük büyüme ───────────────────────────────────
boyutlar = [len(bson.encode(d)) for d in gomulu]
oge = statistics.mean(len(bson.encode({"0": g})) - 5 for d in gomulu for g in d["gunluk"])   # 5 B: boş belge başlığı
bos = statistics.mean(len(bson.encode({k: v for k, v in d.items() if k != "gunluk"})) for d in gomulu)
kaydet("servis_ip_belge_ortalama", round(statistics.mean(boyutlar)), "B",
       f"bson.encode · {len(gomulu)} ip_ozet belgesi · günlük dizi ≤ 15 öğe")
kaydet("servis_ip_belge_en_buyuk", max(boyutlar), "B", "aynı")
kaydet("servis_gunluk_oge_boyutu", round(oge, 1), "B", "günlük dizinin bir öğesi (tarih, istek, hata_5xx), BSON")
kaydet("servis_belge_365gun_tahmini", round((bos + 365 * oge) / 1024, 1), "KiB",
       "HESAP: dizisiz belge + 365 × öğe (saklama süresi 365 gün, senaryo kartı) · MongoDB belge sınırı 16 MiB")

# ── 5. Shard taslağı: ip_hash'e göre 4 shard ───────────────────────────────
toplam = sum(d["istek"] for d in gomulu)
en_cok = max(gomulu, key=lambda d: d["istek"])
pay = [0] * SHARD
belge = [0] * SHARD
for d in gomulu:
    s = int(d["_id"][:8], 16) % SHARD               # HESAP: hash'in ilk 32 biti mod 4 (MongoDB'nin hashed anahtarı değil)
    pay[s] += d["istek"]
    belge[s] += 1
kaydet("servis_en_cok_ip_istek_payi", round(100 * en_cok["istek"] / toplam, 2), "%",
       f"en çok istek atan IP ({en_cok['ulke']} · {en_cok['kurum_turu']}) ÷ ip'si dolu bütün istekler · akışta güncellemelerin bu payı tek belgeye")
kaydet("servis_en_cok_ip_istek", en_cok["istek"], "adet",
       f"en çok istek atan IP'nin ip_ozet.istek değeri · {len(en_cok['gunluk'])} TR günü")
kaydet("servis_shard4_en_dolu_istek_payi", round(100 * max(pay) / toplam, 1), "%",
       f"HESAP: ip_hash ilk 32 bit mod {SHARD} · shard başına istek payı: " + ", ".join(f"%{100*p/toplam:.1f}" for p in pay))
kaydet("servis_shard4_en_dolu_belge_payi", round(100 * max(belge) / len(gomulu), 1), "%",
       "aynı hesap · shard başına belge sayısı: " + ", ".join(map(str, belge)))

with open("/kit/kanit/adim9_servis.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(satirlar)
print("\n✓ kanit/adim9_servis.csv yazıldı")
