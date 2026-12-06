# -*- coding: utf-8 -*-
"""Adım 9 · Z6 — toplu işin sonuçlarını servis deposuna (MongoDB) yükler.

Önkoşul: is/toplu_is.py --sablon log çalışmış olmalı (s3://islenmis/sonuc/{soru3,soru4,ip_ozet}/).
Çalıştırma:
  docker compose --profile servis up -d
  docker compose exec araclar python araclar/servis_yukle.py

Veritabanı bsm461, üç koleksiyon (veri modeli: rapor/adim9-servis.md):
  saatlik_trafik  _id "2026-11-20T03"  (TR günü + saat)  ← soru 3 · bir günün 24 saati = _id aralık sorgusu
  bot_grup        _id "TR|veri-merkezi"                  ← soru 4 · 16 belge
  ip_ozet         _id ip_hash (HMAC-SHA256)              ← IP özeti · ülke/kurum ve günlük dizi belgeye GÖMÜLÜ
Her belge _id ile değiştir-ya-da-ekle (upsert) yazılır → betik kaç kez çalışırsa çalışsın aynı sonuç (idempotent).
Yeni sonuçta olmayan _id'ler silinir: koleksiyon her yüklemeden sonra toplu işin son sonucuyla birebir aynı
(ör. IP_TUZ değişince eski takma adlı ip_ozet belgeleri kalmaz).
"""
import time
from datetime import datetime, timezone
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from pymongo import MongoClient, ReplaceOne, DESCENDING
from ortak import MONGO_ADRES, S3_ADRES, S3_ANAHTAR, S3_GIZLI

VT = "bsm461"


def oku(ad):
    s3 = pafs.S3FileSystem(access_key=S3_ANAHTAR, secret_key=S3_GIZLI, scheme="http",
                           endpoint_override=S3_ADRES.split("://")[1])
    return pq.read_table(f"islenmis/sonuc/{ad}/", filesystem=s3).to_pylist()


def belgeler():
    simdi = datetime.now(timezone.utc)
    saatlik = [{"_id": f"{r['tr_tarih']}T{r['tr_saat']:02d}", "tr_tarih": str(r["tr_tarih"]), "tr_saat": r["tr_saat"],
                "istek": r["istek"], "durumlu": r["durumlu"], "hata_5xx": r["hata_5xx"],
                "hata_orani": round(r["hata_5xx"] / r["durumlu"], 4) if r["durumlu"] else None,
                "yuklenme": simdi} for r in oku("soru3")]
    bot = [{"_id": f"{r['ulke']}|{r['kurum_turu']}", "ulke": r["ulke"], "kurum_turu": r["kurum_turu"],
            "istek": r["istek"], "bot_istek": r["bot_istek"], "bot_orani": round(r["bot_istek"] / r["istek"], 4),
            "ip_sayisi": r["ip_sayisi"], "yuklenme": simdi} for r in oku("soru4")]
    # KARAR (Adım 9, Z6): ülke/kurum ve günlük dizi ip_ozet belgesine gömülü — IP kartı tek okumayla geliyor
    #   (gömülü p99 vs referans $lookup: kanit/olcumler.csv servis_kart_*). Dizi sınırlı: günde 1 öğe, 365 gün saklamada
    #   en çok 365 öğe (servis_belge_365gun_tahmini, 16 MiB sınırının çok altında).
    ip = [{"_id": r["ip_hash"], "ulke": r["ulke"], "kurum_turu": r["kurum_turu"],
           "istek": r["istek"], "durumlu": r["durumlu"], "hata_5xx": r["hata_5xx"], "bot_istek": r["bot_istek"],
           "ilk_gorulme": r["ilk_gorulme"], "son_gorulme": r["son_gorulme"],
           "gunluk": [{"tarih": str(g["tr_tarih"]), "istek": g["istek"], "hata_5xx": g["hata_5xx"]} for g in r["gunluk"]],
           "yuklenme": simdi} for r in oku("ip_ozet")]
    return {"saatlik_trafik": saatlik, "bot_grup": bot, "ip_ozet": ip}


def yukle():
    """Belgeleri upsert eder; {koleksiyon: belge sayısı} ve geçen süreyi döndürür."""
    vt = MongoClient(MONGO_ADRES)[VT]
    t0 = time.perf_counter()
    sayilar = {}
    for ad, docs in belgeler().items():
        vt[ad].bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs], ordered=False)
        vt[ad].delete_many({"_id": {"$nin": [d["_id"] for d in docs]}})      # son sonuçta olmayan eski belgeler
        sayilar[ad] = vt[ad].count_documents({})
    # "En çok istek atan N IP" deseni için (E4). saatlik_trafik ve bot_grup için _id indeksi yetiyor.
    vt.ip_ozet.create_index([("istek", DESCENDING)], name="istek_azalan")
    return sayilar, time.perf_counter() - t0


if __name__ == "__main__":
    sayilar, sure = yukle()
    for ad, n in sayilar.items():
        print(f"  {VT}.{ad:<16} {n:>6} belge")
    print(f"✓ MongoDB'ye yüklendi ({sure:.2f} s) · {MONGO_ADRES}")
