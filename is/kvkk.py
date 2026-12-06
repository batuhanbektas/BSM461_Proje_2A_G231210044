# -*- coding: utf-8 -*-
"""KVKK (rapor/adim3-4.md, KVKK notu) — IP takma adı, bütün Spark işleri için tek yerde.

takma_ad(sutun) = HMAC-SHA256(IP_TUZ, ip), onaltılık 64 karakter. Aynı IP her zaman aynı takma adı alır
(IP başına sayım, sıcak IP, join korunur), tuzu bilmeyen IP'ye geri dönemez.
Ham IP yalnızca ham katmanda (s3://ham/log/) ve Kafka'da kalır; işlenmiş katman, Delta, MongoDB ve
Elasticsearch yalnızca takma adı görür.

Tuz depoda değil: proje kökündeki .env dosyası (git'e girmez, .gitignore) → docker-compose.yml spark
kapsayıcısına IP_TUZ olarak geçirir. Örnek: .env.ornek. Tuz yoksa iş başlamadan durur — tuzu herkesin
bildiği bir yedek değere düşmek takma adı geri çevrilebilir yapar (2.000 IP denenerek).

Python UDF (Spark ifadesi değil): tuz explain çıktısına sabit olarak düşmesin diye (kanit/explain-*.txt depoda).
"""
import hashlib, hmac, os
from pyspark.sql import functions as F


def tuz():
    t = os.environ.get("IP_TUZ", "").strip()
    if not t or t == "buraya-uzun-rastgele-bir-deger":                   # .env.ornek'teki yer tutucu
        raise SystemExit("IP_TUZ yok: proje kökünde .env dosyası oluşturun (örnek: .env.ornek), sonra "
                         "docker compose up -d spark — tuz olmadan IP takma ada çevrilemez")
    return t


def takma_ad(sutun):
    anahtar = tuz().encode()

    def hmac_sha256(ip):                 # iç fonksiyon: Spark işçilerine değeriyle gider (modül içe aktarılmaz)
        return None if ip is None else hmac.new(anahtar, ip.encode(), hashlib.sha256).hexdigest()

    return F.udf(hmac_sha256, "string")(sutun)
