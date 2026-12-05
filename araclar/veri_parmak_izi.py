"""Toplu ham verinin (s3://ham/log/) beklenen veriyle birebir aynı olduğunu doğrular.

Neden: üretici 14 günlük pencereyi çalıştırıldığı güne göre seçer; --bitis verilmezse başka bir gün
başka veri çıkar (KITTEN_DEGISIKLIKLER.md §2). Bütün ölçümlerimiz şu komutun verisine dayanır:
  docker compose exec araclar python araclar/uretici.py --grup G231210044 --sablon log --toplu 3000000 --gun 14 --bitis 2026-12-04

Çalıştırma (repo kökünden):
  docker compose exec araclar python araclar/veri_parmak_izi.py
Çıktı ekrana ve kanit/veri_parmak_izi.txt dosyasına yazılır. Beklenen değerler kanit/olcumler.csv'deki
Adım 6 ölçümleridir (Spark ile ölçüldü); burada DuckDB ile bağımsız olarak yeniden sayılır.
"""
from datetime import datetime

import duckdb

ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
BEKLENEN = {                              # kaynak: kanit/olcumler.csv
    "ham_satir_sayisi": 3000000,
    "dedup_sonrasi_satir": 2994039,
    "kirli_eksik_alan": 3005,
    "kirli_bos_deger": 2978,
    "kirli_satir_sayisi": 5983,
    "ilk_tarih": "2026-11-20",
    "son_tarih": "2026-12-03",
    "en_cok_ip_son3gun": "10.68.174.40 178030",   # explain-toplu-iskelet.txt (tarih 12-01…12-03)
}

c = duckdb.connect()
c.execute("INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; "
          "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'")
# Satırlar metin olarak okunur (JSON çözülmeden) — birebir tekrar ve eksik alan sayımı ham metin üzerinden
c.execute("CREATE TABLE h AS SELECT v FROM read_csv('s3://ham/log/*/*.jsonl', columns={'v':'VARCHAR'}, "
          "header=false, delim=chr(1), quote='', escape='', auto_detect=false)")
eksik = " + ".join(f"(instr(v, '\"{a}\":') = 0)::int" for a in ALANLAR)
bos = " + ".join(f"regexp_matches(v, '\"{a}\":\\s*null')::int" for a in ALANLAR)
satir, farkli, e, b, k = c.sql(f"SELECT count(*), count(DISTINCT v), sum({eksik}), sum({bos}), "
                              f"sum((({eksik}) + ({bos}) > 0)::int) FROM h").fetchone()
ilk, son = c.sql("SELECT min(substr(json_extract_string(v,'$.olay_zamani'),1,10)), "
                 "max(substr(json_extract_string(v,'$.olay_zamani'),1,10)) FROM h").fetchone()
ip, n = c.sql("SELECT json_extract_string(v,'$.ip'), count(*) FROM (SELECT DISTINCT v FROM h) "
              "WHERE json_extract_string(v,'$.olay_zamani') >= '2026-12-01' GROUP BY 1 ORDER BY 2 DESC LIMIT 1").fetchone()
olculen = {"ham_satir_sayisi": satir, "dedup_sonrasi_satir": farkli, "kirli_eksik_alan": e, "kirli_bos_deger": b,
           "kirli_satir_sayisi": k, "ilk_tarih": ilk, "son_tarih": son, "en_cok_ip_son3gun": f"{ip} {n}"}

satirlar = [f"VERİ PARMAK İZİ · s3://ham/log/ · {datetime.now():%Y-%m-%d %H:%M}", "=" * 70]
for ad, beklenen in BEKLENEN.items():
    tamam = olculen[ad] == beklenen
    satirlar.append(f"  {'✅' if tamam else '❌'}  {ad:<22} ölçülen {olculen[ad]!s:<22} beklenen {beklenen}")
hepsi = all(olculen[a] == BEKLENEN[a] for a in BEKLENEN)
satirlar.append("\n  🎉 Veri, ölçümlerimizin verisiyle birebir aynı." if hepsi else
                "\n  ⚠️  Veri farklı — üreticiyi yukarıdaki komutla (--bitis 2026-12-04) yeniden çalıştırın.")
print("\n".join(satirlar))
with open("kanit/veri_parmak_izi.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n")
print("\n✓ kanit/veri_parmak_izi.txt yazıldı")
