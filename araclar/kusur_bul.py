"""Adım 3–4 · web-loglari konusundaki bütün olayları baştan okur ve şunları ölçer:
  - olay başına ortalama JSON boyutu (Z1 ölçek hesabı için)
  - dört kusur: çarpık anahtar, geç olay, tekrar eden olay, kirli kayıt (her birine örnek)
  - bölüm (partition) başına olay sayısı (Z3 için ilk ipucu)
Çıktı ekrana ve kanit/kusur_raporu.txt dosyasına yazılır.

Çalıştırma (repo kökünden):
  docker compose exec araclar python araclar/kusur_bul.py
"""
import collections
import json
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

from ortak import KAFKA

KONU = "web-loglari"
ALANLAR = ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
GEC_ESIK_SN = 5          # olay_zamani, Kafka'ya yazılma anından 5 sn'den eskiyse "geç" sayılır

satirlar = []
def yaz(s=""):
    print(s)
    satirlar.append(s)

# ── 1. Konudaki bütün olayları baştan oku ────────────────────────────────────
c = Consumer({"bootstrap.servers": KAFKA, "group.id": "kusur-bul", "enable.auto.commit": False})
bolumler = sorted(c.list_topics(KONU, timeout=10).topics[KONU].partitions)
son = {}
atanacak = []
for p in bolumler:
    alt, ust = c.get_watermark_offsets(TopicPartition(KONU, p), timeout=10)
    if ust > alt:
        son[p] = ust
        atanacak.append(TopicPartition(KONU, p, alt))
c.assign(atanacak)

olaylar = []   # (bolum, offset, anahtar, deger_bayt, kafka_zamani_ms)
biten = set()
while len(biten) < len(son):
    m = c.poll(5)
    if m is None:
        break
    if m.error():
        continue
    olaylar.append((m.partition(), m.offset(), m.key(), m.value(), m.timestamp()[1]))
    if m.offset() >= son[m.partition()] - 1:
        biten.add(m.partition())
c.close()

n = len(olaylar)
yaz(f"KUSUR RAPORU · konu {KONU} · {datetime.now():%Y-%m-%d %H:%M} · toplam {n} olay · {len(bolumler)} bölüm")
yaz("=" * 70)
if n == 0:
    raise SystemExit("Konuda olay yok. Önce uretici.py'yi çalıştırın.")

# ── 2. Olay başına boyut (Z1) ────────────────────────────────────────────────
boyutlar = sorted(len(o[3]) for o in olaylar)
yaz("\n[Boyut] olay başına JSON (UTF-8, sıkıştırmasız)")
yaz(f"  ortalama {sum(boyutlar) / n:.1f} B · medyan {boyutlar[n // 2]} B · "
    f"en küçük {boyutlar[0]} B · en büyük {boyutlar[-1]} B")

# ── 3. Bölüm başına dağılım ──────────────────────────────────────────────────
yaz("\n[Bölümler] Kafka anahtarı = ip")
bolum_sayi = collections.Counter(o[0] for o in olaylar)
for p in bolumler:
    yaz(f"  bölüm {p}: {bolum_sayi[p]:>6} olay  (%{100 * bolum_sayi[p] / n:.1f})")

# ── 4. Ayrıştır: kirli kayıt ─────────────────────────────────────────────────
kayitlar, kirli = [], []
for p, off, k, v, ts in olaylar:
    try:
        o = json.loads(v)
    except Exception:
        kirli.append((p, off, "JSON çözülemedi", v[:120]))
        continue
    eksik = [a for a in ALANLAR if a not in o]
    bos = [a for a in ALANLAR if a in o and o[a] is None]
    if eksik or bos:
        neden = ", ".join([f"eksik: {a}" for a in eksik] + [f"boş: {a}" for a in bos])
        kirli.append((p, off, neden, v.decode("utf-8", "replace")))
    kayitlar.append((p, off, k, v, ts, o))

yaz(f"\n[Kusur 4 · Kirli kayıt] {len(kirli)} olay (%{100 * len(kirli) / n:.2f})")
for p, off, neden, v in kirli[:3]:
    yaz(f"  bölüm {p} offset {off} · {neden}")
    yaz(f"    {v}")

# ── 5. Çarpık anahtar ───────────────────────────────────────────────────────
ip_sayi = collections.Counter(o.get("ip") for *_, o in kayitlar)
yaz(f"\n[Kusur 1 · Çarpık anahtar] farklı IP sayısı: {len(ip_sayi)}")
toplam = 0
for i, (ip, s) in enumerate(ip_sayi.most_common(10), 1):
    toplam += s
    yaz(f"  {i:>2}. {ip!s:<18} {s:>6} olay (%{100 * s / n:.1f}) · ilk {i} IP toplamı %{100 * toplam / n:.1f}")

# ── 6. Geç olay ─────────────────────────────────────────────────────────────
def gecikme_sn(o, ts):
    try:
        oz = datetime.fromisoformat(o["olay_zamani"].replace("Z", "+00:00"))
        return ts / 1000 - oz.timestamp()
    except Exception:
        return None

gecikmeler = [(gecikme_sn(o, ts), p, off, v) for p, off, k, v, ts, o in kayitlar]
gecler = sorted([g for g in gecikmeler if g[0] is not None and g[0] > GEC_ESIK_SN], reverse=True)
yaz(f"\n[Kusur 2 · Geç olay] olay_zamani, Kafka'ya yazılma anından > {GEC_ESIK_SN} sn eski: "
    f"{len(gecler)} olay (%{100 * len(gecler) / n:.2f})")
if gecler:
    yaz(f"  en geç {gecler[0][0] / 60:.1f} dk · en az geç {gecler[-1][0]:.0f} sn")
    for g, p, off, v in gecler[:2]:
        yaz(f"  bölüm {p} offset {off} · {g / 60:.1f} dk geç")
        yaz(f"    {v.decode('utf-8', 'replace')}")

# ── 7. Tekrar eden olay ─────────────────────────────────────────────────────
yerler = collections.defaultdict(list)
for p, off, k, v, ts, o in kayitlar:
    yerler[v].append((p, off))
tekrarlar = {v: y for v, y in yerler.items() if len(y) > 1}
fazla = sum(len(y) - 1 for y in tekrarlar.values())
yaz(f"\n[Kusur 3 · Tekrar eden olay] birebir aynı içerik: {len(tekrarlar)} olay iki+ kez · "
    f"{fazla} fazla kopya (%{100 * fazla / n:.2f})")
for v, y in list(tekrarlar.items())[:2]:
    yaz(f"  konumlar (bölüm, offset): {y}")
    yaz(f"    {v.decode('utf-8', 'replace')}")

with open("kanit/kusur_raporu.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n")
print("\n✓ kanit/kusur_raporu.txt yazıldı")
