# -*- coding: utf-8 -*-
"""Adım 8 · Z10 iki grafik — toplu işin küçültülmüş sonucundan (analiz/sonuc/*.csv, is/toplu_is.py yazar).

Bilgisayarda çalışır (kapsayıcıda matplotlib yok):
  pip install matplotlib
  python analiz/grafikler.py
Çıktı: analiz/grafik/*.png · kanit/adim8_grafik.csv (bulgu cümlelerindeki sayılar, olcumler.csv sütunlarıyla)
"""
import csv, os
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GIRDI, CIKTI = os.path.join(KOK, "analiz", "sonuc"), os.path.join(KOK, "analiz", "grafik")
os.makedirs(CIKTI, exist_ok=True)
MAVI, MAVI_KOYU, MUREKKEP, IKINCIL, IZGARA = "#257de0", "#1757ac", "#191919", "#666666", "#e7e7e7"
SIRALI = LinearSegmentedColormap.from_list("mavi", ["#cce3fd", "#84b9f3", "#338ced", "#2370cd", "#0f4a96", "#0e3d7e"])
plt.rcParams.update({"font.size": 11, "axes.edgecolor": IKINCIL, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL,
                     "ytick.color": IKINCIL, "axes.titlecolor": MUREKKEP, "axes.titlesize": 12, "axes.titleweight": "bold",
                     "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": IZGARA,
                     "grid.linewidth": 0.8, "axes.axisbelow": True, "figure.dpi": 150})
bulgular = []
KAYNAK = "analiz/grafikler.py · is/toplu_is.py çıktısı · 3 M olay · 14 gün (--bitis 2026-12-04) · grup G231210044"


def kaydet(ad, deger, birim, nasil):
    bulgular.append([ad, deger, birim, f"{nasil} · {KAYNAK}"])
    print(f"  {ad:<38} {deger:>10} {birim}")


def oku(ad):
    with open(os.path.join(GIRDI, f"{ad}.csv"), encoding="utf-8") as f:
        return list(csv.DictReader(f))


# ── Soru 3: günün saatine göre trafik ve 5xx oranı ─────────────────────────
s3 = oku("soru3")
istek, durumlu, hata, gunler = defaultdict(int), defaultdict(int), defaultdict(int), defaultdict(set)
for r in s3:
    h = int(r["tr_saat"])
    istek[h] += int(r["istek"]); durumlu[h] += int(r["durumlu"]); hata[h] += int(r["hata_5xx"]); gunler[h].add(r["tr_tarih"])
saatler = list(range(24))
gun_sayisi = {h: len(gunler[h]) for h in saatler}                 # her saat 14 kez görülüyor (TR saatiyle 15 takvim günü)
ort_istek = [istek[h] / gun_sayisi[h] for h in saatler]
oran = [100 * hata[h] / durumlu[h] for h in saatler]
genel_oran = 100 * sum(hata.values()) / sum(durumlu.values())

fig, (ust, alt) = plt.subplots(2, 1, figsize=(9, 6.2), sharex=True, gridspec_kw={"hspace": 0.35})
ust.bar(saatler, ort_istek, color=MAVI, width=0.8)
ust.set_title("Saat başına istek (14 günün ortalaması)", loc="left")
ust.set_ylabel("istek / saat")
ust.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}".replace(",", ".")))
alt.plot(saatler, oran, color=MAVI_KOYU, linewidth=2, marker="o", markersize=5)
alt.axhline(genel_oran, color=IKINCIL, linewidth=1, linestyle="--")
alt.text(23.4, genel_oran, f" 14 gün: %{genel_oran:.1f}".replace(".", ","), va="bottom", ha="right", color=IKINCIL, fontsize=10)
alt.set_title("Saat başına 5xx oranı", loc="left")
alt.set_ylabel("5xx / durumu dolu istek (%)")
alt.set_xlabel("Türkiye saati")
alt.set_xticks(saatler)
for ax in (ust, alt):
    ax.grid(axis="x", visible=False)
fig.savefig(os.path.join(CIKTI, "soru3_saatlik.png"), bbox_inches="tight")
plt.close(fig)

tepe, dip = max(saatler, key=lambda h: ort_istek[h]), min(saatler, key=lambda h: ort_istek[h])
kaydet("grafik_s3_tepe_saat", tepe, "saat (TR)", "14 günün ortalamasında en çok istek alan saat")
kaydet("grafik_s3_tepe_saat_istek", round(ort_istek[tepe]), "istek/saat", "o saatin 14 günlük ortalaması")
kaydet("grafik_s3_dip_saat", dip, "saat (TR)", "en az istek alan saat")
kaydet("grafik_s3_dip_saat_istek", round(ort_istek[dip]), "istek/saat", "o saatin 14 günlük ortalaması")
kaydet("grafik_s3_tepe_dip_orani", round(ort_istek[tepe] / ort_istek[dip], 1), "kat", "tepe saat ÷ dip saat")
kaydet("grafik_s3_genel_5xx_orani", round(genel_oran, 2), "%", "14 günün tamamı · 5xx ÷ durumu dolu istek")
kaydet("grafik_s3_saatlik_5xx_en_yuksek", round(max(oran), 2), "%", f"saat {max(saatler, key=lambda h: oran[h])} (TR)")
kaydet("grafik_s3_saatlik_5xx_en_dusuk", round(min(oran), 2), "%", f"saat {min(saatler, key=lambda h: oran[h])} (TR)")

# ── Soru 3 ek: gün × saat 5xx oranı (ısı haritası) ─────────────────────────
tarihler = sorted({r["tr_tarih"] for r in s3})
hucre = {(r["tr_tarih"], int(r["tr_saat"])): 100 * int(r["hata_5xx"]) / int(r["durumlu"]) for r in s3 if int(r["durumlu"])}
izgara = [[hucre.get((t, h), float("nan")) for h in saatler] for t in tarihler]
fig, ax = plt.subplots(figsize=(10, 5.8))
im = ax.imshow(izgara, aspect="auto", cmap=SIRALI, interpolation="nearest")
ax.set_xticks(saatler)
ax.set_yticks(range(len(tarihler)), [t[5:] for t in tarihler])
ax.set_xlabel("Türkiye saati")
ax.set_title("Gün × saat 5xx oranı (%) — boş hücre: o saat veri penceresinin dışında", loc="left")
ax.grid(False)
cb = fig.colorbar(im, ax=ax, shrink=0.85)
cb.set_label("5xx oranı (%)", color=IKINCIL)
cb.outline.set_visible(False)
fig.savefig(os.path.join(CIKTI, "soru3_gun_saat_5xx.png"), bbox_inches="tight")
plt.close(fig)

tam_gunler = [t for t in tarihler if sum((t, h) in hucre for h in saatler) == 24]
gun_tepe = {t: max(saatler, key=lambda h: hucre[(t, h)]) for t in tam_gunler}
tepe_oranlar = [hucre[(t, gun_tepe[t])] for t in tam_gunler]
kaydet("grafik_s3_tam_gun_sayisi", len(tam_gunler), "gün", "24 saati de verili TR günleri (ilk ve son gün eksik)")
kaydet("grafik_s3_gun_tepe_5xx_en_dusuk", round(min(tepe_oranlar), 1), "%",
       "her tam günün en yüksek 5xx'li saati · bu tepelerin en düşüğü")
kaydet("grafik_s3_gun_tepe_5xx_en_yuksek", round(max(tepe_oranlar), 1), "%", "aynı · tepelerin en yükseği")
kaydet("grafik_s3_gun_tepe_farkli_saat", len(set(gun_tepe.values())), "farklı saat",
       "tam günlerin tepe saatleri kaç farklı saate düşüyor: " + ", ".join(f"{t[5:]}→{h}" for t, h in gun_tepe.items()))

# ── Soru 4: bot oranı ülke ve kurum türüne göre ────────────────────────────
s4 = sorted(oku("soru4"), key=lambda r: int(r["istek"]))
toplam = sum(int(r["istek"]) for r in s4)
etiket = [f'{r["ulke"]} · {r["kurum_turu"]} ({r["ip_sayisi"]} IP)' for r in s4]
pay = [100 * int(r["istek"]) / toplam for r in s4]
bot = [100 * int(r["bot_istek"]) / int(r["istek"]) for r in s4]
genel_bot = 100 * sum(int(r["bot_istek"]) for r in s4) / toplam

fig, (sol, sag) = plt.subplots(1, 2, figsize=(11, 6.4), sharey=True, gridspec_kw={"wspace": 0.08})
y = range(len(s4))
sol.barh(y, pay, color=MAVI, height=0.7)
sol.set_yticks(list(y), etiket)
sol.set_title("Trafikteki payı (%)", loc="left")
sol.set_xlabel("istek payı (%)")
for i, p in enumerate(pay):
    if p >= 3:
        sol.text(p + 0.5, i, f"%{p:.1f}".replace(".", ","), va="center", fontsize=9, color=MUREKKEP)
sag.barh(y, bot, color=MAVI_KOYU, height=0.7)
sag.axvline(genel_bot, color=IKINCIL, linewidth=1, linestyle="--")
sag.text(genel_bot, len(s4) - 0.4, f" hepsi: %{genel_bot:.1f}".replace(".", ","), color=IKINCIL, fontsize=10, va="bottom")
sag.set_title("Bot isteği oranı (%) — ajan Googlebot ya da curl", loc="left")
sag.set_xlabel("bot oranı (%)")
sag.set_xlim(0, 50)
for ax in (sol, sag):
    ax.grid(axis="y", visible=False)
fig.savefig(os.path.join(CIKTI, "soru4_bot_ulke_kurum.png"), bbox_inches="tight")
plt.close(fig)

vm = [r for r in s4 if r["kurum_turu"] == "veri-merkezi"]
kaydet("grafik_s4_veri_merkezi_payi", round(100 * sum(int(r["istek"]) for r in vm) / toplam, 1), "%",
       f"{sum(int(r['ip_sayisi']) for r in vm)} veri merkezi IP'sinin istek payı")
kaydet("grafik_s4_genel_bot_orani", round(genel_bot, 2), "%", "bot isteği ÷ istek (ip ve ajan dolu satırlar)")
kaydet("grafik_s4_bot_orani_en_dusuk", round(min(bot), 2), "%", etiket[bot.index(min(bot))])
kaydet("grafik_s4_bot_orani_en_yuksek", round(max(bot), 2), "%", etiket[bot.index(max(bot))])

# ── Kirli veri kararının etkisi (toplu_is.py: satır atılmıyor, her soru kendi alanı boş olanı dışarıda bırakıyor) ──
kaydet("kirli_s3_istek_toplam", sum(istek.values()), "adet", "soru 3 · istek sayımına giren satır (hiçbiri atılmadı)")
kaydet("kirli_s3_5xx_paydasi_disi", sum(istek.values()) - sum(durumlu.values()), "adet",
       "soru 3 · durum boş → 5xx oranının paydasına girmedi (istek sayımına girdi)")
kaydet("kirli_s4_disarida", sum(istek.values()) - toplam, "adet", "soru 4 · ip ya da ajan boş → join'e girmedi")

with open(os.path.join(KOK, "kanit", "adim8_grafik.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["ad", "deger", "birim", "nasil_olculdu"])
    w.writerows(bulgular)
print("\n✓ analiz/grafik/*.png · kanit/adim8_grafik.csv yazıldı")
