#!/usr/bin/env bash
# Adım 10 · Z7 — yarıda kesme deneyi: Delta tablosu ↔ çıplak Parquet klasörü.
# spark kapsayıcısında çalışır:
#   docker compose exec spark bash is/kesme_deneyi.sh
# Her hedef için: 1) tam yazma (sağlam hâl) + kontrol · 2) aynı yazma; yazma görevlerinden ilki dosyasını bitirdiği
# anda SIGINT (klavyedeki Ctrl+C'nin gönderdiği sinyal) · 3) kontrol.
# "İlk dosya bitti" anı Spark UI REST API'sinden izleniyor (http://localhost:4040/api/v1 · aşamanın outputRecords > 0):
#   süreye göre tahmin güvenilir değildi — yazma bir çalıştırmada 13 s, ötekinde 18 s sürdü, kesme bazen yazmadan önceye düştü.
# Ayrıntı: is/kesme_deneyi.py · sonuç: kanit/adim10_kesme.csv · bütün çıktı: kanit/adim10_kesme_deneyi.log
set -m          # iş denetimi: arka plandaki iş kendi süreç grubunda ve SIGINT'i yok saymıyor (terminaldeki Ctrl+C gibi)
rm -f /kit/kanit/adim10_kesme.csv
for HEDEF in delta parquet; do
  echo "══ $HEDEF · 1) tam yazma (kesmeden önceki sağlam hâl)"
  spark-submit is/kesme_deneyi.py --hedef $HEDEF --asama hazirla
  spark-submit is/kesme_deneyi.py --hedef $HEDEF --asama kontrol --etiket once
  echo "══ $HEDEF · 2) aynı yazma yeniden — ilk yazma görevi bitince SIGINT"
  spark-submit is/kesme_deneyi.py --hedef $HEDEF --asama yaz &
  PID=$!
  DURUM=$(python3 - <<'PY'
import json, time, urllib.request
def al(y):
    return json.load(urllib.request.urlopen("http://localhost:4040/api/v1/" + y, timeout=2))
t0 = time.time()
while time.time() - t0 < 180:
    try:
        uyg = al("applications")[0]["id"]
        for s in al(f"applications/{uyg}/stages?status=active"):
            if s.get("outputRecords", 0) > 0:          # yazma aşamasında en az bir görev dosyasını bitirdi
                print(f"aşama {s['stageId']}: {s['numCompleteTasks']}/{s['numTasks']} görev bitti, "
                      f"{s['outputRecords']:,} satır yazıldı".replace(",", "."))
                raise SystemExit
    except (OSError, IndexError, ValueError):
        pass                                           # UI henüz açılmadı
    time.sleep(0.1)
print("zaman aşımı")
PY
)
  kill -INT -- "-$PID"                       # süreç grubunun tamamına, Ctrl+C gibi
  wait "$PID"; KOD=$?
  echo "   SIGINT anında $DURUM · iş çıkış kodu $KOD"
  echo "══ $HEDEF · 3) kontrol"
  spark-submit is/kesme_deneyi.py --hedef $HEDEF --asama kontrol --etiket sonra \
    --not "SIGINT (süreç grubuna, Ctrl+C) anında Spark UI: $DURUM · iş çıkış kodu $KOD"
done
