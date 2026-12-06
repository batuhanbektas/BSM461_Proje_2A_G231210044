#!/usr/bin/env bash
# Adım 12 · Z9 — Kibana panosunun ekran görüntüsü (rapor için). Bilgisayarda (Git Bash) çalışır:
#   bash is/pano_goruntu.sh
# Önkoşul: Kibana açık (docker compose --profile pano up -d), pano kurulu (araclar/pano_kur.py).
# Chrome headless, gömülü kip (embed=true: Kibana'nın üst menüsü yok), panonun kayıtlı zaman aralığı (14 gün).
# Görüntü panonun bitişinden kırpılıyor: altta kalan boşluk ve Kibana'nın sağ alttaki "güvenlik kapalı" bildirimi çıkıyor.
# Çıktı: kanit/kibana-pano.png
CHROME="/c/Program Files/Google/Chrome/Application/chrome.exe"
URL='http://localhost:5601/app/dashboards#/view/web-loglari-pano?embed=true&_g=(filters:!(),refreshInterval:(pause:!t,value:0),time:(from:%272026-11-19T21:00:00.000Z%27,to:%272026-12-04T00:00:00.000Z%27))'
PROFIL=$(mktemp -d)
"$CHROME" --headless=new --disable-gpu --hide-scrollbars --user-data-dir="$(cygpath -w "$PROFIL")" \
  --window-size=1600,2150 --virtual-time-budget=40000 --screenshot="$(cygpath -w "$PWD/kanit/kibana-pano.png")" "$URL" 2>/dev/null
PYTHONIOENCODING=utf-8 python - <<'EOF'
from PIL import Image
g = Image.open("kanit/kibana-pano.png").convert("RGB")
# Panonun alt sınırı: alttan yukarı, sayfa arka planından farklı piksel içeren ilk satır (sağ alttaki bildirim hariç)
arka = g.getpixel((5, g.height - 5))
alt = next(y for y in range(g.height - 1, 0, -1) if any(g.getpixel((x, y)) != arka for x in range(0, 1200, 4)))
g.crop((0, 0, g.width, alt + 12)).save("kanit/kibana-pano.png", optimize=True)
print(f"✓ kanit/kibana-pano.png · {g.width}×{alt + 12}")
EOF
rm -rf "$PROFIL"
