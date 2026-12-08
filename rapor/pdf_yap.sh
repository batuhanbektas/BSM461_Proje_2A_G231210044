#!/usr/bin/env bash
# Rapor PDF'i: rapor/rapor.md → HTML (pandoc, görseller gömülü) → PDF (Chrome headless, A4, 11 punto).
# Bilgisayarda (Git Bash) çalışır:  bash rapor/pdf_yap.sh
# Gerekenler: pandoc ≥ 3, Google Chrome, Python + pypdf (sayfa sayımı).
# Çıktı: rapor/BSM461_Proje_2A_G231210044.pdf · ekrana: toplam sayfa ve "Ekler" başlığına kadarki sayfa (sınır 25).
cd "$(dirname "$0")" || exit 1
CHROME="/c/Program Files/Google/Chrome/Application/chrome.exe"
GECICI=$(mktemp -d)
cat > "$GECICI/stil.css" <<'CSS'
@page { size: A4; margin: 18mm 16mm 18mm 16mm; }
body { font-family: "Calibri", "Segoe UI", sans-serif; font-size: 11pt; line-height: 1.35; color: #191919; max-width: none; }
h1 { font-size: 15pt; margin: 14pt 0 6pt; border-bottom: 1px solid #bbb; page-break-after: avoid; }
h2 { font-size: 12.5pt; margin: 10pt 0 4pt; page-break-after: avoid; }
p, li { margin: 3pt 0; }
ul { margin: 2pt 0; padding-left: 16pt; }
table { border-collapse: collapse; margin: 5pt 0 7pt; font-size: 9.5pt; page-break-inside: avoid; width: 100%; }
th, td { border: 1px solid #c8c8c8; padding: 2pt 4pt; vertical-align: top; }
th { background: #eef3fa; }
code { font-family: "Consolas", monospace; font-size: 9pt; }
pre { font-size: 8.5pt; line-height: 1.2; background: #f6f6f6; padding: 4pt; white-space: pre; page-break-inside: avoid; }
figure { margin: 6pt 0; text-align: center; page-break-inside: avoid; }
figcaption { font-size: 9.5pt; color: #444; }
img { max-width: 100%; }
.kapak { page-break-after: always; }
.kapak h1.gizli { display: none; }
.k-ust { text-align: center; font-family: "Times New Roman", Georgia, serif; color: #111; padding-top: 14mm; }
.k-ust p { margin: 0 0 10mm; }
.k-logo { width: 42mm; display: block; margin: 0 auto 3mm; }
.k-kurum { font-size: 14pt; font-weight: 700; line-height: 1.3; }
.k-ders { font-size: 19pt; color: #1F4E79; line-height: 1.3; margin-bottom: 2mm !important; }
.k-alt { font-size: 15pt; color: #1F4E79; }
.k-proje { font-size: 13pt; font-weight: 700; }
.k-satir { font-size: 12.5pt; line-height: 1.45; }
.k-bilgi { margin-top: 52mm; border-top: 1px solid #bbb; padding-top: 3mm; font-size: 9.5pt; line-height: 1.35; color: #333; }
.k-bilgi p { margin: 0 0 2mm; }
.k-bilgi code { white-space: nowrap; }
CSS
# Teslim etiketi varsa kapaktaki "`git rev-parse teslim`" yerine commit kimliği yazılır (rapor.md değişmez).
KIMLIK=$(git rev-parse --verify --quiet teslim^{commit})
if [ -n "$KIMLIK" ]; then
  sed "s/git rev-parse teslim/$KIMLIK/" rapor.md > .rapor_pdf.md; echo "teslim etiketi: $KIMLIK"
else
  cp rapor.md .rapor_pdf.md; echo "teslim etiketi yok: kapakta komut yazıyor"
fi
pandoc .rapor_pdf.md -f markdown -t html5 --standalone --embed-resources --resource-path=. \
  --metadata pagetitle="BSM461_Proje_2A_G231210044" -c "$GECICI/stil.css" -o "$GECICI/rapor.html" || exit 1
"$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --user-data-dir="$(cygpath -w "$GECICI/profil")" \
  --print-to-pdf="$(cygpath -w "$PWD/BSM461_Proje_2A_G231210044.pdf")" "file:///$(cygpath -m "$GECICI/rapor.html")" 2>/dev/null
PYTHONIOENCODING=utf-8 python - <<'PY'
from pypdf import PdfReader
r = PdfReader("BSM461_Proje_2A_G231210044.pdf")
ek = next((i for i, s in enumerate(r.pages) if "Kaynakça" in (s.extract_text() or "")), len(r.pages))
print(f"✓ rapor/BSM461_Proje_2A_G231210044.pdf · {len(r.pages)} sayfa · kaynakça ve eklerden önce {ek} sayfa (sınır 25, ekler hariç)")
PY
rm -rf "$GECICI" .rapor_pdf.md
