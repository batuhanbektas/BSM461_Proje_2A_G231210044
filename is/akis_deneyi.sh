#!/usr/bin/env bash
# Adım 11 · Z8 — akış deneyleri. Bilgisayarda (Git Bash) çalışır, kapsayıcıları docker compose exec ile çağırır:
#   bash is/akis_deneyi.sh            # üçü de (~35 dk)
#   bash is/akis_deneyi.sh wm05       # yalnızca biri: wm05 | wm30 | yb | patlama | uyariyuk
# wm05 : watermark deneyi, geç oranı senaryo kartındaki (%5) · 10 dk · saniyede 300 olay · konu web-loglari-wm05
# wm30 : aynısı, --gec-orani 0.3 · konu web-loglari-wm30
#        ikisinde de iş iki sayım sorgusu çalıştırır: watermark 10 dk (kararımız) ve 2 dk (iskeletin varsayılanı)
# yb   : yeniden başlatma deneyi · asıl konu web-loglari (4 bölüm) · geç oranı kartınki · üretici 8 dk;
#        iş 4. dakikada SIGINT (Ctrl+C) ile durdurulur, 30 s sonra aynı komutla yeniden başlatılır (checkpoint'ten devam)
#        iş durmuşken bitmiş son yığının commit dosyası silinir = "yığın Delta'ya yazıldı ama commit yazılmadan çöktü";
#        iş yeniden başlayınca o yığın yeniden işlenir ve Delta'ya ikinci kez yazılır (MERGE'ün idempotentlik sınavı)
# patlama : soru 1 — üreticinin günlük büyük 5xx patlaması (TR 22:00) sırasında uyarı · ~5 dk önce başlatılır, 15 dk
# uyariyuk : eşik %1 (her pencere uyarı verir) — uyarı yazma yolunun en kötü durumu · 10 dk
# Her deneyden sonra is/akis_olcum.py: Kafka'daki gerçek ↔ Delta tablosu → kanit/adim11_akis.csv
# Özet çıktı: kanit/adim11_akis_deneyi.log
export MSYS_NO_PATHCONV=1
TOPIC="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
GUNLUK=kanit/adim11_akis_deneyi.log
GECICI=$(mktemp -d)
HIZ=300

yaz() { echo "$*" | tee -a $GUNLUK; }

konu_kur() {                                   # tasarım: 4 bölüm (rapor/adim11-akis.md)
  $TOPIC --delete --topic "$1" >/dev/null 2>&1; sleep 3
  $TOPIC --create --topic "$1" --partitions 4 2>&1 | grep -v JAVA_TOOL | tee -a $GUNLUK
}

temizle() {                                    # önceki çalıştırmanın checkpoint'i, ilerleme günlüğü ve tabloları
  docker compose exec -T spark sh -c "rm -rf /tmp/akis_checkpoint/$1 /tmp/akis_ilerleme_$1.jsonl"
  docker compose exec -T -e PYTHONPATH=/kit/araclar araclar python -c "
from ortak import s3
c = s3()
for sayfa in c.get_paginator('list_objects_v2').paginate(Bucket='tablolar', Prefix='akis/$1/'):
    for o in sayfa.get('Contents', []):
        c.delete_object(Bucket='tablolar', Key=o['Key'])"
}

is_baslat() {                                  # ad konu [ek argümanlar]
  local ad=$1 konu=$2; shift 2
  local once=$(grep -c 'sorgu başladı' "$GECICI/is_$ad.log" 2>/dev/null || true)
  docker compose exec -T spark spark-submit is/akis_iskelet.py --sablon log --cikti s3 --konu "$konu" --ad "$ad" "$@" \
    >> "$GECICI/is_$ad.log" 2>&1 &
  for i in $(seq 120); do
    [ "$(grep -c 'sorgu başladı' "$GECICI/is_$ad.log")" -gt "${once:-0}" ] && break
    sleep 2
  done
  yaz "   $(date -u +%H:%M:%S) iş başladı ($ad): $(grep 'sorgu başladı' "$GECICI/is_$ad.log" | tail -1)"
}

is_durdur() {                                  # Ctrl+C ile aynı sinyal (SIGINT) işin bütün süreçlerine
  docker compose exec -T spark pkill -INT -f "akis_iskelet.py.*--ad $1"
  for i in $(seq 60); do
    docker compose exec -T spark pgrep -f "akis_iskelet.py.*--ad $1" >/dev/null || break
    sleep 1
  done
  yaz "   $(date -u +%H:%M:%S) iş durdu ($1, SIGINT)"
}

uretici() {                                    # konu süre [ek argümanlar] → gönderilen sayısını $GONDERILEN'e
  local konu=$1 sure=$2; shift 2
  local t0=$(date +%s)
  docker compose exec -T araclar python araclar/uretici.py --grup G231210044 --sablon log --hiz $HIZ --sure "$sure" \
    --konu "$konu" "$@" > "$GECICI/uretici_$konu.log" 2>&1
  grep "→ Kafka" "$GECICI/uretici_$konu.log" | sed 's/^/   /' | tee -a $GUNLUK
  GONDERILEN=$(grep "✓ toplam" "$GECICI/uretici_$konu.log" | grep -o "[0-9.]*" | head -1 | tr -d .)
  local gecen=$(( $(date +%s) - t0 ))
  yaz "   $(date -u +%H:%M:%S) üretici bitti: $GONDERILEN olay gönderildi · $gecen s sürdü"
  # Üretici süreyi tur sayısıyla sayıyor: bilgisayar uyursa uyanınca kaldığı yerden devam eder ve arada saatlerce boşluk
  # kalır. Gerçek süre beklenenden 60 s'den fazla uzunsa deney geçersiz.
  [ "$gecen" -gt $(( sure + 60 )) ] && yaz "   ⚠️ GEÇERSİZ: üretici $sure s yerine $gecen s sürdü (bilgisayar uyumuş olabilir) — deneyi yeniden çalıştırın"
}

olc() { docker compose exec -T spark spark-submit is/akis_olcum.py "$@" 2>&1 | grep -v WARN | grep "^  \|✓" | tee -a $GUNLUK; }

watermark_deneyi() {                           # ad geç_oranı (boş = senaryo kartınki)
  local ad=$1 gec=$2 konu=web-loglari-$1
  yaz "══ $ad · watermark deneyi · geç oranı ${gec:-kart (0.05)} · $(date -u '+%Y-%m-%d %H:%M') UTC"
  konu_kur $konu; temizle $ad
  is_baslat $ad $konu --karsilastirma-wm "2 minutes"
  uretici $konu 600 ${gec:+--gec-orani $gec}
  sleep 40                                     # kalan yığınlar işlensin
  is_durdur $ad
  olc --ad $ad --konu $konu --gonderilen $GONDERILEN --gec-orani ${gec:-0.05} --karsilastirma-wm "2 dk"
}

yeniden_baslatma() {
  local ad=yb konu=web-loglari
  yaz "══ yb · yeniden başlatma deneyi · konu $konu · $(date -u '+%Y-%m-%d %H:%M') UTC"
  konu_kur $konu; temizle $ad
  is_baslat $ad $konu
  uretici $konu 480 &                          # 8 dk, arka planda
  local U=$!
  sleep 240
  is_durdur $ad
  for q in uyari yol sayim; do                 # durduğu anda: son ofset yığını ↔ son commit (bitmiş yığın)
    yaz "   checkpoint $q: $(docker compose exec -T spark sh -c "echo son ofset yığını \$(ls /tmp/akis_checkpoint/$ad/$q/offsets | grep -v tmp | sort -n | tail -1), son commit \$(ls /tmp/akis_checkpoint/$ad/$q/commits | grep -v tmp | sort -n | tail -1)")"
  done
  # Çöküşün en kötü anı: yığın Delta'ya YAZILDI ama commit dosyası yazılmadı. Ctrl+C bu ana denk gelmeyebilir
  # (pencere çok kısa) → aynı durum elle kuruluyor: bitmiş son yığının (C) commit'i ve ondan sonraki ofsetler silinir.
  # İş yeniden başlayınca C yığınını aynı ofset aralığıyla yeniden işler ve Delta'ya ikinci kez yazar.
  for q in uyari yol sayim; do
    yaz "   $q: $(docker compose exec -T spark sh -c "cd /tmp/akis_checkpoint/$ad/$q && C=\$(ls commits | grep -v tmp | sort -n | tail -1) && L=\$(ls offsets | grep -v tmp | sort -n | tail -1) && for i in \$(seq \$((C+1)) \$L); do rm -f offsets/\$i offsets/.\$i.crc; done && rm -f commits/\$C commits/.\$C.crc && echo commit \$C silindi, ofset \$((C+1))–\$L silindi → yığın \$C yeniden işlenecek")"
  done
  sleep 30                                     # iş kapalıyken üretici yazmaya devam ediyor
  is_baslat $ad $konu
  wait $U
  GONDERILEN=$(grep "✓ toplam" "$GECICI/uretici_$konu.log" | grep -o "[0-9.]*" | head -1 | tr -d .)
  sleep 40
  is_durdur $ad
  olc --ad $ad --konu $konu --gonderilen $GONDERILEN --gec-orani 0.05 \
      --not "iş 4. dakikada SIGINT ile durduruldu, bitmiş son yığının commit'i silindi, 30 s sonra yeniden başlatıldı"
}

patlama_deneyi() {                             # soru 1'in sınavı: üreticinin günlük büyük 5xx patlaması (TR saatiyle 22:00)
  local ad=patlama konu=web-loglari-patlama   # patlama saatinden ~5 dk önce başlatılır, 15 dk sürer
  yaz "══ patlama · soru 1: büyük 5xx patlaması yakalanıyor mu · $(date -u '+%Y-%m-%d %H:%M') UTC"
  konu_kur $konu; temizle $ad
  is_baslat $ad $konu
  uretici $konu 900
  sleep 40
  is_durdur $ad
  yaz "   uyarı satırı: $(grep -c 'UYARI .* UTC yığın' "$GECICI/is_$ad.log") · ilk ve son:"
  grep 'UYARI .* UTC yığın' "$GECICI/is_$ad.log" | sed -n '1p;$p' | sed 's/^/   /' | tee -a $GUNLUK
  yaz "   uyarı veren pencereler: $(grep -o 'UTC yığın [0-9]*: [0-9-]* [0-9:]*' "$GECICI/is_$ad.log" | awk '{print $5}' | sort -u | tr '\n' ' ')"
  olc --ad $ad --konu $konu --gonderilen $GONDERILEN --gec-orani 0.05 --not "büyük 5xx patlaması saatinde (TR 22:00)"
}

uyari_yuk_deneyi() {                           # uyarı yazma yolunun en kötü durumu: eşik %1 → her pencere uyarı verir
  local ad=uyariyuk konu=web-loglari-uyariyuk  # (büyük patlama günde bir saat; düzeltme o saati beklemeden sınanıyor)
  yaz "══ uyariyuk · eşik %1, her pencere uyarı · $(date -u '+%Y-%m-%d %H:%M') UTC"
  konu_kur $konu; temizle $ad
  is_baslat $ad $konu --esik 0.01
  uretici $konu 600
  sleep 40
  is_durdur $ad
  yaz "   uyarı satırı: $(grep -c 'UYARI .* UTC yığın' "$GECICI/is_$ad.log") · farklı pencere: $(grep -o 'UTC yığın [0-9]*: [0-9-]* [0-9:]*' "$GECICI/is_$ad.log" | awk '{print $5}' | sort -u | wc -l)"
  olc --ad $ad --konu $konu --gonderilen $GONDERILEN --gec-orani 0.05 --not "eşik %1: her pencere uyarı verir (yazma yolunun en kötü durumu)"
}

# Aynı anda başka bir akış işi ya da üretici çalışıyorsa deney geçersiz olur (makineyi paylaşır, gecikmeler bozulur).
calisan() { docker compose exec -T "$1" sh -c "for p in /proc/[0-9]*; do tr '\0' ' ' < \$p/cmdline 2>/dev/null; echo; done" | grep "$2" | grep -v "for p in"; }
# is/kirilma_deneyi.sh (Adım 14) bu dosyayı "source" ile okuyup yukarıdaki fonksiyonları kullanıyor; aşağısı yalnızca
#   bu betik doğrudan çalıştırılınca.
[ "${BASH_SOURCE[0]}" != "$0" ] && return 0
if calisan spark akis_iskelet.py || calisan araclar uretici.py; then
  echo "⚠️ başka bir akış işi ya da üretici çalışıyor (yukarıda) — önce durdurun"; exit 1
fi

case "${1:-hepsi}" in
  wm05) watermark_deneyi wm05 "" ;;
  wm30) watermark_deneyi wm30 0.3 ;;
  yb)   yeniden_baslatma ;;
  patlama) patlama_deneyi ;;
  uyariyuk) uyari_yuk_deneyi ;;
  hepsi) watermark_deneyi wm05 ""; watermark_deneyi wm30 0.3; yeniden_baslatma ;;
esac
yaz "✓ bitti · $(date -u '+%H:%M') UTC · ayrıntılı iş çıktıları: $GECICI"
