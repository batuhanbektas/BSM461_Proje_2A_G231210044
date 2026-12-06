#!/usr/bin/env bash
# Adım 14 · Z11 — "Bu sistem nerede kırılır?" deneyleri. Bilgisayarda (Git Bash) çalışır:
#   bash is/kirilma_deneyi.sh kafka 120     # Kafka 120 s durur (üretici + akış işi çalışırken)
#   bash is/kirilma_deneyi.sh kafka 360     # 360 s: üreticinin mesaj zaman aşımını (librdkafka, 300 s) geçer
#   bash is/kirilma_deneyi.sh tepe 600      # senaryo kartının tepe yükü (ortalamanın 2 katı), 5 dk
#   bash is/kirilma_deneyi.sh tepe 3000     # ortalamanın 10 katı, 5 dk — 5 s'lik uyarı sınırı nerede kırılıyor
#   bash is/kirilma_deneyi.sh s3            # S3 durur: Delta tablosuna yazma sürerken
#   bash is/kirilma_deneyi.sh mongo         # servis deposu durur: IP kartı sorgusu (E1)
#   bash is/kirilma_deneyi.sh es            # arama deposu durur: A1 araması ve Kibana
# Akış deneyleri Adım 11'in fonksiyonlarını kullanır (is/akis_deneyi.sh) ve ayrı konulara yazar (web-loglari-<ad>).
# Ölçüm: is/akis_olcum.py, is/kesme_deneyi.py, araclar/kirilma_servis.py → kanit/kirilma-deneyi.csv
# Bütün çıktı: kanit/kirilma-deneyi.log (zamanlar UTC)
cd "$(dirname "$0")/.." || exit 1
source is/akis_deneyi.sh
GUNLUK=kanit/kirilma-deneyi.log
CSV=/kit/kanit/kirilma-deneyi.csv

kafka_hazir() {                                # Kafka yeniden açılınca istemci kabul edene kadar bekle
  for i in $(seq 90); do
    docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 \
      >/dev/null 2>&1 && return 0
    sleep 2
  done
  return 1
}

is_canli() { calisan spark "akis_iskelet.py.*--ad $1" >/dev/null; }

kafka_deneyi() {                               # Kafka N saniye durur; üretici 10 dk, iş baştan sona açık
  local n=$1 ad=kafkadur$1 konu=web-loglari-kafkadur$1
  yaz "══ $ad · Kafka $n s durduruluyor (üretici 300 olay/s, 10 dk; akış işi açık) · $(date -u '+%Y-%m-%d %H:%M') UTC"
  konu_kur $konu; temizle $ad
  is_baslat $ad $konu
  uretici $konu 600 &
  local U=$!
  sleep 150
  yaz "   $(date -u +%H:%M:%S) docker compose stop kafka"
  docker compose stop kafka 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  sleep 20
  yaz "   $(date -u +%H:%M:%S) Kafka kapalıyken iş: $(is_canli $ad && echo açık || echo KAPANMIŞ)"
  sleep $(( n - 20 ))
  yaz "   $(date -u +%H:%M:%S) docker compose start kafka"
  docker compose start kafka 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  kafka_hazir && yaz "   $(date -u +%H:%M:%S) Kafka istemci kabul ediyor"
  sleep 20
  if is_canli $ad; then
    yaz "   $(date -u +%H:%M:%S) akış işi ayakta (kesintiden sağ çıktı)"
  else
    yaz "   $(date -u +%H:%M:%S) akış işi ÇÖKMÜŞ — son hata satırları:"
    grep -E "Exception|Error|Caused by" "$GECICI/is_$ad.log" | grep -v WARN | head -4 | cut -c1-220 | sed 's/^/     /' | tee -a $GUNLUK
    yaz "   $(date -u +%H:%M:%S) iş aynı komutla yeniden başlatılıyor (checkpoint'ten devam)"
    is_baslat $ad $konu
  fi
  wait $U
  GONDERILEN=$(grep "✓ toplam" "$GECICI/uretici_$konu.log" | grep -o "[0-9.]*" | head -1 | tr -d .)
  yaz "   üreticinin hata satırları (librdkafka): $(grep -ciE "fail|error|refused|timed out" "$GECICI/uretici_$konu.log") · ilk ve son:"
  grep -iE "fail|error|refused|timed out" "$GECICI/uretici_$konu.log" | sed -n '1p;$p' | cut -c1-200 | sed 's/^/     /' | tee -a $GUNLUK
  sleep 40
  is_durdur $ad
  olc --ad $ad --konu $konu --gonderilen $GONDERILEN --gec-orani 0.05 --csv $CSV \
      --not "Kafka 150. saniyede $n s durduruldu (docker compose stop kafka), sonra start"
}

tepe_deneyi() {                                # yük: saniyede H olay, 5 dk
  local h=$1 ad=tepe$1 konu=web-loglari-tepe$1
  HIZ=$h
  yaz "══ $ad · yük saniyede $h olay (ortalama 300, kartın tepesi 600) · 5 dk · $(date -u '+%Y-%m-%d %H:%M') UTC"
  konu_kur $konu; temizle $ad
  is_baslat $ad $konu
  uretici $konu 300
  sleep 40
  is_durdur $ad
  olc --ad $ad --konu $konu --gonderilen $GONDERILEN --gec-orani 0.05 --csv $CSV --hiz $h \
      --not "yük deneyi: saniyede $h olay, 5 dk"
  HIZ=300
}

s3_deneyi() {                                  # Delta'ya 3 M satırlık yazma sürerken S3 durur
  local K="docker compose exec -T spark spark-submit is/kesme_deneyi.py --hedef delta --csv $CSV"
  yaz "══ s3dur · Delta yazması sürerken S3 duruyor · $(date -u '+%Y-%m-%d %H:%M') UTC"
  $K --asama hazirla 2>&1 | grep "✓" | sed 's/^/   /' | tee -a $GUNLUK
  $K --asama kontrol --etiket s3dur_once 2>&1 | grep "──" | sed 's/^/   /' | tee -a $GUNLUK
  $K --asama yaz > "$GECICI/s3dur_yaz.log" 2>&1 &
  local Y=$!
  for i in $(seq 600); do                      # yazma aşamasında ilk görev dosyasını bitirince (Spark UI REST)
    curl -s "http://localhost:4040/api/v1/applications" 2>/dev/null | grep -q '"id"' && \
    curl -s "http://localhost:4040/api/v1/applications/$(curl -s http://localhost:4040/api/v1/applications | grep -o '"id" : "[^"]*' | head -1 | cut -d'"' -f4)/stages?status=active" 2>/dev/null \
      | grep -q '"outputRecords" : [1-9]' && break
    sleep 0.2
  done
  yaz "   $(date -u +%H:%M:%S) yazma sürüyor (ilk görev bitti) → docker compose stop s3"
  docker compose stop s3 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  local t0=$(date +%s)
  while kill -0 $Y 2>/dev/null && [ $(( $(date +%s) - t0 )) -lt 120 ]; do sleep 2; done
  if kill -0 $Y 2>/dev/null; then
    yaz "   $(date -u +%H:%M:%S) 120 s sonra yazma işi hâlâ çalışıyor (S3A yeniden deniyor) → docker compose start s3"
  else
    yaz "   $(date -u +%H:%M:%S) yazma işi S3 kapalıyken bitti ($(( $(date +%s) - t0 )) s sonra)"
  fi
  docker compose start s3 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  wait $Y; local kod=$?
  yaz "   $(date -u +%H:%M:%S) yazma işi çıkış kodu $kod · son satırlar:"
  grep -E "YAZMA|Exception|Error|Caused by" "$GECICI/s3dur_yaz.log" | grep -v WARN | head -5 | cut -c1-220 | sed 's/^/     /' | tee -a $GUNLUK
  sleep 10
  $K --asama kontrol --etiket s3dur_sonra --not "yazma sürerken docker compose stop s3; 120 s sonra start" 2>&1 \
    | grep "──" | sed 's/^/   /' | tee -a $GUNLUK
}

mongo_deneyi() {
  local P="docker compose exec -T araclar python araclar/kirilma_servis.py"
  yaz "══ mongodur · servis deposu duruyor, IP kartı sorgusu (E1) · $(date -u '+%Y-%m-%d %H:%M') UTC"
  $P --asama once | tee -a $GUNLUK
  docker compose stop mongo 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  $P --asama kesik | tee -a $GUNLUK
  docker compose start mongo 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  sleep 5
  $P --asama sonra | tee -a $GUNLUK
}

es_deneyi() {
  local P="docker compose exec -T araclar python araclar/kirilma_arama.py"
  yaz "══ esdur · arama deposu duruyor: A1 araması ve Kibana · $(date -u '+%Y-%m-%d %H:%M') UTC"
  $P --asama once | tee -a $GUNLUK
  docker compose stop elasticsearch 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  sleep 5
  $P --asama kesik | tee -a $GUNLUK
  docker compose start elasticsearch 2>&1 | tail -1 | sed 's/^/   /' | tee -a $GUNLUK
  local t0=$(date +%s)
  until curl -s localhost:9200/_cluster/health | grep -qE '"status":"(green|yellow)"'; do sleep 2; done
  yaz "   $(date -u +%H:%M:%S) ES yeniden hazır: start'tan $(( $(date +%s) - t0 )) s sonra"
  until curl -s localhost:5601/api/status | grep -q '"overall":{"level":"available"'; do
    [ $(( $(date +%s) - t0 )) -gt 600 ] && break; sleep 5
  done
  yaz "   $(date -u +%H:%M:%S) Kibana: $(curl -s localhost:5601/api/status | grep -o '"overall":{"level":"[a-z]*"' | cut -d'"' -f6) · ES start'tan $(( $(date +%s) - t0 )) s sonra"
  $P --asama sonra | tee -a $GUNLUK
}

if calisan spark akis_iskelet.py || calisan araclar uretici.py; then
  echo "⚠️ başka bir akış işi ya da üretici çalışıyor — önce durdurun"; exit 1
fi
case "$1" in
  kafka) kafka_deneyi "${2:-120}" ;;
  tepe)  tepe_deneyi "${2:-600}" ;;
  s3)    s3_deneyi ;;
  mongo) mongo_deneyi ;;
  es)    es_deneyi ;;
  *) sed -n 2,9p "$0"; exit 1 ;;
esac
yaz "✓ bitti · $(date -u '+%H:%M') UTC · ayrıntılı çıktılar: $GECICI"
