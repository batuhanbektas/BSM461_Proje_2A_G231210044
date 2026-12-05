#!/usr/bin/env bash
# Adım 11 · Z8 — tek Kafka bölümünün taşıyabildiği olay hızı (bölüm sayısı hesabı için).
# Bilgisayarda (Git Bash) çalışır, Kafka'nın kendi performans araçlarını kafka kapsayıcısında çağırır:
#   bash is/kafka_olcum.sh
# Konu: kafka-olcum-1b (1 bölüm, ölçümden sonra silinir) · kayıt 179 B (olay_boyutu_ortalama) ·
#   üretici: acks=all + idempotent, linger.ms=20, lz4 (uretici.py'nin ayarları) · 600.000 kayıt
#   karşılaştırma (isteğe bağlı, Z8): aynı üretici acks=1, idempotent kapalı
# Ham çıktı: kanit/adim11_kafka_perf.txt
export MSYS_NO_PATHCONV=1
K="docker compose exec -T kafka /opt/kafka/bin"
KONU=kafka-olcum-1b
N=600000
CIKTI=kanit/adim11_kafka_perf.txt
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $KONU >/dev/null 2>&1   # önceki çalıştırmadan kaldıysa
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $KONU --partitions 1 2>&1 | grep -v JAVA_TOOL
{
  echo "# kafka_olcum.sh · $(date -u '+%Y-%m-%d %H:%M') UTC · Kafka 4.0.0 tek düğüm (Docker) · konu $KONU, 1 bölüm · kayıt 179 B"
  echo "## üretici: kafka-producer-perf-test --num-records $N --record-size 179 --throughput -1 acks=all enable.idempotence=true linger.ms=20 compression.type=lz4"
  $K/kafka-producer-perf-test.sh --topic $KONU --num-records $N --record-size 179 --throughput -1 \
    --producer-props bootstrap.servers=localhost:9092 acks=all enable.idempotence=true linger.ms=20 compression.type=lz4 2>&1 \
    | grep -v JAVA_TOOL | tail -1
  echo "## üretici (karşılaştırma): acks=1 enable.idempotence=false linger.ms=20 compression.type=lz4"
  $K/kafka-producer-perf-test.sh --topic $KONU --num-records $N --record-size 179 --throughput -1 \
    --producer-props bootstrap.servers=localhost:9092 acks=1 enable.idempotence=false linger.ms=20 compression.type=lz4 2>&1 \
    | grep -v JAVA_TOOL | tail -1
  echo "## tüketici: kafka-consumer-perf-test --messages $N"
  $K/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic $KONU --messages $N --timeout 60000 2>&1 \
    | grep -v JAVA_TOOL | tail -2
} | tee $CIKTI
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $KONU >/dev/null 2>&1
echo "✓ $CIKTI · konu $KONU silindi"
