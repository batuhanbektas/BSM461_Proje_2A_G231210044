# Kitten yapılan değişiklikler

Yönerge gereği `docker-compose.yml`'de kite göre yapılan her değişiklik burada.
(Proje README'si yazılırken bu bölüm README'ye taşınacak.)

## 1. s3 healthcheck: `localhost` → `s3` (2026-12-01)

- **Ne değişti:** `docker-compose.yml` 61. satır
  `http://localhost:9333/cluster/status` → `http://s3:9333/cluster/status`
- **Neden:** SeaweedFS 4.48 master'ı yalnızca konteyner IP'sinde dinletiyor
  (log: `Start Seaweed Master ... at 172.18.0.3:9333`). Konteyner içinden
  `localhost:9333` isteği `Connection refused` alıyor; s3 `unhealthy` kalıyor ve
  `depends_on: service_healthy` yüzünden s3-kur, spark ve araclar hiç başlamıyordu.
- **Nasıl doğrulandı:** `docker compose exec s3 wget -q -O - http://s3:9333/cluster/status`
  → `{"IsLeader":true,...}`. Değişiklikten sonra bütün kapsayıcılar ayağa kalktı,
  doğrulama çıktısı: `kanit/ortam.txt`.
- **Ortam:** Windows 11, Docker Desktop v4.100.1, WSL 3.0.5.

## Önkoşul notu (Windows)

- WSL güncel olmalı. Docker Desktop "WSL is unresponsive" hatası verirse yönetici
  PowerShell'de `wsl --update` (olmazsa `winget install Microsoft.WSL`), gerekirse yeniden başlat.
