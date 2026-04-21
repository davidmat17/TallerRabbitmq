#!/usr/bin/env bash
set -euo pipefail

BASE="/opt/tallerRabbitmq/escenario2/nodo_broker"

mkdir -p "$BASE"
cd "$BASE"

cat > .env <<'EOF'
RABBITMQ_USER=software3
RABBITMQ_PASS=Software3Rabbit2026!
EOF

cat > docker-compose.yml <<'EOF'
services:
  rabbitmq:
    image: rabbitmq:3-management
    container_name: rabbitmq_s2
    hostname: rabbitmq
    restart: unless-stopped
    env_file:
      - .env
    environment:
      RABBITMQ_DEFAULT_USER: ${RABBITMQ_USER}
      RABBITMQ_DEFAULT_PASS: ${RABBITMQ_PASS}
    ports:
      - "5672:5672"
      - "15672:15672"
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
      interval: 10s
      timeout: 5s
      retries: 10
EOF

echo "Escenario 2 - nodo broker creado en: $BASE"
echo "Para levantarlo:"
echo "  cd $BASE"
echo "  docker compose up -d"
