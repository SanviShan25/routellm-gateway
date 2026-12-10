#!/usr/bin/env bash
# Starts only the backing services (for `cargo test` with integration tests).
set -euo pipefail
docker compose up -d redis postgres
until docker compose exec -T postgres pg_isready -U routellm >/dev/null 2>&1; do sleep 1; done
docker compose exec -T postgres psql -U routellm -tc "SELECT 1 FROM pg_database WHERE datname='routellm_test'" | grep -q 1 \
  || docker compose exec -T postgres psql -U routellm -c "CREATE DATABASE routellm_test"
echo 'export REDIS_URL=redis://127.0.0.1:6379'
echo 'export DATABASE_URL=postgres://routellm:routellm@127.0.0.1:5432/routellm_test'
