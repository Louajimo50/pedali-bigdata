#!/usr/bin/env bash
# Genere l'historique (Partie 2) et le copie dans lake/bronze/history/
#   ./scripts/load_history.sh [N]        (N = nombre d'evenements, 50000 par defaut)
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas reecrire les chemins /opt/...
cd "$(dirname "$0")/.."
N="${1:-50000}"
docker compose exec -T jupyter python /opt/pedali/producer/producer.py --mode file --n "$N" \
  --out /opt/pedali/data/trips_history.jsonl
docker compose exec -T mc mc cp /data/trips_history.jsonl local/lake/bronze/history/trips_history.jsonl
docker compose exec -T mc mc ls --recursive local/lake/bronze/history/
