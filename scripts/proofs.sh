#!/usr/bin/env bash
# Captures "preuves obligatoires" en ligne de commande, enregistrees dans results/proofs/
#   ./scripts/proofs.sh
set -uo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas reecrire les chemins /opt/...
cd "$(dirname "$0")/.."
OUT=results/proofs
mkdir -p "$OUT"

echo "== Spark Master : workers actifs ==" | tee "$OUT/spark_master_workers.txt"
docker compose exec -T jupyter python3 -c "
import json, urllib.request
d = json.load(urllib.request.urlopen('http://spark-master:8080/json/'))
print('status:', d['status'], '| workers:', len(d['workers']), '| cores:', d['cores'], '| memory MB:', d['memory'])
for w in d['workers']:
    print('  ', w['id'], w['host'], w['state'], w['cores'], 'cores', w['memory'], 'MB')
" | tee -a "$OUT/spark_master_workers.txt"

echo; echo "== mc ls --recursive local/lake/ ==" | tee "$OUT/mc_ls_lake.txt"
docker compose exec -T mc mc ls --recursive local/lake/ | grep -v '/_delta_log/.*\.crc$' | tee -a "$OUT/mc_ls_lake.txt" | tail -40
echo "(liste complete : $OUT/mc_ls_lake.txt)"
docker compose exec -T mc mc du --depth 3 local/lake/ | tee "$OUT/mc_du_lake.txt"

echo; echo "== kafka-topics.sh --describe ==" | tee "$OUT/kafka_topic.txt"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --describe --topic trips | tee -a "$OUT/kafka_topic.txt"

echo; echo "== kafka-consumer-groups.sh --describe ==" | tee "$OUT/kafka_consumer_groups.txt"
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list \
  | tee -a "$OUT/kafka_consumer_groups.txt"
for g in $(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list | grep '^pedali-' | tr -d '\r'); do
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
    --describe --group "$g" 2>/dev/null | tee -a "$OUT/kafka_consumer_groups.txt"
done

echo; echo "== Checkpoint Silver : derniers offsets ==" | tee "$OUT/checkpoint_offsets.txt"
LAST=$(docker compose exec -T mc mc ls local/lake/checkpoints/silver_trips_clean/offsets/ 2>/dev/null \
       | awk '{print $NF}' | grep -E '^[0-9]+$' | sort -n | tail -1)
if [ -n "${LAST:-}" ]; then
  echo "offsets/$LAST :" | tee -a "$OUT/checkpoint_offsets.txt"
  docker compose exec -T mc mc cat "local/lake/checkpoints/silver_trips_clean/offsets/$LAST" | tee -a "$OUT/checkpoint_offsets.txt"
fi
echo; echo "Fichiers ecrits dans $OUT/"
