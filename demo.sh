#!/usr/bin/env bash
# Crash demo: send 6 payments, kill the worker midway, and check that none is lost.
# Run with: make demo   (it adds 6 test rows to your local database)
set -euo pipefail

PREFIX="DEMO-$(date +%s)"

saved() {
  docker exec afaos_fault_recovery python3 -c "
import sqlite3
c = sqlite3.connect('/app/data/afaos_audit.db')
q = 'SELECT COUNT(*), COUNT(DISTINCT workflow_id) FROM execution_audit_logs WHERE workflow_id LIKE ?'
print(*c.execute(q, ('$PREFIX%',)).fetchone())"
}

wait_for() {  # wait_for <rows> <max seconds>
  local start=$SECONDS rows
  while true; do
    rows=$(saved | cut -d' ' -f1)
    [ "$rows" -ge "$1" ] && return 0
    if [ $((SECONDS - start)) -ge "$2" ]; then
      echo "FAILED: only $rows payments saved after $2 seconds"
      exit 1
    fi
    sleep 1
  done
}

echo "1. Starting the services..."
docker compose up -d --build

echo "2. Sending 6 payments (the worker allows 3 every 10 seconds)..."
docker exec afaos_fault_recovery python3 -c "
import redis
r = redis.Redis(host='redis')
for i in range(1, 7):
    r.xadd('afaos:stream:event_ledger', {'reference_id': f'$PREFIX-{i}', 'type': 'payment', 'amount': '5000'})"
wait_for 3 120

echo "3. Killing the worker while it holds an unfinished payment..."
sleep 1
docker kill afaos_orchestrator >/dev/null
killed_at=$SECONDS
echo "   Saved so far: $(saved | cut -d' ' -f1) of 6"

echo "4. Waiting for fault_recovery to take over the stuck payment..."
wait_for 4 120
echo "   Recovered $((SECONDS - killed_at)) seconds after the kill"

echo "5. Restarting the worker to finish the rest (it waits for the old lock to expire)..."
docker start afaos_orchestrator >/dev/null
wait_for 6 180

read -r rows unique <<< "$(saved)"
echo "RESULT: sent 6, saved $unique, duplicate rows $((rows - unique))"
