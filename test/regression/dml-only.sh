#!/usr/bin/env bash
# Isolated MySQL integration test for the web worker's DML-only lifecycle.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
src="cdc-web-dml-src-$$"
dst="cdc-web-dml-dst-$$"
worker_pid=
ctl_port=${CDC_TEST_CTL_PORT:-19272}
password='LocalFixtureOnly@2026'

cleanup() {
  if [[ -n $worker_pid ]]; then
    kill "$worker_pid" 2>/dev/null || true
    wait "$worker_pid" || true
  fi
  docker rm -fv "$src" "$dst" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

status() {
  curl -fsS --max-time 2 -H 'X-CDC-Token: test-token' "http://127.0.0.1:${ctl_port}/ctl/status" 2>/dev/null
}
source_sql() { docker exec -e MYSQL_PWD="$password" "$src" mysql -uroot -Nse "$1"; }
target_sql() { docker exec -e MYSQL_PWD="$password" "$dst" mysql -uroot -Nse "$1"; }
await_true() {
  local n
  for ((n=0; n<40; n++)); do
    if "$@"; then return 0; fi
    sleep 0.5
  done
  if [[ -f $work/sync.log ]]; then tail -40 "$work/sync.log" >&2; fi
  echo "timed out: $*" >&2
  return 1
}
mysql_ready() {
  docker exec -e MYSQL_PWD="$password" "$1" mysql -h127.0.0.1 -uroot -Nse 'SELECT 1' >/dev/null 2>&1
}
target_value() { [[ $(target_sql "$1") == "$2" ]]; }
worker_has() {
  local response
  response=$(status) || return 1
  python3 -c 'import json,sys; x=json.loads(sys.argv[1]); sys.exit(not all(x.get(k)==v for k,v in json.loads(sys.argv[2]).items()))' "$response" "$1"
}


test -x "$root/bin/cdc-sync"
docker run -d --name "$src" -e MYSQL_ROOT_PASSWORD="$password" -p 127.0.0.1::3306 mysql:8.0 \
  --server-id=61 --log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL >/dev/null
docker run -d --name "$dst" -e MYSQL_ROOT_PASSWORD="$password" -p 127.0.0.1::3306 mysql:8.0 \
  --server-id=62 >/dev/null
await_true mysql_ready "$src"
await_true mysql_ready "$dst"
src_addr=$(docker port "$src" 3306/tcp)
dst_addr=$(docker port "$dst" 3306/tcp)
source_sql 'CREATE DATABASE sync_web_fixture; CREATE TABLE sync_web_fixture.items (id INT PRIMARY KEY, qty INT NOT NULL); INSERT INTO sync_web_fixture.items VALUES (1, 10)'
docker exec -e MYSQL_PWD="$password" "$src" mysqldump -uroot --single-transaction --source-data=2 \
  --set-gtid-purged=OFF --databases sync_web_fixture > "$work/data.sql"
docker exec -i -e MYSQL_PWD="$password" "$dst" mysql -uroot < "$work/data.sql"
read -r file pos < <(sed -nE "s/.*(SOURCE|MASTER)_LOG_FILE='([^']+)', (SOURCE|MASTER)_LOG_POS=([0-9]+).*/\2 \4/p" "$work/data.sql")
[[ -n $file && $pos -ge 4 ]]
echo "PASS snapshot import and matching start position $file:$pos"

start_worker() {
  env SRC_HOST=127.0.0.1 SRC_PORT="${src_addr##*:}" SRC_USER=root SRC_PASSWORD="$password" \
      DST_HOST=127.0.0.1 DST_PORT="${dst_addr##*:}" DST_USER=root DST_PASSWORD="$password" \
      CDC_TASK_ID=web-dml-smoke CDC_SCHEMAS=sync_web_fixture CDC_TABLES=items CDC_SERVER_ID=6301 \
      CDC_OUT_DIR="$work/out" CDC_SPOOL_DIR="$work/spool" CDC_SKIP_DDL=1 CDC_METRICS_PORT=0 \
      CDC_CTL_PORT="$ctl_port" CDC_CTL_TOKEN=test-token \
      CDC_START_FILE="$file" CDC_START_POS="$pos" CDC_START_FORCE=0 \
      "$root/bin/cdc-sync" >> "$work/sync.log" 2>&1 &
  worker_pid=$!
  await_true worker_has '{"state":"running","skip_ddl":true}'
}
control() {
  curl -fsS -X POST -H 'X-CDC-Token: test-token' "http://127.0.0.1:${ctl_port}/ctl/$1" >/dev/null
}

start_worker
source_sql 'UPDATE sync_web_fixture.items SET qty=11 WHERE id=1'
await_true target_value 'SELECT qty FROM sync_web_fixture.items WHERE id=1' '11'
control pause
await_true worker_has '{"state":"paused","pause_complete":true}'
source_sql 'UPDATE sync_web_fixture.items SET qty=12 WHERE id=1'
target_value 'SELECT qty FROM sync_web_fixture.items WHERE id=1' '11'
control resume
await_true target_value 'SELECT qty FROM sync_web_fixture.items WHERE id=1' '12'
echo 'PASS pause drains transactions and resume delivers a later commit'

target_sql 'ALTER TABLE sync_web_fixture.items ADD COLUMN stage_flag VARCHAR(24) DEFAULT NULL'
source_sql 'UPDATE sync_web_fixture.items SET qty=13 WHERE id=1'
await_true target_value 'SELECT qty FROM sync_web_fixture.items WHERE id=1' '13'
source_sql "ALTER TABLE sync_web_fixture.items ADD COLUMN stage_flag VARCHAR(24) DEFAULT NULL; UPDATE sync_web_fixture.items SET stage_flag='released' WHERE id=1"
await_true target_value 'SELECT stage_flag FROM sync_web_fixture.items WHERE id=1' 'released'
source_sql 'ALTER TABLE sync_web_fixture.items ADD INDEX src_only (qty)'
read -r ddl_file ddl_pos < <(source_sql 'SHOW MASTER STATUS' | awk '{print $1, $2}')
await_true target_value "SELECT COUNT(*) FROM cdc_meta._cdc_applied WHERE task_id='web-dml-smoke' AND commit_file='$ddl_file' AND commit_pos=$ddl_pos" 1
target_value "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='sync_web_fixture' AND TABLE_NAME='items' AND INDEX_NAME='src_only'" 0
target_value "SELECT COUNT(*) FROM cdc_meta._cdc_ddl WHERE task_id='web-dml-smoke'" 0
echo 'PASS staging-first column and DML, skipped index recorded as a processed batch'

kill -TERM "$worker_pid"
wait "$worker_pid"
worker_pid=
source_sql "UPDATE sync_web_fixture.items SET qty=14 WHERE id=1; INSERT INTO sync_web_fixture.items (id,qty,stage_flag) VALUES (2,20,'after-restart')"
start_worker
await_true target_value 'SELECT stage_flag FROM sync_web_fixture.items WHERE id=2' 'after-restart'
target_value 'SELECT qty FROM sync_web_fixture.items WHERE id=1' "14"
grep -q '从本地进度续读' "$work/sync.log"
echo 'PASS restart resumes from the persisted checkpoint'
