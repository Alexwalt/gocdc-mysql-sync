#!/usr/bin/env bash
# 迁移回归：两个 MySQL 8.0 容器 + cdc-sync 直连同步 + cdc-recon 对账。
#
# 用法：
#   ./run.sh            # 全流程：up → sync → verify → scenario → verify → recon → down
#   ./run.sh up|sync|verify|scenario|recon|down
#   KEEP=1 ./run.sh     # 任何阶段失败或结束时保留容器与临时目录，便于排查
#
# 依赖：Docker（mysql:8.0、golang:1.25-alpine），端口 13407/13409 可用。
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
WORK=${WORK:-/tmp/cdc-regression}
SRC=cdc-reg-src
DST=cdc-reg-dst
SPORT=${SPORT:-13407}
DPORT=${DPORT:-13409}
PW=${PW:-CdcReg@2026}
DB=cdc_regression
TASK=reg
CTL_ADDR=127.0.0.1:19102
CDC_BIN=$ROOT/bin/cdc-sync
CTL_BIN=$ROOT/bin/cdcctl
RECON_BIN=$ROOT/bin/cdc-recon
KEEP=${KEEP:-0}

mkdir -p "$WORK"
log() { printf '\n== %s ==\n' "$*"; }
die() { printf '✗ %s\n' "$*" >&2; [ "$KEEP" = "1" ] || cleanup_quiet; exit 1; }

# 查询类调用显式关掉 stdin：docker exec -i 在未重定向时会吞掉调用方的脚本输入。
src() { docker exec "$SRC" mysql -uroot -p"$PW" --default-character-set=utf8mb4 "$@" </dev/null; }
dst() { docker exec "$DST" mysql -uroot -p"$PW" --default-character-set=utf8mb4 "$@" </dev/null; }
srcin() { docker exec -i "$SRC" mysql -uroot -p"$PW" --default-character-set=utf8mb4 "$@"; }
dstin() { docker exec -i "$DST" mysql -uroot -p"$PW" --default-character-set=utf8mb4 "$@"; }

wait_ready() {
  local i=0
  while [ $i -lt 90 ]; do
    docker exec "$1" mysqladmin ping -h127.0.0.1 -uroot -p"$PW" --silent >/dev/null 2>&1 && return 0
    sleep 2; i=$((i+1))
  done
  return 1
}

build() {
  [ -x "$CDC_BIN" ] && [ -x "$CTL_BIN" ] && [ -x "$RECON_BIN" ] && return 0
  log "编译 cdc-sync / cdcctl / cdc-recon"
  mkdir -p "$ROOT/bin"
  docker run --rm -v "$ROOT":/src -w /src \
    -e GOPROXY=${GOPROXY:-https://goproxy.cn,direct} -e GOFLAGS=-mod=mod \
    golang:1.25-alpine sh -c \
    'CGO_ENABLED=0 go build -o bin/cdc-sync ./cmd/cdcsync &&
     CGO_ENABLED=0 go build -o bin/cdcctl ./cmd/cdcctl &&
     CGO_ENABLED=0 go build -o bin/cdc-recon ./cmd/cdcrecon' || die "编译失败"
}

up() {
  log "启动两个 MySQL 容器（源 $SPORT / 目标 ${DPORT}）"
  docker rm -fv "$SRC" "$DST" >/dev/null 2>&1 || true
  docker run -d --name "$SRC" -e MYSQL_ROOT_PASSWORD="$PW" -p 127.0.0.1:"$SPORT":3306 \
    mysql:8.0 --server-id=101 --log-bin=mysql-bin --binlog-format=ROW \
    --binlog-row-image=FULL >/dev/null || die "源库启动失败"
  docker run -d --name "$DST" -e MYSQL_ROOT_PASSWORD="$PW" -p 127.0.0.1:"$DPORT":3306 \
    mysql:8.0 --server-id=102 >/dev/null || die "目标库启动失败"
  wait_ready "$SRC" || die "源库未就绪"
  wait_ready "$DST" || die "目标库未就绪"

  log "建账号"
  srcin <<'SQL' || die "源库建账号失败"
CREATE USER IF NOT EXISTS 'cdc_reader'@'%' IDENTIFIED BY 'Reader@2026';
GRANT SELECT, SHOW VIEW ON *.* TO 'cdc_reader'@'%';
GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'cdc_reader'@'%';
SQL
  dstin <<'SQL' || die "目标库建账号失败"
CREATE USER IF NOT EXISTS 'cdc_writer'@'%' IDENTIFIED BY 'Writer@2026';
CREATE DATABASE IF NOT EXISTS cdc_meta;
GRANT CREATE ON *.* TO 'cdc_writer'@'%';
GRANT ALL ON cdc_regression.* TO 'cdc_writer'@'%';
GRANT ALL ON cdc_meta.* TO 'cdc_writer'@'%';
SQL

  log "源库造数：200 万行（约 1~2 分钟）"
  srcin < "$HERE/sql/01-schema-and-mock-data.sql" > "$WORK/01.log" 2>&1 \
    || { tail -20 "$WORK/01.log"; die "造数失败"; }
  tail -12 "$WORK/01.log"

  log "记录位点并全量 dump 到目标库"
  docker exec "$SRC" mysqldump -uroot -p"$PW" --single-transaction \
    --source-data=2 --set-gtid-purged=OFF --databases cdc_regression \
    > "$WORK/dump.sql" || die "dump 失败"
  LC_ALL=C sed -nE "s/.*(SOURCE|MASTER)_LOG_FILE='([^']+)', (SOURCE|MASTER)_LOG_POS=([0-9]+).*/\2 \4/p" \
    "$WORK/dump.sql" > "$WORK/pos" || die "读取快照位点失败"
  [ -s "$WORK/pos" ] || die "快照未包含 binlog 位点"
  cat "$WORK/pos"
  dstin < "$WORK/dump.sql" || die "导入目标库失败"
  dst -e "SELECT COUNT(*) AS t_user_rows FROM cdc_regression.t_user" || die "目标库校验失败"
}

ensure_sync() {
  [ -f "$WORK/sync.pid" ] && kill -0 "$(cat "$WORK/sync.pid")" 2>/dev/null && return 0
  return 1
}

sync() {
  ensure_sync && { log "同步已在运行"; return 0; }
  read -r FILE POS < "$WORK/pos" || die "缺少位点文件，先执行 up"
  log "启动 cdc-sync：$FILE:$POS"
  env SRC_HOST=127.0.0.1 SRC_PORT="$SPORT" SRC_USER=cdc_reader SRC_PASSWORD='Reader@2026' \
      DST_HOST=127.0.0.1 DST_PORT="$DPORT" DST_USER=cdc_writer DST_PASSWORD='Writer@2026' \
      CDC_SCHEMAS="$DB" \
      CDC_TABLES=t_user,t_goods,t_order,t_appraisal,t_type_coverage,t_user_favorite \
      CDC_TASK_ID="$TASK" CDC_SERVER_ID=2001 \
      CDC_START_FILE="$FILE" CDC_START_POS="$POS" CDC_START_FORCE=1 \
      CDC_OUT_DIR="$WORK/out" CDC_SPOOL_DIR="$WORK/spool" \
      CDC_METRICS_PORT=19101 CDC_CTL_PORT=19102 CDC_CTL_TOKEN=regctl \
      "$CDC_BIN" > "$WORK/sync.log" 2>&1 &
  echo $! > "$WORK/sync.pid"
  sleep 3
  grep -q '就绪\|最终起始位点' "$WORK/sync.log" || { tail -30 "$WORK/sync.log"; die "同步启动失败"; }
}

wait_catchup() {
  local tf=$1 tp=$2 i=0
  while [ $i -lt 300 ]; do
    read -r f p <<< "$(dst -N -e "SELECT binlog_file, binlog_pos FROM cdc_meta._cdc_progress WHERE task_id='reg'" 2>/dev/null)"
    if [ -n "${f:-}" ] && { [ "$f" \> "$tf" ] || { [ "$f" = "$tf" ] && [ "$p" -ge "$tp" ]; }; }; then
      log "已追平：目标 ${f}:${p}，源端 $tf:$tp"
      return 0
    fi
    sleep 2; i=$((i+1))
  done
  die "300 秒内未追平（目标 ${f:-}:${p:-} / 源端 ${tf}:${tp}），看 $WORK/sync.log"
}

verify() {
  log "两边跑 03-verify.sql"
  srcin < "$HERE/sql/03-verify.sql" > "$WORK/verify-src.txt" 2>&1 || die "源库核对失败"
  dstin < "$HERE/sql/03-verify.sql" > "$WORK/verify-dst.txt" 2>&1 || die "目标库核对失败"
  if diff -u "$WORK/verify-src.txt" "$WORK/verify-dst.txt" > "$WORK/verify.diff"; then
    printf '✓ 行数与校验和完全一致\n'
  else
    printf '差异如下（< 源库   > 目标库）：\n'
    head -60 "$WORK/verify.diff"
    case "${1:-inspect}" in
      baseline) die "全量基线不一致" ;;
      incremental)
        local side
        for side in src dst; do
          awk '$1 == "分界" {exit} $1 ~ /^t_/ && $1 != "t_user" && $1 != "t_app_feedback"' \
            "$WORK/verify-$side.txt" > "$WORK/verify-core-$side.txt"
        done
        diff -u "$WORK/verify-core-src.txt" "$WORK/verify-core-dst.txt" || die "出现非预期表差异"
        [ "$(src -Nse "SELECT COUNT(*) FROM $DB.t_user WHERE id=200")" = 1 ] &&
          [ "$(dst -Nse "SELECT COUNT(*) FROM $DB.t_user WHERE id=200")" = 0 ] ||
          die "目标预置缺行的行为与预期不符"
        ;;
    esac
  fi
}

scenario() {
  log "场景 1：暂停同步，在目标库埋入增/改/删"
  "$CTL_BIN" -addr "$CTL_ADDR" -token regctl pause "回归：目标库埋点" || die "pause 失败"
  dstin < "$HERE/sql/04-target-insert-conflict.sql" > "$WORK/04.log" 2>&1 || die "04 执行失败"
  "$CTL_BIN" -addr "$CTL_ADDR" -token regctl resume || die "resume 失败"

  log "场景 2：源库增量写入（20 万用户 + 20 万商品 + 2 万更新）"
  srcin < "$HERE/sql/05-source-incremental-load.sql" > "$WORK/05.log" 2>&1 || { tail -20 "$WORK/05.log"; die "05 执行失败"; }

  log "源库动被目标库改过/删过的两行，再跑各类增量 DML"
  srcin < "$HERE/sql/04b-source-touch.sql" > "$WORK/04b.log" 2>&1 || die "04b 执行失败"
  srcin < "$HERE/sql/02-incremental-dml.sql" > "$WORK/02.log" 2>&1 || die "02 执行失败"

  src -N -e "SHOW MASTER STATUS" | awk '{print $1, $2}' > "$WORK/pos2"
  read -r f p < "$WORK/pos2"
  log "等待追平（目标端收到 ${f}:${p}）"
  wait_catchup "$f" "$p"
}

recon() {
  log "对账（单列整数主键的 4 张表）"
  local t rc expected
  for t in cdc_regression.t_user cdc_regression.t_goods cdc_regression.t_order cdc_regression.t_appraisal; do
    "$RECON_BIN" --src-host 127.0.0.1 --src-port "$SPORT" --src-user cdc_reader \
      --src-password 'Reader@2026' --src-charset utf8mb4 \
      --dst-host 127.0.0.1 --dst-port "$DPORT" --dst-user cdc_writer \
      --dst-password 'Writer@2026' --dst-charset utf8mb4 \
      --tables "$t" --pk id --chunk 20000 --quiet > "$WORK/recon-${t#cdc_regression.}.log" 2>&1
    rc=$?
    printf '  %-26s 退出码 %d  %s\n' "$t" "$rc" "$(tail -1 "$WORK/recon-${t#cdc_regression.}.log")"
    expected=0
    if [ "$t" = "$DB.t_user" ]; then
      expected=1
      grep -Eq '仅源端有 1 行：200$' "$WORK/recon-t_user.log" || die "用户表差异与预期不符"
    fi
    [ "$rc" -eq "$expected" ] || die "$t 的对账退出码为 $rc，预期 $expected"
  done
  cat <<'TIP'

  预期：t_goods / t_order / t_appraisal 为 0；t_user 为 1（目标库删掉的 id=200
  不会被源端 UPDATE 补回）。t_app_feedback 无主键、t_user_favorite 复合主键，不在对账范围。
TIP
}

cleanup_quiet() {
  [ -f "$WORK/sync.pid" ] && kill "$(cat "$WORK/sync.pid")" 2>/dev/null
  docker rm -fv "$SRC" "$DST" >/dev/null 2>&1 || true
}

down() {
  log "清理"
  [ -f "$WORK/sync.pid" ] && kill "$(cat "$WORK/sync.pid")" 2>/dev/null
  docker rm -fv "$SRC" "$DST" >/dev/null 2>&1 || true
  rm -rf "$WORK"
  echo "已清理容器与 $WORK"
}

case "${1:-all}" in
  up) up ;;
  sync) sync ;;
  verify) verify ;;
  scenario) scenario ;;
  recon) recon ;;
  down) down ;;
  all)
    build; up; sync
    # 基线：目标库来自全量 dump，此时还没有增量事件，_cdc_progress 尚无记录，
    # 不能等位点——直接核对行数与校验和。
    sleep 3
    verify baseline
    scenario
    verify incremental
    recon
    log "完成"
    [ "$KEEP" = "1" ] && echo "KEEP=1：容器与 $WORK 保留" || down
    ;;
  *) echo "用法：$0 [up|sync|verify|scenario|recon|down|all]"; exit 2 ;;
esac