# deploy 目录

```
deploy/
├── docker-compose.yaml      同步服务 + 可选的对账服务
├── docker-compose.platform.yaml 当前 Web 管理台（前端 + 后端）
├── docker-compose.web-standalone.yaml 第一代管理台 + 独立 worker 模板（兼容保留）
├── .env.example             全部配置项（复制成 .env）
├── web-tasks.example.json   旧版外部 worker 任务登记模板
├── build/
│   ├── Dockerfile.sync      cdc-sync + cdcctl 镜像
│   └── Dockerfile.recon     cdc-recon 镜像
└── ci/ci.sh                 CI 入口：gofmt/vet/build/test/覆盖率/race
```

## 部署形态

当前 Web 管理台使用 `docker-compose.platform.yaml`。它需要部署机上的
`platform-image/cdc-web`、`platform-image/cdc-sync`，以及 `/etc/gocdc-web` 和
`/var/lib/gocdc-platform` 下的受控配置与状态目录。`.106` 当前使用这套部署。

`docker-compose.web-standalone.yaml` 是第一代部署模板（管理台 + 独立 worker），仅作兼容
保留。`.106` 上原来运行的这套旧版 worker 已于 2026-11-27 删除，`tasks.json` 改为 `[]`；
该机现在只运行 `docker-compose.platform.yaml` 这一套。

同步进程是**单进程**：同时连接源库（只读）与目标库（读写）。两台库可以同机、同机房或跨网段，
只要同步进程所在机器能同时访问两端。对账进程独立，两端都直连。

## CLI 同步启动

```bash
cp deploy/.env.example deploy/.env
$EDITOR deploy/.env          # 至少改 SRC_*/DST_*/CDC_SCHEMAS
cd deploy && docker compose up -d --build
```

- 只起同步：默认就是。
- 同时起定时对账：`docker compose --profile recon up -d --build`。
- 查看日志：`docker compose logs -f sync`。
- 指标：宿主机 `curl http://127.0.0.1:9101/metrics`。

数据放在 `deploy/data/{out,spool,recon}`，容器重建不丢位点与缓存。

## 镜像

两个镜像都从仓库根目录构建，不依赖任何私有仓库：

```bash
docker build -f deploy/build/Dockerfile.sync  --build-arg VERSION=1.0.0 -t gocdc-mysql-sync:1.0.0 .
docker build -f deploy/build/Dockerfile.recon --build-arg VERSION=1.0.0 -t gocdc-mysql-sync-recon:1.0.0 .
```

版本号同时注入日志、`/health` 与 `cdcctl -version`；构建期有断言，注入失败会直接让构建失败。

**升级**：改 `CDC_VERSION` 后 `docker compose up -d --build`。三个元数据表结构向后兼容，无需迁移；
升级前确认没有正在执行的 DDL 变更。

**回滚**：把 `CDC_VERSION` 改回旧值重建。位点与幂等记录在目标库，回滚不会重放已确认的数据；
若旧版本不认识新版本写入的 DDL 记录，先对一次账确认结构一致。

## 验收顺序

1. `docker compose logs sync` 出现「元数据表就绪」「隔离级别确认：READ-COMMITTED」。
2. `curl http://127.0.0.1:9101/health` 返回 `{"status":"ok"}`。
3. 源库改一行，观察 `cdc_source_rows_total`、`cdc_apply_rows_total` 增长，目标库该行已变。
4. 跑一次对账，退出码 0。

详细步骤见仓库根目录部署指南。

## CI

`deploy/ci/ci.sh` 是本地与 CI 共用的唯一入口：

```bash
./deploy/ci/ci.sh          # 全套（含 race）
./deploy/ci/ci.sh --fast   # 跳过 race
```

宿主机没有 Go 时用 `make vet && make test && make race`（Docker 内执行）。
