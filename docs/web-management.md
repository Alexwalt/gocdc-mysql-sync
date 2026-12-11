---
type: Note
---

# gocdc Web 管理与 Passport 接入

新版前后端 Docker 部署、Web 任务操作和实测结果见 [gocdc 管理台改版验收](./platform-acceptance.md)。

`cdc-web` 是独立管理进程，内置 Web 管理台。新平台支持在页面登记 MySQL 数据源、选择库表、创建全量/增量任务、执行结构审批、运行结构和数据对比、配置调度与限速、管理用户授权和钉钉通知；同时也兼容旧版 `tasks.json` 登记的外部 worker 任务，用于展示状态、暂停恢复和读取报告。一个 Web 进程可以访问同一网络命名空间内的 worker 控制端口。Web 重启后用户重新登录，worker 继续运行。

## 使用说明

### 登录与角色

- 本地恢复入口默认暴露在回环地址，账号固定为 `admin`，密码摘要由 `CDC_WEB_BOOTSTRAP_SHA256` 注入。本地登录从成功登录起有效 8 小时。首次登录后立即在「登录与权限 → 用户授权 → 本地超管 → 修改密码」改成 12 位以上新密码。
- 内网测试需要直连时，可为前端同时设置 `CDC_FRONTEND_ADMIN_DIRECT_HOST` 和 `CDC_FRONTEND_ADMIN_DIRECT_CLIENT`，分别填写服务器和获准访问的客户端的精确私网 IPv4 地址。浏览器使用服务器地址和原超管端口访问。前端按实际连接地址限制访问，并核验页面来源。直连使用 HTTP，适用于受控内网测试。
- 正式入口使用 Passport OIDC。已授权用户首次登录自动登记为只读；管理员可在用户列表调整或删除授权。删除授权的用户再次登录会恢复为只读。

| 角色 | 权限 |
| --- | --- |
| 只读 | 查看任务、状态、进度和对比结论 |
| 运维 | 创建/启动/停止/归档任务、修改限速和调度、执行对比、查看日志 |
| 管理员 | 运维权限，外加数据源、用户授权、钉钉通知和结构审批 |

### 配置数据源

进入「数据源」，管理员点击「添加 MySQL 数据源」，填写名称、主机、端口、账号、密码；RDS 域名直接填域名，需要 TLS 时勾选「启用 TLS 并校验证书」。先点「测试连接」，成功后保存。源库账号至少需要读取同步库、binlog 和表结构；目标库账号需要读写同步库和元数据库。两端可见库由实际权限以及 `CDC_RUNNER_ALLOWED_SCHEMAS` 白名单共同决定。

### 新建复制任务

进入「复制任务」，点击「新建复制任务」，按向导完成三步：

1. 选择不同的源数据源和目标数据源，选择两端同名库，搜索并勾选表。页面会提示主键信息；无主键表不要选择。
2. 选择复制类型：
   - **仅全量**：把选定表从源端导入目标端。可选择「覆盖目标同名表」，导入暂存库后原子换表；当前要求独立 InnoDB 表且无外键、无触发器。
   - **全量 + 增量**：先做一致性快照，再从导出文件中的 binlog 位点接增量。
   - **仅增量**：目标端已有历史数据时，填写与该数据对应的 Binlog 文件和位置。
3. 配置全量读取/导入限速、增量目标写并发、执行计划和 DDL 审批。调度时间按北京时间计算。确认页会再次展示源端、目标端、已选表和同名表策略。核对复制方向、覆盖提示和预检结果后创建任务。

复制任务列表顶部可按运行、待结构审批和失败状态筛选，也可用列表筛选选择已归档等其他状态。每条任务同时显示状态和当前阶段。

任务详情的「运行总览」显示状态、阶段、持久位点、待提交事务、Worker 累计落库行数和调度配置。全量导出显示已传输数据量，已知传输总量时显示进度。运维可启动、暂停、恢复、停止、归档、编辑限速和调度。处于待启动、失败、已停止、已中断、已完成或已归档的任务可删除；运行中、启动中、停止中和等待审批的任务必须先停止或完成审批。

「同步对象」可以按表名查询任务范围。运维可从已登记数据源的任务发起结构或数据对比，向导带入源端、目标端和当前仍可选的任务表，核对后点击「开始对比」才会执行。「执行日志」仅对运维和管理员开放，可手动刷新并搜索执行器返回的最近 32 KiB 日志。
包含 `FLOAT` 或 `DOUBLE` 的任务会自动使用保精度快照。所选表通过同一个 InnoDB 一致性快照读取，浮点列用 MySQL 二进制协议取值，再写成能恢复原存储值的 SQL。全量接增量会在启动时短暂使用全局读锁，固定快照和 Binlog 位点后立即释放，需要源库账号有相应权限。导出仍受任务限速和节点快照大小限制。安排导出期间避免对所选表做 DDL。以前已导入的舍入值需要重新全量导入或定向校正。


### 结构变更

源端 DDL 会被解析并按位点顺序处理。目标端兼容时可自动同步；不兼容时任务进入「待结构审批」，页面展示两端结构、待审批 Binlog SQL 和计划执行的目标 SQL。管理员可以直接确认执行，也可以先通过 CloudDM 或其他工单流程手工改目标端，再点「已手动变更，校验并继续」。关闭 DDL 审批时，源端 DDL 不会转发到目标端，但位点仍会前进。

### 数据库对比

「数据库对比」支持结构对比和数据对比。结构对比检查列、默认值、可空性、索引、外键、生成列等定义差异；数据对比按主键分桶，可设置分桶宽度和读取间隔。结果页可按表名及一致性筛选对象，数据对比继续区分仅源端、仅目标端和值不同的主键，并可导出 JSON。对比应在静止区间执行；两端持续写入时会产生时点差异。

若字符列的排序规则相同，显式声明该规则对应的字符集与省略该声明视为等价。报告仍保留两端原始建表定义。

结构对比发现差异时，在结果的「变更 SQL」按表查看并复制目标端 DDL。支持按源端定义创建缺失表、增加或修改列、新增或替换同名二级索引，以及新增约束。仅目标端存在的对象、主键差异、已有约束变化和表选项差异显示人工处理提示。SQL 基于报告记录的结构生成，旧报告中已读取到两端定义的表也可查看；早期报告若只显示目标表读取失败，重新对比以确认是否确实缺表。

执行前确认目标库及当前结构，检查已有数据能否满足改列、唯一索引和外键约束。涉及外键时按依赖顺序执行。通过 CloudDM 审核并在目标库执行 SQL，完成后重新发起结构对比。此处的 SQL 为建议，页面仅提供查看、复制和导出。

### 通知、存储和清理

管理员在「钉钉通知」配置官方群机器人 Webhook 和加签密钥，先发送测试消息，再按需开启复制和对比通知。发送记录可在页面删除。

管理台元数据默认写入 SQLite，路径必须在持久卷；需要集中备份或多实例共享时切换 MySQL。切换存储不会自动复制旧数据。页面支持删除终止态任务、数据源、对比记录和明细、钉钉通知记录、Passport 用户授权；任务执行日志、快照、worker 位点和对比原始文件继续保存在状态目录。

## Passport 应用

| Passport 字段 | 示例 |
| --- | --- |
| 应用接入方式 | OIDC 统一登录 |
| 应用地址 | `https://gocdc.example.internal/` |
| 从工作台直接登录 | 启用 |
| 登录入口 | `https://gocdc.example.internal/auth/oidc/login` |
| 登录回调 | `https://gocdc.example.internal/auth/oidc/callback` |
| 应用授权 | 授予需要进入管理台的用户或用户组 |

后端使用 Passport 的 Issuer 做 Discovery，授权码采用 S256 PKCE，Token 兑换用 `client_secret_basic`，Scope 为 `openid profile`。每个环境登记独立 Client ID 和 Secret。正式环境通过 HTTPS 反向代理访问，`CDC_WEB_PUBLIC_ORIGIN` 填浏览器实际使用的 Origin，末尾不带斜线。登录跳转和 API 写操作都使用这个 Origin。HTTP 内网联调需要显式设置 `CDC_WEB_ALLOW_HTTP=1`。

已获 Passport 应用授权的用户默认只读。将允许运维的 Passport `sub`（稳定用户 ID）填入 `CDC_WEB_OPERATORS`，逗号分隔。用户可在登录后通过 `GET /api/session` 查看自己的 subject。应用会话从成功登录起最长有效 8 小时，Passport 的 ID Token 提前到期时以该时间为准。退出清理当前会话。

## 本机运行

在源码目录执行以下命令，worker 沿用现有的部署配置。多个 worker 各用唯一的 `CDC_TASK_ID`、`CDC_SERVER_ID`、控制端口及各自的位点和 spool 目录。

```bash
mkdir -p bin
go build -o bin/cdc-sync ./cmd/cdcsync
go build -o bin/cdc-web ./cmd/cdcweb
cp deploy/web-tasks.example.json deploy/web-tasks.json
```

编辑 `deploy/web-tasks.json`。ID、源目标和库表标签由管理员登记，实际同步范围由 worker 的 `CDC_SCHEMAS` 和 `CDC_TABLES` 生效。每条记录的 `control_url` 使用回环地址，`token_env` 引用后端环境变量，`report_path` 可选，填写对应任务的 cdc-recon JSON 文件。每条任务应使用自己的报告路径。可将从 dump 获取的初始位点填到 `snapshot` 用于展示。

通过系统服务或权限受限的环境文件注入 `CDC_WEB_OIDC_CLIENT_SECRET` 及 worker 的控制令牌。其余配置如下。

```bash
export CDC_WEB_TASKS_FILE="$PWD/deploy/web-tasks.json"
export CDC_WEB_PUBLIC_ORIGIN='https://gocdc.example.internal'
export CDC_WEB_OIDC_ISSUER='https://passport.example.internal'
export CDC_WEB_OIDC_CLIENT_ID='gocdc-client-id'
export CDC_WEB_OPERATORS='passport-user-sub'
./bin/cdc-web
```

默认监听 `127.0.0.1:9180`，外部入口由反向代理终止 TLS。直接在宿主机启动 worker 和 Web 时，两者共用宿主机回环网络。

## 先用 MySQL 导入全量，再接增量

可先用现有 MySQL 导出导入流程刷新指定表。下面是 MySQL 8.0.26+ 的 InnoDB 示例，导入空的预发测试库，预先建好同名库并确认目标表可创建。需要保留的已有预发数据应先核对后再另选刷新方式。

```bash
dump=$(mktemp "$PWD/app-db.XXXXXX")

mysqldump --login-path=prod-export --single-transaction --quick \
  --source-data=2 --set-gtid-purged=OFF --no-tablespaces \
  --skip-add-drop-table --skip-triggers --hex-blob \
  app_db t_user t_goods > "$dump"

rg -m1 '^-- CHANGE (REPLICATION SOURCE|MASTER) TO ' "$dump"

mysql --login-path=staging-import app_db < "$dump"
```

确认导出、导入两条命令均成功。导出期间避免对选定表执行 DDL，并在低峰执行。`--source-data=2` 需要相应权限，可能在开始时短暂拿全局读锁。已有快照需要接增量时，以该快照的实际位点为准，先检查源库日志仍保留。导入指定表的属主、约束依赖及 FLOAT 边界由两端抽样核对。  
[MySQL mysqldump 说明](https://dev.mysql.com/doc/refman/8.0/en/mysqldump.html)

首次启用新 worker 时，将导出文件中的文件和位置分别写入 `CDC_START_FILE`、`CDC_START_POS`，新任务使用独立状态目录并保持 `CDC_START_FORCE=0`。续传优先使用已落盘位点。临时只做全量刷新时，只执行导出导入。

预发自行审批改表的任务，设置 `CDC_SKIP_DDL=1`，保持 `CDC_STRICT_COLUMNS=1`。源端 DDL 仍然用于刷新结构缓存和推进位点，目标结构通过 CloudDM 管理。生产发布有新字段的 DML 前，先让目标结构兼容。改名、删列或不兼容的类型变更需要单独安排同步窗口。DML-only 模式不会重放 `TRUNCATE`。

## API 和测试

| API | 访问 |
| --- | --- |
| `GET /api/session` | 当前身份和角色 |
| `GET /api/tasks` | 登记的任务 |
| `GET /api/tasks/{id}/status` | worker 状态、本地持久位点、待发送事务和写入量 |
| `GET /api/tasks/{id}/report` | 已生成的对账摘要 |
| `POST /api/tasks/{id}/pause` | 运维权限，同源请求 |
| `POST /api/tasks/{id}/resume` | 运维权限，同源请求 |
| `POST /api/settings/local-password` | 本地恢复管理员在用户列表操作列修改自己的密码 |
| `DELETE /api/settings/accounts/{id}` | 管理员删除 Passport 用户授权；用户再次登录恢复为只读 |
| `DELETE /api/settings/dingtalk/{id}` | 管理员删除钉钉发送记录 |
| `POST /auth/logout` | 同源请求，注销当前会话 |

收到暂停请求后，等状态显示「已暂停」再开始目标端操作。该状态表示 worker 已经过事务边界并完成待处理批次的提交。页面的持久位点来自 worker 本地 `progress.json`，用来核对下一次续传位置。查看源端是否有积压时，同时核对夜莺和目标端 `_cdc_progress`。Web 只读取已生成的报告。创建任务、修改位点、清空和重新全量由运维处理。单列整数主键可以直接用 `cdc-recon`，联合主键表按业务 SQL 另行对账。

```bash
go test ./...
go test -race ./...
go build -o bin/cdc-sync ./cmd/cdcsync
go build -o bin/cdcctl ./cmd/cdcctl
go build -o bin/cdc-recon ./cmd/cdcrecon
bash test/regression/dml-only.sh
bash test/regression/run.sh
```

本地 Passport 协议测试使用临时签名和模拟 IdP，覆盖跳转、签名、Issuer、Audience、nonce、状态重放、会话退出和角色。应用登记并配置真实 Passport 后，还需要验证从门户工作台直接进入，以及普通用户授权与停用的实际表现。

## 管理台元数据存储

管理台任务、数据源、用户授权、OIDC 配置、钉钉通知和对比报告支持 SQLite 与 MySQL。Compose 默认使用 SQLite；对比明细存入 `LONGTEXT` 文档字段，任务执行日志、快照和 worker 位点缓存继续保留在状态目录，避免把大文件放进数据库。

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `CDC_STORAGE_DRIVER` | `sqlite` | 只支持 `sqlite`、`mysql` |
| `CDC_STORAGE_SQLITE_PATH` | `$CDC_RUNNER_STATE_DIR/gocdc.db` | SQLite 数据库路径，必须落在持久卷 |
| `CDC_STORAGE_MYSQL_DSN` | 无 | MySQL 模式必填，例如 `gocdc:password@tcp(192.168.0.20:3306)/gocdc?parseTime=true` |

切换到 MySQL 时设置：

```dotenv
CDC_STORAGE_DRIVER=mysql
CDC_STORAGE_MYSQL_DSN=gocdc:strong-password@tcp(192.168.0.20:3306)/gocdc?parseTime=true
```

数据库账号只需要建表和读写 `platform_documents`。首次启动会读取旧版 JSON 状态并写入 SQLite/MySQL；迁移成功后旧文件或目录改名成 `*.imported`。`.106` 已迁移 16 个任务、2 个数据源、3 组对比记录和 3 份对比明细。

## 192.168.0.106 试部署记录

> 2026-11-27 更新：本节记录的第一代部署（`gocdc-web-web-1`、`gocdc-web-worker-1`）已从 `.106` 删除，`/opt/gocdc-web`、`/var/lib/gocdc-web-worker`、`worker.env` 和两个 systemd 单元一并清理，`tasks.json` 改为 `[]`。该机现在只运行 `gocdc-platform` 管理台。以下保留作当时的部署与验收记录，其中的路径和容器名已不存在。

北京时间 2026-11-26，管理台和同步 worker 均由同一套 Docker Compose 运行。原 `gocdc-web.service` 和 `gocdc-web-test-worker.service` 均已停止并禁用。管理入口绑定 `192.168.0.106:19180`。两个容器使用宿主机网络，worker 控制接口继续监听 `127.0.0.1:19152`。

| 服务 | 容器 | CPU / 内存上限 | 重启策略 |
| --- | --- | --- | --- |
| 管理台 | `gocdc-web-web-1` | 0.5 核 / 192 MiB | `unless-stopped` |
| 同步 worker | `gocdc-web-worker-1` | 0.65 核 / 512 MiB | 手动启动 |

- 源库 `192.168.0.101:3306`，目标 `192.168.0.105:3306`，两端 Percona Server 8.0.36-28。
- 仅同步独立测试库 `gocdc_web_test.items`，目标元数据位于 `gocdc_web_test_meta`。源账号用于读取测试库和 binlog，目标账号写测试库及同步元数据。目标表结构由独立授权账号修改。
- 实测从一致性快照 `mysql-bin.000034:2020` 开始。校验了已提交的 INSERT、UPDATE、DELETE 与回滚、暂停和恢复、预发先加同名列、目标跳过 DDL 且位点前进、停机写入和重启续传。重启从 `mysql-bin.000034:4790` 接续。验收末次持久位点为 `mysql-bin.000034:5232`，独立 `cdc-recon` 核对两端 4 行一致。
- 容器迁移时，先停旧 worker，再复制位点和缓存目录。首次切换的位点校验脚本报错，旧进程从原位点恢复。修正脚本后，容器从 `mysql-bin.000034:5232` 接续并成功连接源库 binlog；控制接口显示运行中、待处理事务 0。容器内运行 `cdc-recon` 复核测试表，源端与目标端各 4 行，3 个校验分桶全部一致。
- 部署时已复核 Passport Issuer 为 `http://192.168.0.200:8088`，并支持 S256。按本次安排，管理台先以待接入状态启动。页面可访问，任务 API 返回 503，真实 Passport 客户端登记及登录验收待办。

| 内容 | 路径 |
| --- | --- |
| Docker Compose 文件 | `/opt/gocdc-web/compose/docker-compose.yaml` |
| 管理台配置和任务清单 | `/etc/gocdc-web/web.env`、`/etc/gocdc-web/tasks.json` |
| worker 配置和共享令牌文件 | `/etc/gocdc-web/worker.env`、`/etc/gocdc-web/shared.env` |
| 验收报告及末次行校验 | `/var/lib/gocdc-web-reports/web-101-105.json`、`/root/gocdc-web-acceptance/evidence/` |
| Docker worker 的持久位点及缓存 | 宿主机 `/var/lib/gocdc-web-worker/`，容器内 `/var/lib/gocdc-web-test-worker/` |

### Docker 部署与日常操作

将模板保存为上表中的 Compose 文件。镜像使用已安装的静态二进制和本机 CA 证书构建。沿用已有任务时，先停原 worker，再把完整状态目录复制到宿主机挂载路径，确认文件属主为 `65532:65532`、`progress.json` 内容与停机位点一致，并保留 `CDC_START_FORCE=0`。 [Docker Compose 模板](../deploy/docker-compose.web-standalone.yaml)

```bash
cd /opt/gocdc-web/compose
install -d -m 0755 web-image worker-image
install -m 0755 /opt/gocdc-web/bin/cdc-web web-image/cdc-web
install -m 0644 /etc/ssl/certs/ca-certificates.crt web-image/ca-certificates.crt
install -m 0755 /opt/gocdc-web/bin/cdc-sync /opt/gocdc-web/bin/cdc-recon worker-image/
install -m 0644 /etc/ssl/certs/ca-certificates.crt worker-image/ca-certificates.crt
install -m 0644 /usr/share/zoneinfo/Asia/Shanghai worker-image/Shanghai
docker compose config -q
docker compose up -d --build
docker compose ps
curl -fsS -o /dev/null -w '%{http_code}\n' http://192.168.0.106:19180/
```

首页预期返回 HTTP 200。等待 Passport 登记期间，`/api/session` 返回 HTTP 503。

`docker compose up -d worker` 手动启动测试 worker，`docker compose stop worker` 停止 worker。`docker compose exec -T worker /app/cdc-recon -version` 可确认容器内对账工具可用。测试对账按需运行，管理台读取已生成的报告。

### Passport 开通前使用本地超管

`.106` 的 Web 容器在 Passport 待接入时额外监听宿主机的 `127.0.0.1:19181`，本地账号为 `admin`，可查看任务、对账结果，并暂停和恢复同步。首次部署生成独立的随机密码，保存在宿主机的 `/root/.gocdc-web-bootstrap-password`，权限为 `0600`。容器配置中的 `CDC_WEB_BOOTSTRAP_SHA256` 保存密码摘要。

先把初始密码取到自己的密码管理器。

```bash
ssh root@192.168.0.106 'cat /root/.gocdc-web-bootstrap-password'
```

然后在本机建立隧道，保持终端运行。

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:19181:127.0.0.1:19181 root@192.168.0.106
```

浏览器打开 [本地超管登录](http://127.0.0.1:19181/)，用 `admin` 和初始密码登录。启用 Passport 并重建 Web 容器后，本地超管监听和会话会关闭。

### 为试部署启用 Passport 登录

在 Passport 管理页为 gocdc 新建独立 OIDC 应用，按试部署地址精确登记以下三项。私网 HTTP 需受现有 Passport 应用 URL 策略允许。正式部署使用 HTTPS 域名并更新 Passport 登记。

| 字段 | 试部署地址 |
| --- | --- |
| 应用地址 | `http://192.168.0.106:19180/` |
| 工作台直接登录地址 | `http://192.168.0.106:19180/auth/oidc/login` |
| 登录回调地址 | `http://192.168.0.106:19180/auth/oidc/callback` |

将以下内容写入 `.106` 的 `/etc/gocdc-web/oidc.env`，权限设为 `0600`。Compose 在基础配置之后读取此文件。按 `KEY=value` 写入原始值。

```dotenv
CDC_WEB_PENDING_OIDC=0
CDC_WEB_OIDC_CLIENT_ID=<gocdc client ID>
CDC_WEB_OIDC_CLIENT_SECRET=<gocdc client secret>
CDC_WEB_OPERATORS=<authorized Passport sub>
```

```bash
cd /opt/gocdc-web/compose
docker compose up -d --force-recreate web
docker compose ps web
curl -sS -o /dev/null -D - http://192.168.0.106:19180/auth/oidc/login
```

确认登录入口返回向 Passport 授权端点的跳转。使用已获应用授权的普通用户与运维用户各跑一遍，核对只读与暂停恢复权限。
