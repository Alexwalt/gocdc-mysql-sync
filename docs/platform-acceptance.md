---
type: Note
---

# gocdc 管理台改版验收

## 部署

管理台在 `.106` 上分为 `gocdc-platform-frontend-1` 和 `gocdc-platform-backend-1`。已有测试 worker 继续由原 Compose 项目管理，使用持久位点。新版管理台也能查看和暂停、恢复该任务。

内网管理入口仍为 `http://192.168.0.106:19180/`。本地超管仍使用 SSH 隧道访问 `http://127.0.0.1:19181/`。切换后重新登录即可。

| 内容 | 位置 |
| --- | --- |
| Compose | `/opt/gocdc-platform/docker-compose.yaml` |
| 容器构建输入 | `/opt/gocdc-platform/platform-image/` |
| 后端设置 | `/etc/gocdc-web/platform.env` |
| 数据源、任务、位点及 OIDC 配置 | `/var/lib/gocdc-platform/` |
| 回放测试证据 | `/root/gocdc-platform-test/acceptance.py`、`/root/gocdc-platform-test/acceptance.log` |

连接白名单由 `CDC_RUNNER_NETWORKS`、`CDC_RUNNER_HOSTS` 和 `CDC_RUNNER_ALLOWED_SCHEMAS` 控制。RDS 域名单独登记为精确域名，TLS 连接要求容器信任服务端证书。使用 `CDC_RUNNER_SNAPSHOT_MAX_GIB` 配置单任务快照文件上限，节点默认 8 GiB，调整时同时确认挂载盘可用空间。数据源和 OIDC Secret 保存在后端状态目录，权限仅限 root 和容器 UID。迁移或备份时按凭据文件处理。

## 操作

1. 建立 SSH 隧道，在浏览器打开本地回环入口。使用已有本地超管登录。Passport 配置完成后，可以通过内网入口登录。生产环境在前端接入 HTTPS。
2. 打开「数据源」，添加两个 MySQL 数据源并测试连接。手工验收可以选择现成的「验收 src → 验收 dst」，选库 `gocdc_platform_trial`、表 `browser_sample`。源表已有 2 行，目标库尚无同名表。两个测试容器只是联调用的独立 MySQL 实例，业务数据源需另外登记。
3. 打开「复制任务 → 新建复制任务」，选源端、目标端以及同名库中的指定表，选择仅全量、仅增量或全量后接增量。仅增量填写与目标数据对应的历史快照位点。确认预检后创建。
4. 配置全量读取和导入的逻辑 MiB/s、增量目标写入并发。全量使用单个快照读取会话，管理节点一次运行一个管理任务。界面显示快照进度和逻辑吞吐。RDS 没有云监控数据时，物理 I/O 显示「未接入」，任务仍可运行。
5. 调度支持手动、指定时间、每天、按周和固定间隔。计划使用北京时间。循环增量按运行窗口停止，下一次从原位点续跑。定时全量重复刷新要求显式选择原子覆盖。覆盖模式独立检查两端外键和触发器，读取 `INNODB_FOREIGN` 需要 `PROCESS` 权限，目标账户需要暂存库、导入和原子换表权限。当前自动覆盖范围为无外键、无触发器的独立 InnoDB 表。任务保留脱机失败后检查暂存库的路径。
6. 结构不兼容时任务进入「待结构审批」。页面展示两端建表定义、待审批 Binlog SQL 和计划执行的目标 SQL。自动处理目前限定于可校验的末尾追加可空字段。复杂 DDL 需要通过 CloudDM 应用后重新对比。管理员确认后先核对结构，再在原位点继续。预发目标侧兼容的独有可空列可以保留。
7. 「数据库对比」在后台独立执行。列表直接显示核对结论、一致或失败的表数，以及问题表和原因。点开默认聚焦问题对象，可以查看两端定义、差异主键和导出 JSON。单列整数主键支持指定分桶宽度和分桶读取间隔。其他表显示整表校验结果。对比先在静止区间进行，两端正在写入时会产生时点差异。
8. 在「登录与权限 → Passport 配置」填写 Issuer、Client ID 和 Secret，测试 Discovery 后应用。通过 Passport 验证的用户首次登录后自动进入「用户授权」，默认只读。管理员可逐人调整或删除授权，现有会话下次请求即使用新权限；删除授权的用户再次登录会恢复为只读。本地超管在用户列表操作列直接修改密码。升级前登记的角色会按 Issuer、Client ID 和用户标识迁入授权列表。
9. 在任务详情打开「编辑限速」。全量读取和导入限速保存后，在下一批传输数据时生效。增量目标写入并发随下次启动生效。停止和启动增量会沿用持久位点。已归档任务的设置固定。
10. 在「钉钉通知」登记群机器人 Webhook 和加签密钥，可先发送一条测试消息。启用后可选择对比和复制通知。对比通知包含结论、问题表和报告入口。复制通知覆盖全量完成、复制失败和增量窗口结束。发送状态可在平台查看。 [钉钉自定义机器人接入](https://open.dingtalk.com/document/robots/custom-robot-access)

## 验收记录

2026-11-26 在 .106 的隔离 Percona 容器运行以下 SQL 场景，业务库与原 101 → 105 任务保持独立。

| 场景 | 操作与验收 |
| --- | --- |
| 数据源 | 两端通过 Web API 测试、登记，源端目录返回 `gocdc_platform_trial.items` 和 `inc`。列表未返回密码。 |
| 全量接增量 | 源端 `INSERT INTO gocdc_platform_trial.items VALUES (1,10)`。全量导入后执行 `UPDATE gocdc_platform_trial.items SET qty=11 WHERE id=1`，确认目标变为 11。 |
| 结构审批 | 源端 `ALTER TABLE gocdc_platform_trial.items ADD COLUMN reviewed INT NULL`，再将该列更新为 42。审批前确认目标没有该列。过期审批键返回 409。有效审批后目标新增列，值追到 42。 |
| 结构和数据对比 | 两端结构、数据一致时返回一致。目标单独执行 `UPDATE gocdc_platform_trial.items SET qty=999 WHERE id=1` 后，数据对比标记主键 1 的值不同。 |
| 仅增量 | 读取 `SHOW MASTER STATUS`，登记该位点后在源端将 `inc.qty` 改为 37，启动任务并检查目标值。 |
| 定时全量 | 选择指定时间，全量将 `gocdc_platform_once.orders` 的主键 9 导入目标。 |
| 原子刷新 | 显式选中覆盖，将源端 orders 主键改为 17 后刷新，目标只剩 17。再次刷新后目标只剩 19。 |
| 权限与 OIDC | 通过本地超管进入管理台。模拟 Passport Discovery 验证通过，真实 Passport 客户端待登记和验收。 |
| 重启续传 | 后端容器重启前记录增量位点和对比报告 ID，重启后任务位点和报告一致。重新启动任务，从原位点补到重启前新增的变更。 |
| 页面 | 浏览器验证登录、任务列表、向导加载真实库表，并检查 390 像素宽度下的弹窗和页面布局。 |

本次操作页升级验证了 Passport 模拟登录后的默认角色和会话内授权变更、现有报告的差异摘要，以及全量限速在执行阶段切换后仍保留。部署后对隔离验收任务实验保存并恢复原限速。钉钉 Markdown、签名和发送记录通过模拟接收端验证。实际群未配置，自动通知初始关闭。

真实 RDS、生产级数据规模、批量 DDL 与外键全套压力回归需要后续单独验收。连接器入口在 `cmd/cdcweb/connectors.go`，MySQL → Elasticsearch 需实现目标写入和索引映射。

[开发大纲](../../../11-云效cicd/gocdc-同步管理台开发大纲.md) · [Docker Compose](../deploy/docker-compose.platform.yaml)

## 元数据存储与清理

管理台元数据默认写入 SQLite，路径固定在 `/var/lib/gocdc-platform/gocdc.db`；需要集中备份或多实例共享时，在 `/etc/gocdc-web/platform.env` 设置 `CDC_STORAGE_DRIVER=mysql` 和 `CDC_STORAGE_MYSQL_DSN` 后重建后端容器。切换存储不会自动复制新旧两侧数据，应先导出/导入或在空环境切换。任务、数据源、对比记录和明细、钉钉通知、Passport 用户授权和本地密码都落在同一套文档存储；执行日志、快照、worker 位点和对比原始文件继续在状态目录。页面支持删除未执行的终止态任务、数据源、对比记录、通知记录和 Passport 授权，删除前会确认。运行中、启动中、停止中和等待审批的任务必须先停止或完成审批；旧版 `tasks.json` 登记的外部 worker 任务仍由登记文件管理。
