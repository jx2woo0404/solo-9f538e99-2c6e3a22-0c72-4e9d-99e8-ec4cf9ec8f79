# 本地服务发现目录（svcdir）

一个运行在 Flask + SQLite 上的小型服务发现目录：运维人员可以在网页上修改
「服务名 → 目标地址」的映射、创建命名备份、并从一个备份恢复。另有 `/resolve`
查询 API 供客户端使用。

## 启动

### Docker Compose（推荐）

```bash
docker compose up --build
```

- 网页：<http://localhost:8000/>
- API：`GET http://localhost:8000/resolve?name=orders-api`
- 健康检查：`GET /healthz`
- SQLite 数据与备份都位于命名卷 `svcdir-data` 的 `/data/directory.sqlite3`
  （备份是同一数据库里的版本快照，所以备份与恢复天然原子）。

### 本地运行

```bash
python3 -m pip install -r requirements.txt
SVCDIR_DB=./data/directory.sqlite3 python3 -m svcdir   # 开发用内置服务器
# 或： gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 svcdir.__main__:app
```

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `SVCDIR_DB` | `data/directory.sqlite3` | SQLite 文件路径 |
| `SVCDIR_RESTORE_LEASE_SECONDS` | `30` | 恢复租约时长（进程异常死亡后的兜底回收上限） |
| `SVCDIR_PROBE_INTERVAL` | `1` | 存储身份探测的缓存秒数；故障恢复最迟在该间隔后被感知 |
| `PORT` | `8000` | 仅用于 `python -m svcdir` |

## 页面与 API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 网页：目录、修改表单、备份列表、恢复按钮 |
| GET | `/resolve?name=<服务名>` | 返回单个服务的地址 |
| GET | `/resolve` | 返回整个当前目录 |
| GET | `/api/state` | 当前版本、完整目录、恢复状态、备份列表 |
| GET | `/api/backups` | 备份列表 |
| POST | `/api/services` | `{"service": ..., "address": ..., "note": ...}` 新增/修改 |
| DELETE | `/api/services/<名>` | 删除 |
| POST | `/api/backups` | `{"name": ...}` 创建命名备份 |
| GET | `/api/backups/<名>/validate` | 校验备份（不修改目录） |
| POST | `/api/backups/<名>/restore` | 从备份恢复 |

浏览器表单走 `POST /services`、`/backups`、`/backups/<名>/restore`，
成功后 303 跳回页面并显示结果或错误。

查询响应示例：

```json
{"ok": true, "version": 6, "restore_in_progress": false,
 "name": "orders-api", "address": "10.0.0.12:8080"}
```

## 一致性与恢复语义

实现要点（对应需求逐条）：

- **备份是同一提交点的完整目录。** 目录从不原地修改：每次修改都写入一个
  *完整的新版本*（先复制当前版本的全部行，再改一行），最后一条
  `UPDATE meta SET value=<新版本>` 才是发布。备份行只固定「版本号」，因此
  创建备份期间持续写入不会让备份变成半个目录。
- **恢复前校验。** 恢复分为三步：①在一个写事务里登记「恢复中」租约；②只读
  事务里校验备份（条目数、每行服务名/地址合法性、重复服务名、SHA-256 摘要与
  备份记录比对）；③一个原子写事务创建完整的新版本并切换 `current_version`。
  校验失败 → 直接返回 422，目录一个字节都不动。
- **恢复期间查询仍返回当前完整目录。** `current_version` 只在最后一步切换，
  查询永远读它；整个查询在读事务快照里完成，因此不会读到混排的数据。
- **新修改明确拒绝，已受理的修改先结算。** 登记恢复意图需要写锁，所有已受理
  的修改必然先提交完成；之后到达的修改看到有效租约，返回 `409
  restore_in_progress`（网页也会明确提示）。
- **恢复后新查询只见备份地址；先前受理的查询不混用两版。** 切换后新查询用新
  版本；一个在切换前开始的查询持有自己的读快照（`store.read_view()`），
  即使内部重复读取也仍是同一版本。
- **切换中断后重启只呈现原版或完整备份版。** 新版本与版本号切换在同一事务内
  提交；崩在提交前 → 仍是原版，崩在提交后 → 是完整备份版，旧版本的行永不删除。
  恢复者用租约 + 操作系统文件锁（`<db>.restore.lock`）标记存活：进程死亡时
  内核释放锁，重启后立即回收被遗弃的「恢复中」标记，不必等租约到期。
- **并发恢复。** 文件锁 + 数据库内的 `restore_state` 双重互斥，第二个恢复请求
  得到 409。

## 数据卷身份与故障语义

服务在数据卷上同时维护两样东西，避免「移走库后补建空库」「放进别的实例的库被
误读误写」：

- **SQLite 目录库**：`$SVCDIR_DB`（默认 `/data/directory.sqlite3`），其 `meta`
  表内保存本实例的 `instance_id`。
- **实例身份标记文件**：与数据库同目录的 `directory.sqlite3.marker.json`，记录
  `instance_id`、状态（`initializing` / `ready`）与 schema 版本，采用
  「写临时文件 + `os.replace` 原子替换 + 目录 `fsync`」发布。

每次请求前都通过**只读连接**（SQLite URI `mode=ro`/`mode=rw`，从不使用隐式建库
的默认模式）做一次身份探测，结果短时缓存。故障按原因区分，均返回 **HTTP 503**：

| 原因码 | 触发条件 |
| --- | --- |
| `database_missing` | 标记在位但数据库文件（或挂载点）缺失/被移走 |
| `database_identity_mismatch` | 路径上的库属于另一个 svcdir 实例（`instance_id` 不一致） |
| `database_unreadable` | 文件不是有效的 svcdir SQLite 库、缺少身份信息或已损坏 |
| `schema_incompatible` | 库的 schema 版本与本镜像不兼容 |
| `marker_unreadable` | 标记文件损坏、格式或状态无法识别 |
| `database_io_error` | 数据卷 I/O 错误 |

故障期间的行为（对应需求逐条）：

- **`/healthz` 与所有目录 API（`/resolve`、`/api/...`）返回 503**，JSON 体内带
  具体原因码与中文说明；Docker 健康检查因此把容器标记为 `unhealthy`，不会再谎报
  健康。
- **首页 `GET /` 照常打开（200）**，进入只读降级模式：顶部展示故障原因，改址、
  删除、创建备份、恢复四类表单全部 `disabled`/`inert` 停用。
- **请求和重启都不会补建空库，也不会接纳错库。** 只读探测本身不创建任何文件；
  全代码库只有显式初始化路径使用一次 `mode=rwc` 建库。
- **放回原文件即自愈，无需重启。** 探测按 `SVCDIR_PROBE_INTERVAL` 周期重试，
  原库归位后下一次请求恢复正常，可继续改址、查询并恢复原有的命名备份。
- **全新数据卷仍自动建库。** 无标记且无库的卷被判定为首次使用，先原子发布
  `initializing` 标记，再建库、自检、翻转为 `ready`。
- **升级保留旧数据。** 有库无标记的卷视为旧版本镜像所建：校验 schema 后补齐
  `instance_id` 与标记，目录数据与备份一行不动。
- **初始化中断可在同一数据卷重试。** 进程在 `initializing` 阶段崩溃后，重启会
  识别中断标记：若库已完整则补翻 `ready`，否则清理半成品文件后在原卷重建。

## 测试

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m pytest -q
```

关键交错场景覆盖在 `tests/test_svcdir.py`：

- `test_writes_rejected_while_restore_in_progress_and_settled_before`
- `test_query_accepted_before_switch_keeps_one_version`
- `test_concurrent_writers_during_restore_never_mix`
- `test_cross_process_readers_and_writer_during_restore`（独立进程 + WAL 快照）
- `test_corrupt_backup_is_rejected_and_directory_unchanged`
- `test_backup_with_missing_rows_is_rejected`
- `test_interrupted_switch_presents_original_or_complete_backup`
- `test_killed_restorer_leaves_original_and_restart_can_retry`（SIGKILL 恢复进程）
- `test_expired_restore_lease_is_reclaimed_after_restart`
- `test_dead_restorer_is_reclaimed_immediately_on_restart`
- `test_restore_can_run_after_prior_abandoned_marker`
- `test_live_restore_lease_survives_sibling_process_initialization`
- `test_backup_row_pins_one_version_during_continuous_writes`
- `test_http_rejects_writes_and_serves_reads_during_restore`
- `test_api_flow` / `test_html_page_and_forms` / `test_html_escapes_hostile_names`
- `test_api_validation_errors_are_json` / `test_edge_case_inputs_are_rejected_cleanly`

数据卷身份与故障场景覆盖在 `tests/test_storage_identity.py`：

- 缺库（运行时移走 / 重启后仍缺）→ 503 且绝不补建空库
- 同格式的他实例库、非 SQLite 文件、无身份库 → 503 拒绝读写
- 原库归位后不重启自愈，改址、查询、命名备份恢复全部恢复
- 新卷自动建库；旧卷（有库无标记）升级保留全部数据
- `initializing` 中断后的三种形态：无库、半成品文件、库已完成仅标记未翻转
- 标记损坏/未知状态、挂载点缺失、探测缓存与失败重试语义

## 布局

```
svcdir/errors.py     错误类型 → HTTP 状态码
svcdir/store.py      目录版本、命名备份、校验、恢复（核心逻辑）
svcdir/web.py        Flask 路由：网页 + API
svcdir/templates/    页面模板
tests/test_svcdir.py 自测（含并发交错）
Dockerfile / docker-compose.yml
```

## 已知限制与未完成项

- **本环境没有 Docker 守护进程。** Dockerfile 与 compose 文件只做了 YAML/结构
  静态检查；应用本身已用 `python -m svcdir` 与 gunicorn 在真实 HTTP 上跑通，
  缺库/错库/恢复的完整序列也通过真实 gunicorn 进程端到端验证。
- 单容器部署，恢复互斥依赖同一文件系统上的 `flock`；若把数据目录放到不支持
  `flock` 的网络文件系统，会退化为「租约到期才算失效」。标记文件的原子替换依赖
  `os.replace`，同样要求数据卷支持 POSIX 原子 rename。
- 备份保存在同一 SQLite 数据库中，可防止误改目录，但不能防磁盘/文件损坏；
  需要异地容灾应另行导出备份文件。
- 未做用户认证与 HTTPS——按需求这是本地运维工具，请只在内网使用。
- 恢复的「已受理查询」保证依赖单个查询请求只在一个读事务里读完（当前实现如此）；
  没有为客户端提供跨多个独立 HTTP 请求的版本固定参数。
