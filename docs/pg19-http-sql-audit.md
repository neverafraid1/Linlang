# PG19 HTTP 接口与 SQL 核对

2026-12-30，以本地 `36ce547` 加本轮工作区变更为准。核对范围包括路由、鉴权、业务查询、写入事务和由请求启动的工作。使用独立 PostgreSQL 19.0 和合成媒体。手机预览库只用于核对查询计划和先前的只读场景验证，未在其上重放写入、跑集成测试或测 debug 耗时。

> 本文与两张原始清单保留首次审计的证据。后续更新见[接口 SQL 复核](pg19-http-sql-recheck.md)、[存储与缓存改造复核](pg19-storage-cache-review.md)和[业务 SQL 与写放大复核](pg19-business-sql-review.md)。

v0.1.2 后的定向复核在[逐接口清单](pg19-http-sql-coverage.tsv)补录了 `GET /Linlang/System/Health`，并更新了 `POST /Linlang/Users`。隔离 PG19 分别采集 5 次体检和 12 次建号请求，单次最多 3 条和 6 条 SQL，没有重复语句。双端并发测试中，已生成的 HLS 分片分别返回 200 和 403，两次均未发出 SQL。现有 377 条路径、473 个操作。下文统计保留首次审计口径。

## 覆盖和证据

- [逐接口清单](pg19-http-sql-coverage.tsv)按方法和规范路径列出 **472 个操作**，对应 [376 条规范路径](../crates/emby-api/src/middleware/registered_api_routes.txt)、35 个路由模块、366 个不同的入口函数。GET 226、显式 HEAD 29、POST 177、DELETE 36、PUT 2、ANY 2。共享处理函数的别名和方法分别核对。
- 完整套件产生 3,678 个可归属请求，追加改名成功与冲突用例复跑 9 个请求。**430 个操作**至少收到一次 101、2xx 或 3xx。**42 个操作**只有拒绝或错误响应，具体原因逐行列在 `error_only`。另有两次不支持的方法返回 401，一次未匹配路由返回 404，未计入上述请求。
- **358 个操作**实际观察到 SQL，88 个操作有可归属的工作任务。请求内观察到 706 种语句，任务中 356 种，二者重叠 104 种，合计 **958 种**。全部与 PG 日志匹配。954 种取得执行计划，涉及 45 张业务表。余下为 `COMMIT`、`ROLLBACK`、`RELEASE SAVEPOINT` 和播放热力图游标的 `FETCH FORWARD`。游标查询的计划见对应 `DECLARE`。
- 对测试中涉及 11 张大表且可安全单独规划的 **455 条只读语句**，另用预览库统计信息执行 `EXPLAIN (GENERIC_PLAN, FORMAT JSON)`。其中 [44 条可能出现大表顺序扫描](pg19-http-sql-scans.tsv)。没有在预览库运行 `EXPLAIN ANALYZE` 重放这些语句。另有 [42 份专项实际计划及断言](pg19-query-plans.md)，覆盖正常返回、无匹配及字段裁剪。
- [路由装配](../crates/emby-api/src/router.rs)中的 `GET /` 永久重定向到 `/web/`，可选的 `/web` 静态服务从文件系统读取，二者无业务 SQL。四个显式 Web API 在清单内。`/emby`、`/mediabrowser`、大小写和尾斜杠按服务规则归一。同一 GET 隐式处理的 HEAD 归入该 GET，显式 HEAD 独立。`ANY` 是方法共用入口，不能据此推断每个 HTTP 动词都试过。

### 清单读法

| 字段 | 含义 |
| --- | --- |
| `gate` | `auth` 434 个操作经过通用认证，`public` 18 个允许匿名进入，`image` 20 个图片操作可在无令牌时按图片规则处理。处理函数还可能检查管理员、用户归属、库或内容权限。 |
| `kind` | 按业务职责分为 `N` 无业务 SQL 109、`R` 读 174、`W` 写 142、`C` 条件写 31、`J` 任务 16。鉴权和会话访问独立于业务分类。图片缺失后清理引用、词典首次提供 ID、播放源补探测等可在读取流程中写入。 |
| `review`、`statuses` | 核对的取数或变更范围，以及每个 HTTP 状态码的观察次数。成功返回也可能由缓存、空结果、重定向或任务受理产生。 |
| `direct_sql`、`job_sql` | 对 SQL 文本去首尾空白后计算 SHA-256。表中用本轮无冲突的前 10 位定位 SQL。两个字段均为操作涉及的指纹集合，包含共享鉴权。`-` 表示本轮未观察到该类调用。 |
| `peak`、`repeated` | 单次请求及归属任务的最高语句数、同一指纹单次请求内最高重复次数。不同指纹的峰值可能来自不同请求。参数值未记录，需结合调用位置判断是否重复处理同一对象。 |
| `tx` | SQLx 实际发出的可观察事务控制语句。事务启动、隐式回滚和连接回收不一定产生相同的追踪事件。核查事务范围仍需看调用源。 |

本次本地证据在工作区的 `.compare-run/` 下。`pg19-http-operations.jsonl` 记录入口源码、候选仓储函数、状态及完整指纹。`pg19-http-sql.jsonl` 按 `ref` 提供参数化 SQL、`plan`、`preview_generic`、索引和顺序扫描计数。`pg19-query-plans.jsonl` 是合成数据的专项 SQL 和计划。`pg19-debug-plan-review.md` 保留较早的 66 个只读场景核对结果。SQL 和计划文件留在本机，未加入版本控制。

例如下列命令可查看按剧集外部编号找单集的 SQL 和两份计划。

```bash
python3 - <<'PY'
import json
from pathlib import Path
rows = Path('.compare-run/pg19-http-sql.jsonl').open()
row = next(r for r in map(json.loads, rows) if r['ref'] == '03c2afa7f1')
print(row['sql'])
for key in ('plan', 'preview_generic'):
    print(key, json.dumps(row[key], ensure_ascii=False, indent=2))
PY
```

## 从请求到数据库

| 场景 | 核对结果与修复 |
| --- | --- |
| 登录、常规鉴权和播放权限 | [会话](../crates/emby-db/src/repo/sessions.rs)和[用户](../crates/emby-db/src/repo/users.rs)按令牌、会话与用户 ID 读取必要字段。权限判断无需密码散列、完整人物资料或播放器技术字段。删除账号复用已锁定记录的用户名。组合更新用成功与重名冲突两个用例验证提交和回滚。 |
| 首页、剧季和单集 | [分页](../crates/emby-db/src/repo/items/query/pagination.rs)先筛 ID，再补当前页的展示字段。跨库最新剧集先按直接父级算单集最新日期，再合并到剧。单库、指定季和单剧重置沿实际父级查后代。回归数据每季集数不同，页面大小不限制一部剧能有多少集。 |
| 版本、详情和封面 | 列表按字段请求和协议默认值投影。关闭图片时不查图片标签。播放校验、播放源详情、相邻版本和补探测后的重读各自只取所需数据。封面候选只投影目标 ID 与是否有图。清理外挂字幕要跨库检查文件引用，不能只查当前条目。 |
| 人物与署名 | 人物身份、作品署名、按名称展示的分类词典分别处理。[人物筛选](../crates/emby-db/src/repo/people/items.rs)下推数据库，分页后再按需要补资料。指定人物 ID 时检索该身份的署名。人物列表判定是否有可见的作品署名，不能仅凭人物表主键推断。按名归并的兼容词典不用于修正人物身份。 |
| 导入、同步和历史 | [外部编号匹配](../crates/emby-db/src/repo/items/lookup.rs)在边界统一可信编号的大小写，避免对索引列套 `LOWER`。先找目标剧，再沿剧和季收集直接子项，保留无季直挂的单集。[写入前复查](../crates/emby-db/src/repo/user_data_key.rs)使用相同父级语义。观看记录导出从用户已看集合出发，导入和指定版本同步保留各自范围。 |
| 统计、删除与批处理 | 播放报告按目标 ID 补取需要的名称和标签。热力图使用游标。历史清理按时间和 ID 排序分批删除，`f5d7587a5f` 在 16,385 行样本删除 10,000 行时有顺序扫描，属于大比例清理。删除库路径分批处理版本、空季和空剧，保留父子依赖顺序。 |

### 核对重复访问和事务

- 260 条导入记录包含 259 个不同的内容键。此前在循环内逐个查键、分配身份、发布别名。现在[批量查已有键，按类型分配新 ID](../crates/emby-db/src/repo/user_data_key/identity.rs)，按稳定顺序对目标范围去重加锁。`test_emby_migration_cross_chunk_same_udk_preserves_max_play_count` 对应导入请求从 2 条直接加 1,057 条任务语句变为 2 加 29，跨批最大播放次数保持正确。完整导入另含媒体创建、图片、进度、结算等不同工作，其他场景最高观察到 310 条，不能把 31 当作通用上限。
- 导入按阶段更新任务进度，电影、剧集、季和单集各有持久化操作。封面生成逐目标确认设置，远端同步提交前确认绑定仍有效，探测前后复查媒体源。审查重复指纹时结合对象和阶段，保留保护变更所有权及取消语义的查询。
- 125 个操作观察到事务控制。按主键读取、分页和只读鉴权没有为了追踪增加事务。需要协调的内容键与别名、账号改名与配置、任务状态和删除依赖继续在各自原子范围内提交。没有用 SQL 客户端超时、关掉顺序扫描或等待固定时长影响计划。

### 异步边界

[测试追踪层](../tests/common/http_sql.rs)按 Axum `MatchedPath`、HTTP 方法和请求标识记录 SQLx 查询指纹。`test-support` 下 [spawn_job](../crates/emby-app/src/runtime/mod.rs) 将标识传给有明确发起请求的任务。正式运行仍用 Tokio 原生派生任务。响应返回后的工作凭同一标识归属，不靠时间相邻推测。

- [Emby 导入](../crates/emby-app/src/emby_migration/mod.rs)追到启动、分页管线、人物和用户同步及任务进度。对启动与取消[计划任务](../crates/emby-app/src/tasks/service.rs)追到领取、取消和状态写入。独立[监督器](../crates/emby-app/src/tasks/supervisor.rs)执行、重试和结算另看任务代码与 PG19 任务测试。
- [媒体库变更](../crates/emby-app/src/library_admin/folders.rs)经队列进入[索引扫描](../crates/emby-app/src/indexing/mod.rs)，再触发元数据、删除或图片处理。播放消息进入[报告跟踪器](../crates/emby-app/src/playback_reporting/tracker.rs)后可能延迟写历史。长期消费者、周期任务、独立 Webhook、WebSocket 升级后的帧和响应体流式处理没有一律归给发起请求。
- 入口至首个仓储调用另用测试二进制的函数和调用关系交叉核对。跨分支的静态候选可能多于实际执行，回调、动态派发以及经消息总线交接的代码也可能不在候选中。候选函数供定位，执行证据以指纹和计划为准。

## 计划怎么判断

**实际执行。** 隔离库按指纹关联同一轮 PG 日志，保留根节点共享命中块加读取块最高的一份计划。`plan_count` 含同一测试进程建样本或其他任务执行的同形 SQL，不能当成某接口的次数。`relations`、`indexes` 和 `seq_scan_rows` 汇总该指纹的全部已执行分支。后者是各关系单节点每轮返回行与过滤行之和乘循环次数的最大值，可能包含重复访问和平均行数的舍入。共享块计数也包含重复命中。

**实际目录规模下的规划。** 11 张表按预览库的统计规模选择，最小的远端剧历约 1.3 万行，其余业务表当时均不足千行。仅选择已观察到这些表的只读 `SELECT` 或 `WITH`，排除锁、写入、会话控制和多语句。18 条权限查询在单独规划时显式补回绑定参数的整数、文本数组和布尔类型。通用计划没有实参数值或实际执行行数。另对部分场景代入具体页宽和可见库规划。

| 场景 | 证据及保留边界 |
| --- | --- |
| 导入匹配 | `2301e8db56` 直接用 `media_entity_provider_ids_lookup_idx`。`03c2afa7f1` 和 `43f022c276` 还使用 `media_entities_tv_idx`。旧计划先碰约 4.2 万个同类型候选，新计划估算每个父级约 23 个候选。专项夹具额外加入 1 万部剧，实际结果和索引都检查。 |
| 人物首屏 | `1674f2fa18` 和 `ed8cbdd067` 对应的无总数页，代入 50 条、偏移 0 时走人物排序和署名索引。精确人数、收藏排序、同名归并仍可能读完整个可见范围。人物身份与作品署名存在性承担不同职责。 |
| 首页 | 较早的预览目录只读比对中，跨库混合首页最新 20 项主 SQL 从 19,654 次共享块访问下降到 1,718 次。151,131 个单集的日期索引仍读一轮。已看电影和剧集从 63,556 次降到 9,999 次。66 个场景正反序返回的字段值、顺序和总数一致。这批数据仅代表当时的首页和目录场景。 |
| 虚拟库和汇总 | 版本制式筛选、精准总数、全局排序、完整词典、跨剧缺集与远端同步在部分参数下仍需读大范围数据。详见逐条扫描清单。未据此增加一组低选择性的索引或改变总数语义。 |
| 外挂字幕 | `91af2e187a` 的引用检查在尚未应用 [003](../migrations/pg19/003_stream_path_references.sql) 的预览库可扫描版本表。隔离库应用后，缺失路径的实际与通用计划均走 `media_versions_stream_paths_idx`。另测真实引用、仅有 Path 的记录、嵌套数组和缺失路径。 |
| 小表 | 通用规划中的合集、成员、播放列表项、分类、用户状态、用户图片、外部榜单及刮削队列均核对过规模。合成用例中同步查询对约 124 条外部编号反复顺扫的节点，换到大目录后按实体键查询。小表结论需随数据增长复核。 |

[002](../migrations/pg19/002_catalog_query_indexes.sql) 替换四个索引、新增三个，[003](../migrations/pg19/003_stream_path_references.sql) 仅索引含路径的媒体流。独立空库及重复执行测试检查八个索引定义、有效性和对象 ID。预览库尚未应用 `003`，本次没有将全部工作区改动部署到手机测试实例。

## 未触发的分支

部分接口按兼容契约固定返回 4xx 或 5xx。其余仅到达拒绝或缺资源分支的操作包括远程图像发布、字幕下载、真实直播或转码输出、附件、日志读取、备份上传与恢复、关机和重启。未为取得成功状态触发真实外部副作用。已成功的操作也未穷举所有参数、权限、媒体格式、缓存状态和并发组合。

## 本轮验证结果

| 检查 | 结果 |
| --- | --- |
| 工作区格式、严格 Clippy、架构和运行时守卫 | 通过，两项守卫均为 0 违规 |
| 工作区非集成默认测试 | 1,660 项通过，99 项按默认标记跳过 |
| 另跑的 PG19 测试 | 数据库 21、任务 49、服务端 24，以上 94 项均通过 |
| 集成套件 | 455 项通过。另单独提取了 5 个测试的 42 份专项计划 |
| Python 工具 | 主目录 187 项、性能工具 6 项通过 |

剩余 5 个默认跳过项是 1 个独立备份恢复测试、3 个 Redis 测试和 1 个在线 CloudDrive2 探测，未计入通过数。隔离测试结束后已删除七个临时库和本轮专用 PG19 容器。

## 目录业务复核

上述 HTTP 指纹、通用计划和 TSV 记录全量审计时的快照。后续目录复核改动了列表 SQL，未重新采集整套 HTTP 指纹。当前混排语句和两种名称排序的实测行数见[专项计划回归](pg19-query-plans.md#混合分页的边界)。

- 查询参数先归一化类型并与 `MediaTypes` 求交。纯人物、混排和按 ID 查人物共用同一套筛选条件。
- PostgreSQL 负责选代表版本、跨类型排序、分页和计数。应用层按类型批量补充页内资料，再按 SQL 返回的位置组装响应。
- 投影决定可见字段及其依赖。单独请求帧率只取流信息。电影搜索跳过剧集默认需要的外部编号。关闭图片时类型列表跳过标签查询，关闭用户数据时不会生成默认未看状态。季列表不读取将被清空的署名，搜索只为缺少且需要返回时长的目录计算单集平均值。

复核后重新运行工作区默认测试，1,663 项通过，99 项按默认标记跳过。隔离 PG19 的 455 项集成测试全部通过，44 份专项 SQL 与实际计划另存于本机 `.compare-run/pg19-browse-plans.jsonl`，保留上次全量审计的原始证据。格式、严格 Clippy、两项工程守卫和 187 + 6 项 Python 测试均通过。临时数据库及容器已删除。

## 在一次性 PG19 中复核

[专项计划回归](pg19-query-plans.md)可单独运行。全量追踪需独占的 PG19 实例和可创建测试子库的专用角色。仅在隔离实例启用以下配置，重启该实例生效。合成测试的原始日志仍可能带常量和文件名，须使用私有目录，使用后清理。

```ini
shared_preload_libraries = 'pg_stat_statements,auto_explain'
logging_collector = on
log_destination = 'jsonlog'
auto_explain.log_min_duration = 0
auto_explain.log_analyze = on
auto_explain.log_buffers = on
auto_explain.log_timing = off
auto_explain.log_format = 'json'
auto_explain.log_parameter_max_length = 0
log_statement = 'all'
log_parameter_max_length = 0
log_parameter_max_length_on_error = 0
```

先将 `PG19_TEST_SERVER` 设置为仅包含协议、认证、主机和端口的隔离实例 URL。以下 Bash 在成功创建专属库之后登记删除，退出时清理。

```bash
(
  set -euo pipefail
  umask 077
  : "${PG19_TEST_SERVER:?point to the isolated PG19 server}"
  db="linlang_http_$$_test"
  createdb --maintenance-db="$PG19_TEST_SERVER/postgres" "$db"
  trap 'dropdb --maintenance-db="$PG19_TEST_SERVER/postgres" "$db"' EXIT
  export DATABASE_URL="$PG19_TEST_SERVER/$db"
  export TEST_DATABASE_URL="$DATABASE_URL"
  mkdir -p target
  out=$(mktemp -d target/http-sql.XXXXXXXX)
  printf '%s\n' "$out"
  LINLANG_TRACE_TEST_SQL=1 cargo test --locked -p emby-integration-tests \
    --test integration -- --include-ignored --test-threads=3 --nocapture \
    >"$out/events.log" 2>&1
  python3 -B scripts/audit-http-sql.py --events "$out/events.log" --require-all
)
```

收集本轮完整的 PG jsonlog，必要时先对隔离实例执行 `SELECT pg_rotate_logfile()`。把 `out` 指向上一步打印的私有目录，`PG_JSONLOG` 指向已关闭的 jsonlog 或 gzip 文件。跨文件时可重复提供 `--pg-log` 和 `--events`。

```bash
umask 077
python3 -B scripts/audit-http-sql.py --events "$out/events.log" --require-all \
  --pg-log "$PG_JSONLOG" --json "$out/operations.json" --plans "$out/sql.jsonl"
```

`--require-all` 检查是否每个方法和路径都收到请求，带 PG 日志时也校验每条 SQL 是否出现。路由增删后需核对 TSV 的处理函数、分类、未触发分支与新指纹。请求和计划次数会随测试并发、样本及缓存状态变化，回归以内容、范围和访问路径为准。
