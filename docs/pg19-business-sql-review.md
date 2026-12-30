# PG19 业务 SQL 与写放大复核

2026-12-30，基线和复核版均取自 `ci/reuse-release-builds` 工作区。两次使用同一套 475 个集成用例，在一次性 PG19 实例运行。复核版包含新增断言和请求。两次均通过。没有读取生产数据，没有为本轮优化增加表、索引或迁移。

## 结论

[整季扫描](pg19-query-plans.md#整季重扫的批次和写入范围)的主要开销来自对同一批文件逐个解析父级和写库。剧季已存在时一次新增 255 集，两批共 **41 次 SQL**，原先 3,836 次。四张表的新增行数相同。三轮样本共 259 个实体，预填主版本后，触发器实际改写从 259 行减到 4 行。触发器仍逐行检查。

- 内容身份承载跨库播放状态和待匹配引用。库内实体保存元数据和剧季关系。文件版本保存各自路径、时长和技术信息。三个层次可以独立变化。
- 展示分组保存来源组和手动拆合决定。普通单文件也占一行，值得在下次评估数据模型时单独核算。改成只记录例外会让查询、合并、拆分和重扫都要统一推导默认组。本轮保留已验证的归属关系。
- 现有来源组或批内重复组仍按单文件判断整批成员。批量收益适用于独立的新文件。没有按这组数据推算带外部身份、多版本或跨季混合扫描的耗时。

## 接口覆盖

[逐操作对照表](pg19-business-sql-review.tsv)以方法和规范路径为键。参见[原始审计的字段说明](pg19-http-sql-audit.md#清单读法)。`old_peak` 是本轮修改前的峰值，`peak` 是复核版峰值，均计入能追溯到请求的后台工作。`added` 和 `removed` 比较两次观察到的 SQL 指纹集合。请求样本、绑定参数个数和缓存命中都会影响结果。

| 观察项 | 修改前 | 复核版 |
| --- | ---: | ---: |
| 路径 / 操作 | 377 / 473 | 377 / 473 |
| 可归属的请求 | 4,200 | 3,936 |
| 至少一次 101、2xx 或 3xx 的操作 | 432 | 432 |
| 仅拒绝或错误 | 41 | 41 |
| 未观察到 SQL 的操作 | 119 | 119 |
| 同一请求内有重复指纹的操作 | 60 | 60 |
| SQL 指纹 | 1,130 | 1,127 |

请求数差异主要来自 [Webhook 测试轮询](../tests/webhooks_test.rs#L137)。成功响应可能是空结果、缓存命中或任务受理。41 个操作只有错误路径证据。不能推定所有参数组合和成功分支均已覆盖。

29 个操作的指纹集合变化。5 个操作的峰值下降，其余 468 个持平。播放统计汇总从 16 到 13，手动识别从 71 到 70，榜单同步从 24 到 23，指定用户认证从 15 到 14，播放进度上报从 3 到 2。用例峰值不作为延迟或吞吐量的指标。

## 业务调用和回归

| 场景 | 核对结果 | 回归入口 |
| --- | --- | --- |
| [文件入库](../crates/emby-db/src/repo/items/write/insertion/batch.rs) | 按发现批次复用父级校验，按表插入。无确认别名时直接分配独立身份，有别名时批量匹配。复用单条路径的字段映射 | `test_pg19_episode_scan_batch_sql_and_writes`、`multi_version_user_state_filters_and_counts_use_entity_level` |
| [根目录与首页](../crates/emby-app/src/browse/views.rs) | 规则库分批取数，各规则仍独立计数。用户视图分页后按图片和用户数据开关投影，批量权限检查只读取可见 ID | `virtual_library_acl_isolation_and_per_user_watched_state`、`virtual_library_rules_runtime_hdr_4k_series_penetration_and_pinned` |
| [图片](../crates/emby-db/src/repo/images.rs) | 同一作品变更的本地图片按槽合并，相同头像不更新。修复缺失原图仍需新 ID，防止旧清理任务误删 | `images_compaction_reference_checks_and_user_collection_lock_order` |
| [播放记录与报表](../crates/emby-db/src/repo/playback_reporting/analytics.rs) | 单条状态写入省去显式事务，多表结算仍原子提交。四个维度合用一次过滤聚合，各自排名 | `omitted_stop_position_survives_failed_resolution_and_late_progress`、`playback_reporting_fk_23503_fallback_streaming_heatmap_and_analytics` |
| [列表和合集](../crates/emby-db/src/repo/playlists.rs) | 播放列表按用户和指定 ID 投影。首次创建合集按顺序直接写，榜单重复失败保留未变化行 | `playlists_duplicate_entries_visibility_and_repeated_id_reorder`、`external_list_snapshot_rejects_damage_and_preserves_unchanged_rows` |
| [同步与任务](../crates/emby-db/src/repo/scrobble.rs) | 账户检查缩减列，导出移除多余连接。保留跨外部请求前后的账户重验，取消检查只判断是否存在 | `test_scrobble_realtime_dual_provider_batch_and_exclusions`、`task_startup_recovery_and_initial_run_callbacks` |

Emby 导入峰值仍为 302 次，入口只出现 3 种鉴权 SQL，后台包含多条目归属、进度、图片和播放列表。单次最多 24 次任务进度更新。[进度上报](../crates/emby-app/src/emby_migration/progress.rs#L51)区分阶段强制上报和节流上报。指纹相同不足以认定写入值相同。

## 执行计划和边界

在隔离库记录 `auto_explain` 和语句日志，1,127 种接口 SQL 全部匹配。1,123 种有执行计划，余下为 COMMIT、ROLLBACK、释放保存点和游标 FETCH。969 种至少一次实际使用索引。另有 1,314 种计划文本未匹配到 HTTP 指纹，包括后台、测试造数、断言和数据库内部操作，单独筛查，未计入接口总数。

569 种接口 SQL 至少一次出现顺序扫描，12 种在一个计划节点累计访问至少 1,000 行。累计数按实际行数与过滤行数之和乘循环数计算，会重复计入同一行。单条查询也可能同时使用索引与顺序扫描。

- 播放记录清理 `f5d7587a5f` 在 16,385 行中一次删除 10,000 行，选取和删除均顺扫。已有时间和 ID 联合索引。大比例删除保留规划器选择。
- Scrobble `462ab2fea0` 在约 120 行的外部编号表上按剧集重复扫描。人物列表 `e97f29b32e` 对 44 行署名表循环 63 次。另查 46 个专项计划，已看单集导出、人物按 ID 查询、无总数人物分页和延期导入均走现有索引。全库同步与已看导出范围不同，仍需按实际库容量评估。
- 重新识别及导入涉及内容别名、播放列表归属重映射。小样本出现顺扫，部分计划另有主键和内容索引命中。未依据临时库的选择强行添加索引。

后续通过实际导入接口复现了重导覆盖本地锁定标题和演职员的问题，图片下载后也可能覆盖刚锁住的图片。已按[重导规则](emby-migration.md)在写入前复查最终条目，保留锁定值并合并源端新增锁。回归覆盖[字段与归属](../tests/emby_migration_test.rs)和[图片并发写入](../tests/images_test.rs)。上表为本次字段锁修复前的 SQL 快照。

## 仅有错误响应的 41 个操作

逐一核对上表中的 41 个操作后，补了 18 个成功路径。隔离 PG19 全量复跑通过 476 个集成用例。用 `LINLANG_TRACE_TEST_SQL=1` 和 `--nocapture` 采集，再用 `scripts/audit-http-sql.py --require-all` 核对。4,087 个可归属请求覆盖全部 473 个操作，其中 **450 个**至少收到一次 101、2xx 或 3xx，原有 432 个均保留成功记录。本轮观察到 1,148 种 SQL 指纹，未重新采集执行计划。先前的对照表和执行计划保留原样，便于比较同一组请求。

| 场景 | 操作数 | 验证内容 |
| --- | ---: | --- |
| [远程图片](../tests/images_test.rs) | 3 | 通过隔离代理读取原图、远程搜索图片和按 URL 更新图片。核对字节、变体缓存失效及私网重定向拒绝 |
| [备份还原](../tests/backup_test.rs) | 4 | 两个独立 PG19 测试库及配置目录。创建、下载、上传、还原后重连，核对账号、配置、源库和重启信号 |
| [日志及进程控制](../tests/system_test.rs) | 5 | 按文件名和兼容参数读取日志、分页取行、重启和关机。测试只接收控制信号 |
| [HLS 与附件](../tests/direct_link_test.rs) | 6 | 实际转码后读取播放列表、GET 和 HEAD 分片、固定 TS 路径及内嵌附件。另用 FFmpeg 从 TS 提取 ADTS 文件，验证已有 AAC 分片的读取和会话限制。当前编码器只生成 TS |

附件读取先按索引核对流类型。FFmpeg 可以从视频流导出编码头，不能据此判定请求的是附件。内嵌附件记录里的容器路径也不能直接作为附件返回。回归同时检查视频索引返回 404、关闭提取时不会发送整个 MKV、开启后下载内容与原附件相同。

原本有成功记录的操作中，仅封面配置保存的 SQL 峰值从 6 增至 7。比对两轮请求，差异为一次[按合集 ID 批量取图](../crates/emby-app/src/cover_generator/targets.rs)的 `03993d6970`，单个请求内没有重复指纹。

剩余操作按当前处理函数分类。

| 现状 | 数量 | 操作 |
| --- | ---: | --- |
| 固定未找到响应 | 10 | `GET/HEAD /Items/{id}`、旧版 PlaybackInfo、`HEAD /System/Info/Public`、用户 Configuration、Policy 和单条收藏的 GET、ActiveEncodings 的 GET 和 HEAD、Web ConfigurationPage |
| 缺图或资源不可用 | 6 | 制片厂图片的四种读取方式、Web strings 和 stringset |
| 暂不支持 | 5 | 相机上传和删除、打开直播源、整体替换 UserSettings、按条目管理分享授权 |
| 暂缓外部验收 | 2 | OpenSubtitles 下载和保存到条目 |

## 复核方式

按[隔离采集说明](pg19-http-sql-audit.md)分别运行两次，启用 `LINLANG_TRACE_TEST_SQL=1` 和 `LINLANG_PRINT_QUERY_PLANS=1`。仅在独立实例采集测试库日志，临时库严格以 `_test` 结尾。下面的文件名指向两次运行的私有输出目录。原始 SQL、日志及计划不提交。

```bash
umask 077
python3 -B scripts/audit-http-sql.py --events before.log --require-all --compare before.tsv
python3 -B scripts/audit-http-sql.py --events after.log --require-all \
  --pg-log pg.json.gz --plans plans.jsonl --json after.json \
  --baseline before.tsv --compare after.tsv
```
