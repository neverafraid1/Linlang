# 全模块深度审查与修复台账（Audit & Remediation Log）

> 本文档按模块持续记录 `perf/pg19-browse-cpu` 分支上每一轮多 Agent 对抗式审查与 Codex 6.3 Astra Ultra 独立复审发现的**全部问题、处理结论、修复提交与验证记录**。
>
> 配套文档：
> - 工程硬约束：[engineering-constitution.md](engineering-constitution.md)
> - 延后极端边界与刻意不采纳决策：[deferred-edge-cases.md](deferred-edge-cases.md)

---

## 一、总进度总览

| 模块 / 专题 | 状态 | 关联提交（本地 `perf/pg19-browse-cpu`） | 核心成果 |
|---|---|---|---|
| **S0：PG19 存储 Schema、目录查询与进程内缓存** | 已完成 | `e63ae92`、`46297c6` | 7 P0 + 10 P1 + 21 项 Codex 复审全量根因修复，全量 PG19 回归通过 |
| **M2：播放、转码、直链、CloudDrive2、字幕** | 已完成 | `32e3fb1`、`5815adc`、`05b0928` | 播放/转码/文件授权/CD2/字幕全链路加固 + 按 B 方案对齐原版 Emby 语义 |
| **M1：认证、鉴权、会话与 WebSocket** | 已完成 | `e6d0b1c` | 11 P1 + 3 P2 全部根因重构，定向单测 177/177 + 4 套 PG19 集成 68/68 |
| **M3：扫描、Watcher、挂载健康、CD2 监听与入库编排** | Wave 1 已完成，Wave 2 实施中 | 本 Wave 1 提交、*(Wave 2 待合入)* | 3 路审查 + 2 路 Skeptic + Codex 复审收敛：1 P0 + 11 P1 + 9 P2 + 8 项高 ROI 优化 |
| **M4–M8：刮削/封面、浏览/发现/虚拟库、任务/备份/Webhook、Emby 迁移、Admin UI** | 待审查 | — | 依次逐模块推进 |

---

## 二、S0：PG19 存储 Schema、查询与进程内缓存

### 第一轮加固（提交 `e63ae92`）
- **修复范围**：完成 7 项 P0 与 10 项 P1 存储/索引/缓存根因修复（含 PostgreSQL 19 约束、复合索引、空值规范化、进程内缓存一致性和失效边界）。

### Codex 6.3 Astra Ultra 复审修复（提交 `46297c6`，71 个文件）
- **修复范围（21 项全清）**：
  - 单语句 MVCC 鉴权快照与原子删除+预览快照；
  - `ParsedUserPolicy` Fail-Closed 且读路径保留 Emby 未知字段；
  - 25 码点 `public.linlang_trim_ws` 统一空白清洗；
  - 外部榜单虚拟可见性与隐藏本地条目抑制；
  - `EpisodeSpan` / `EpisodeCoords` 贯通入库、Provider、刮削、拆分、编辑、迁移、NextUp 与命名；
  - 删除与迁移前 7 表无缓存 ID 校验；
  - `DetailCacheScope`、`LocalItemDetailCache::insert` 顺序与父计数修复；
  - 有界 Latest 反向扫描、迁移监管器优先缓存失效、统一受管字幕备份清点、部分删除对账、Redis 遗留文档清理。
- **验证**：架构/运行时守卫 0 违规、`clippy -D warnings` 0 警告、全工作区单测 + PG19 集成全绿。

---

## 三、M2：播放、转码、直链、CloudDrive2 与字幕

### 第一轮加固（提交 `32e3fb1`，96 个文件）
- **修复范围**：完成 M2 对抗式审查 + Codex 交叉复审（含 `M2-NEW-1`）全部根因重构，包括旁挂 `MediaStreams` 信任边界清洗、静态交付打开 FD 传递、完播与传输存活解耦、渐进转码首块/EOF 退出码传播、HLS 字幕清单溢出防护、CUDA `scale_cuda` 运行时检测与 CPU 缩放回退、多版本字幕匹配收敛、无通用版本化设计。
- **验证**：`check-arch-boundaries` / `check-runtime-guards` 0 违规、`clippy -D warnings` 0 警告、单测 1,806/1,806、临时 PG19 迁移等价（0 行 diff）+ `emby-db` 135/135 + `tasks::pg19` 50/50 + `linlang-server` 85/85 + 29 套集成测试 397/397。

### 第二轮加固（提交 `5815adc`，99 个文件）
基于 Codex 对 `32e3fb1` 的 8C + 13I + 2M 复审及双路对抗核验，修复 14 组高优先必改项（6 项极端 corner case 记入 [deferred-edge-cases.md](deferred-edge-cases.md)，3 项不合理建议驳回）：

| 编号 | 级别 | 问题摘要 | 修复方案 | 状态 |
|---|---|---|---|---|
| `I10` | Critical 回归 | 覆盖 `path` 为规范路径致符号链接/相对 STRM 中途 HLS 分片 404 及轨道清单退化 | 分离 `TranscodeParams::logical_input` 与执行 `input` | 已修复（`5815adc`） |
| `I8`+`I9`+`C6.3a` | High | `PlaybackInfo`/HLS/FFmpeg 码率预算三处矛盾；MKV 缺视频码率误拿音频求和；HEVC+AAC 强转音频 | `emby-core`/`emby-media` 统一 `BitrateBudget::plan`、`safe_stream_bitrate_sum_bps`、`DirectPlayCompatibility`、`hls_mpegts_supports_audio_copy`、受限时 1× `-maxrate` | 已修复（`5815adc`，续补 `I-R1/2/4/5`） |
| `C6.1`+`C7` | Critical | `/Items/{Id}/File` 绕过远程码率；全局码率配置损坏启动退化 `0` | `/File` 非下载授权复用限速；`RuntimeConfig::remote_client_bitrate_limit` 改为 `Option<DomainResult<u64>>` Fail-Closed | 已修复（`5815adc`） |
| `C6.5` | Critical→撤回 | 浏览/详情按 `RemoteClientBitrateLimit` 脱敏 STRM URL 并分区 `:rcap=` | 用户决策选 **B 方案**（对齐原版 Emby，仅 `SimultaneousStreamLimit > 0` 屏蔽 STRM URL） | 收尾轮回退并记入 [deferred-edge-cases.md](deferred-edge-cases.md) |
| `I1`+`I2` | High | 2 分钟清理与 30s 活动批写竞态永久丢进度；重复 `Start` 与墙钟回拨 | `clear_stale_now_playing` `RETURNING id` 标记绑定失效自动重绑；入口采集单调 `Instant` 于 `normalize_start` 后校验 | 已修复（`5815adc`，续补 `I-R6前半`） |
| `I3` | High | 无 `DeviceId` API Key 转码无法 Stop 且非管理员取消 403 | `AuthenticatedUser::stream_owner_device_id()` 统一归属，禁未认证 Query 覆写 | 已修复（`5815adc`） |
| `I4`+`I5`+`I6`+`I7` | High | 渐进硬解回退与 Stop 竞态；吞 3s 超时删目录/`exec()`；永久错触发软解/HDR 重试；0 分片 `#EXTM3U` 掩盖失败 | `ProgressiveFallbackGuard` RAII 守卫；`wait_for_process_exit -> bool` + `ShutdownReport` 阻断不干净 `exec()`；硬解/HDR 可回退错误显式白名单；首次就绪要求有效 `#EXTINF:` 分片 | 已修复（`5815adc`，续补 `I-R8/13`） |
| `C1`+`C2`+`I11` | Critical | DirectLink/CD2 跨库授权；扫描与 `analysis/intro.rs` 跳本地授权；缓存命中前碰 FUSE；`ManualProbe` 空缓存 CD2 | `LocalProbeRootPolicy` 按库隔离并排他库根；统一实时探测与 `intro.rs` 授权；先查缓存/sidecar，受管挂载直入 `--probe-local`；`ManualProbe` 注入共享 CD2 | 已修复（`5815adc`，续补 `I-R9`） |
| `C4a/4b初始/4c` | Critical | `file://` 绕过预览/`intro.rs`；转码/探测缺初始 URL 校验；`StrmRelayHandler` 缺 DNS 元数据 IP 拦截 | 统一远程协议白名单 + `validate_http_url` + `-protocol_whitelist` + `MetadataBlockingDnsResolver` | 已修复（`5815adc`，续补 `I-R12`） |
| `C8`+`I12` | Critical/High | 远程字幕下载丢 `EnableSubtitleDownloading`；字幕删除锁序错位与补偿吞错 | 双权限校验；固定“条目锁→规范路径锁” + 同事务共享引用判断 + 按路径补偿显式报错 | 已修复（`5815adc`） |
| `I13-②③`+`PlaybackDirect` | High | CD2 冷却非原子且满容 `clear()`；`canonical()==""` 被 `join_canonical` 拼成有效根；`PlaybackDirect` 缺库路径授权 | 原子 Mutex 冷却 + 429 + 单用户上限；`Option` 路径传播；`direct_for` 校验库范围 | 已修复（`5815adc`） |

- **验证（`5815adc`）**：架构/运行时守卫 0 违规、`clippy -D warnings` 0 警告、改动 crate 定向单测全过、临时 PG19 定向 4 套集成（`direct_link_test`/`playback_reporting_test`/`clouddrive_test`/`misc_test`）69/69 通过。

### 第三轮收尾与 B 方案对齐（已完成）
基于 Codex 对 `5815adc` 的复审与务实核验，落地 9 项必改 + B 方案回退（`I-R3`/`I-R10b`/`C-R1` 驳回，`I-R6后半`/`I-R7`/`I-R10a`/`I-R11`/`E-R1~3` 延后至 [deferred-edge-cases.md](deferred-edge-cases.md)）：
- **B 方案回退**：移除 `C6.5` 浏览/详情 STRM URL 脱敏与 `:rcap=` 缓存分区，`playback_info` 仅 `stream_limited` 触发 `require_server_playback`；
- **`I-R9`（P0 回归）**：CD2 `authorized_mount_roots()` 改为 500ms 有界单飞 `cached_mounts`，修复关闭刷新/预取时冷启动 403；
- **`I-R1` / `I-R2` / `I-R4` / `I-R5`**：原生探测补读 `codecpar->bit_rate` + MKV `BPS` 标签 + 未知音频保守预留；显式越界轨道校验与限速默认 `-map 0:v:0?/0:a:0?`；删 `&& !direct_available`；HLS Master 传入 `(PlaybackPlan, BitrateBudget)`；
- **`I-R6前半` / `I-R8` / `I-R12` / `I-R13`**：`Action::Progress.active` 区分暂停与完播态，`Stale` 暂停重绑不撤销队列 seek；`stop_snapshot` 显式 Stop 立即撤销 `progressive_fallbacks`；`command.rs` `ffmpeg_protocol_whitelist` 复用到 `strm::remote_protocol_whitelist`；`thumbnail.rs` 用明确 GPU 设备特征修复 `/dev/dri/*` 权限拒绝误判。
- **验证（第 3 轮收尾）**：`cargo fmt --all -- --check` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告、改动 crate 定向单测 120/120（`emby-clouddrive` 2、`emby-media` 60、`emby-catalog` 6、`emby-app` 26、`emby-api` 26）、临时 PG19 定向 2 套集成（`direct_link_test` + `clouddrive_test`）14/14 通过。

---

## 四、M1：认证、鉴权、会话与 WebSocket（提交 `e6d0b1c`，63 个文件）

3 路专职审查 + 独立 Skeptic 核验（1 项 `M1-P2-4` 延后，2 项驳回）全部根因重构：

| 编号 | 级别 | 问题摘要 | 修复方案 | 状态 |
|---|---|---|---|---|
| `M1-P1-1` | P1 | 非 ASCII `X-Forwarded-For`/`Forwarded` 致反代 IP 解析 Fail-Open 回退 LAN | 按字节逐 token 拆分解析；受信任代理发来无法解析的转发头时 Fail-Closed 判非 LAN | 已修复（`e6d0b1c`） |
| `M1-P1-2` | P1 | 用户级与全局 `EnableRemoteAccess = false` 零执行 | `RuntimeConfig.enable_remote_access: Option<DomainResult<bool>>` + `ParsedUserPolicy` 全链路（登录/中间件/`/Users/Public`/WS）执行，关闭时实时驱逐会话/流/WS | 已修复（`e6d0b1c`） |
| `M1-P1-3` | P1 | `GET /Users/Public` 忽略默认 `true` 的 `IsHiddenRemotely` | 解析 `is_lan`（Fail-Closed）并在 `!is_lan` 按 `COALESCE(policy->'IsHiddenRemotely','true')='false'` 过滤 | 已修复（`e6d0b1c`） |
| `M1-P1-4` | P1 | 匿名 `/Images/` 复用无限制 `Uuid::nil()` 且 `contains("/Images/")` 误匹配字幕路由 | 严格路径段匹配替代子串匹配；`AccessPrincipal` 禁止匿名读私有合集封面、禁止触发未认证 TMDB/外部榜单抓取（保持 Emby 本地图片兼容） | 已修复（`e6d0b1c`） |
| `M1-P1-5` | P1 | 吊销链路遗漏 FFmpeg、`limit==0` 活跃下载与 `session_capabilities` 复活 | `StreamSlots` 为全部活跃流/下载签发吊销许可，`TranscodeManager` 绑 `auth_session_id`，登出/禁用/删号/改密/删设备/删 Key/超时全链路驱逐会话/WS/流/转码/`session_capabilities` | 已修复（`e6d0b1c`） |
| `M1-P1-6` | P1 | `SessionActor` 混淆远程控制与会话管理 + `AdditionalUsers` 越权 + 无密钥 FNV-1a `api_key_session_id` | 拆分 `can_manage` 与 `can_remote_control`；`AddUser` 仅限管理员且对附加用户脱敏 owner IP；`api_key_session_id` 改为基于秘钥的 SHA-256 | 已修复（`e6d0b1c`） |
| `M1-P1-7` | P1 | `NowPlayingQueue` 克隆放大致多 GiB OOM + 2 MiB `capabilities` 持久化 | 写接口 64 KiB `DefaultBodyLimit`、队列上限 2,000、Capabilities 白名单与体积上限 | 已修复（`e6d0b1c`） |
| `M1-P1-8` | P1 | WS 缺帧/消息/并发上限与 Pong 探活；日志流无发送超时阻塞吊销 | 64 KiB 帧/消息上限、全局/单用户/日志流并发限额、90s 活动/Pong 探活、`logs.rs` 全补发送超时 | 已修复（`e6d0b1c`） |
| `M1-P1-9` | P1 | 登录限流晚于 1–4 许可 `password_gate` 致登录饿死 DoS、并发突发与 IPv6 `/128` 绕过 | `try_acquire` 原子在途预留前移至 `password_gate` 与 `jobs.run_owned` 之前；IPv6 按 `/64` 归桶 | 已修复（`e6d0b1c`） |
| `M1-P1-10` | P1 | 90 MiB 管理员图片上传在 `require_admin` 前缓冲 `Bytes` | 新增 `AdminUser` `FromRequestParts` 提取器前移鉴权；移除 `users/images.rs` 无用 `Bytes` 缓冲 | 已修复（`e6d0b1c`） |
| `M1-P1-11` | P1 | API Key WS `?deviceId=` 合成键分裂致远程控制失灵与 `server_id` 级联误杀 | `auth_middleware` 为 WS 路径提取 `?deviceId=` 回退，移除 `"{sid}:{device_id}"` 合成键 | 已修复（`e6d0b1c`） |
| `M1-P2-1/2/3` | P2 | 头像缺 `require_user_scope`；普通用户自改名；停机未排空 WS | 补 `require_user_scope`；非管理员仅放行未改动 `Name`；`shutdown_websockets` 并发排空（并修复 `watch::Sender::send_replace` 置位） | 已修复（`e6d0b1c`） |

- **验证（`e6d0b1c`）**：架构/运行时守卫 0 违规、`clippy -D warnings` 0 警告、定向单测 177/177、临时 PG19 定向 4 套集成（`auth_test`/`sessions_test`/`images_test`/`system_test`）68/68 通过。

---

## 五、M3：扫描、Watcher、挂载健康、CD2 监听与入库编排

经 3 路专职审查 + 2 路独立 Skeptic + Codex 6.3 Astra Ultra 交叉复审（撤销证伪项 `M3-P2-2`，新增实锤 `M3-NEW-1` / `M3-NEW-2`，降级延后项记入 [deferred-edge-cases.md](deferred-edge-cases.md)），分两波实施：

### Wave 1：事件所有权解耦、优雅取消（彻底去 1s 强杀）、TV 层级与挂载/删除保护（已完成）
- **事件与队列解耦**：
  - `M3-P0-1` + `M3-P1-1`：在 `emby-core/src/path_protection.rs` 建立零依赖 RAII `PathProtectionRegistry` 贯通 `watcher.rs` → `MountProtectionState::all_pending_renames` → `reconcile.rs` / `ingestion.rs`（批插前二次复核）；`run_fs_event_router` 转为非阻塞路由器，按库派发至有界顺序工作流（`LibraryEventQueues` + 独立未解析路径工作流），同库批次持一次 `library_scan_lock` 复用 `_locked` 内部函数（避免 `DeleteAndRescan` 自锁），改名全批提交后再交接目录扫描；冲突改名（`RenameAction::Conflict`）保留源记录不破坏性回退；
  - `M3-P2-6`：`DebounceState` 重构 `displaced` 归位机制，避免 `Rename(A→B)` + `Delete(B)` 后被 B 新事件覆盖 `Deleted(A)`，并保留 `A→B→C` tracker 链；
  - `M3-NEW-2`：`PendingScanQueue` 施加每库 32 批 / 全局 128 批硬上限并跨批精确去重（保留 `>64` 目录拆分与删除权威分离，绝不降级全盘云扫）；`workers.rs` 删片通知增加 5s 最大等待与 512 批量/容器上限；
  - `M3-OPT-8`：`watcher.rs` 在改名配对后过滤 `.part`/`.!qB`/`.tmp`/`.crdownload`/`.aria2`（`temp→media`、`media→temp`、保留 `.tmp` 目录），`indexing/mod.rs` 按批次合并 `notify_renamed_items`。
- **优雅协作式取消（宪法 #4：零 `sleep` 强杀）**：
  - `M3-P1-3` + `M3-NEW-1`：**彻底移除 `tasks/supervisor.rs` 的 `SCHEDULED_TASK_SHUTDOWN_GRACE`（1s）/`grace_timer`/`handle.abort()` 强杀**，改为纯协作式 `cancel_rx` 等待；`ServerScanHandle::refresh_library` 在 `PendingScanQueue` 互斥区内原子协调预取消、排队独占取消、合并态分离等待者（保留共享扫描）与已启动独占扫描协作取消；`dispatch_scan` 区分启动前关闭与启动后执行所有权，绝不在 DB 事务或 PostScan 中途丢弃已启动扫描；`acquire_scan_lock_cancelable` 支持等锁期间响应取消。
- **TV 层级与多集**：
  - `M3-P1-5`：`naming.rs` 主/回退解析均仅在最终季号与目录季号一致时继承 `season_dir` 并处理嵌套 `Season 1/Season 2/`；`folders.rs` 支持无目录创建季后续认领目录；`emby-db` `insert_synthetic_container`/`update_synthetic_version_path` 在子事务内精准捕获 `media_versions_library_path_unique`（`23505`）并核验占用者，不吞其他唯一约束；
  - `M3-P1-6`：`write/hierarchy.rs` 锁定父季后计算有效季号 `COALESCE(season.index_number, observed_season_number)`，Fail-Closed 解码 `is_locked`/`locked_fields`（保护 `IndexNumber` 含多集跨度、`ParentIndexNumber`、`ProviderIds` 与显式锁定 `NULL`），仅补标签不触发 `IdentityReset`；
  - `M3-P2-1`：`resolve_parents` 区分类型化 `MissingParent(id)`，`ingestion.rs`/`folders.rs` 仅针对已确认消失父实体驱逐 `tv_cache` 并重试一次；
  - `M3-P2-10`：`episode_range.rs` 支持同季 `S01E01-S01E02` 范围与延续；`scanner.rs` 放宽 `EPISODE_STEM_RE` 匹配 `S01E01E02`/`v2`；`naming.rs` 剥离 `(YYYY)`/`[tmdbid]` 并支持顶层季包文件夹（如 `/tv/进击的巨人 第一季/01.mkv`）。
- **挂载/删除保护与批量删除优化**：
  - `M3-P1-8`：多流/空 `BDMV/STREAM`、活跃祖先环与悬空软链输出按组件匹配的逻辑 `excluded_prefixes`（不毒化全库 `incomplete`，不伪造已发现媒体），在 `reconcile.rs` 候选收集与最终删除双重拦截；
  - `M3-P1-11`：`library_admin/folders.rs` + `library_helpers.rs` 校验物理库路径（绝对/无 `..`/去首尾空格，不收紧 `NetworkPath`）与 `LibraryDeletePolicy`（API `null`/`""` 规范化清键，持久化严格 Fail-Closed）；全局多库扫描循环按库隔离错误不中断健康库；`LibraryRoots::load` 并行有界超时探测并在未确认根上 Fail-Closed 跳过空目录清理；
  - `M3-P2-7` + `M3-OPT-1`：实时与目录删除一次预约总预算、200 条分块共享挂载/哨兵/见证媒体检查与单事务批量删除；释放 `library_scan_lock` 后再发 `DeletedMediaEvent`；`workers.rs` + `runtime/jobs.rs` 区分活跃扫描与短时变更锁；
  - `M3-P2-9`：`targets.rs` 对软链子目录跟进有界 `probe_metadata`、校验祖先环与库根边界后走 `RecursiveDir`。
- **验证（Wave 1）**：`cargo fmt --all -- --check` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告、定向单测 167/167（`emby-core` 5、`emby-scanner` 61、`emby-db` 9、`emby-library` 19、`emby-app` 73）、临时 PG19 `tasks::pg19` 50/50 + `linlang-server` 86/86 + 5 套集成（`library_test` / `search_and_index_regression_test` / `user_data_decoupling_test` / `resilience_test` / `clouddrive_test`，同步修正 `library_test` `probe_only` 夹具路径以匹配 M2 `LocalProbeAuth::Library` 授权约束）80/80 全过。

### Wave 2：CD2/Watcher/NFO/字幕修复 + 确定高 ROI 性能优化与 PG19 索引（实施中）
- **CD2 / Watcher / NFO / 命名修复**：`M3-P1-2`（CD2 `Response::chunk()` `is_decode()` 瞬态分类、JWT 预算与掉事件日志，不自动扫云盘）、`M3-P1-4`（Watcher 失败根退避重试与并发可取消注册）、`M3-P1-9`（`nfo_writer`/`sidecar` 路径串行所有权 + `TempFileGuard` + 45B 定长临时名）、`M3-P2-3`（`notify` 线程去同步 `canonicalize` + `rename` 前登记双键）、`M3-P2-8`（`AutomaticRefreshIntervalDays` 对齐 `last_scan_at`）、`M3-P2-11`（NFO 别名与多根 `<episodedetails>`）、`M3-P2-13`（URL 编码 `.strm` 外挂字幕匹配）、`M3-P1-7`（降级 P2：STRM↔本地改名与替换语义）、`M3-P1-10`（降级 P2：电影释放清洗 `DDP5.1`/`AAC2.0`/`TrueHD.7.1`/`DTS-HD.MA.7.1`，保留小数标题）。
- **确定高 ROI 优化**：`M3-OPT-7`（Phase 1 轻量化 `PostScan::preload`）、`M3-OPT-6`（TV 目录资产复用到 `TvScanHierarchyCache` + 预计算 `ScrapeOptions`）、`M3-OPT-4`（`ingest_batch` 有界保序 I/O 预取）、`M3-OPT-5`（批插仅拆出冲突与已占 `source_group`）、`M3-OPT-2`（PG19 `text_pattern_ops` 索引迁移 + 实测 `EXPLAIN` 验证）、`M3-OPT-11`（`cloud.rs` `CloudRoots` `watch` 缓存 + 显式手工子目录刷新模式保留远端刮削回填）。
