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
| **M3：扫描、Watcher、挂载健康、CD2 监听与入库编排** | 已完成 | `cbe365b`、`c541a70`、`9d27db5` | 3 路审查 + 2 路 Skeptic + Codex 两轮复审闭环：1 P0 + 11 P1 + 9 P2 + 8 项优化 + 12 项复审必改 + 3 项预提交自审修复全清（含 PG19 `008` 前缀索引与零 1s 强杀协作取消） |
| **M4：刮削编排、元数据 Provider 与封面/图片托管** | 实施中（Wave 1–2 已完成） | `d1fd5e4`、本 Wave 2 提交 | 3 路审查 + 2 路 Skeptic + Codex 交叉复审收敛；Wave 1–2 落地图片/封面/出站防护、身份快照/字段锁/Bangumi S00-S01/演员锁序与全 Provider 正确性 |
| **M5–M8：浏览/发现/虚拟库、任务/备份/Webhook、Emby 迁移、Admin UI** | 推进中 | — | M5 三路审查进行中，M6–M8 依次推进 |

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

### Wave 1：事件所有权解耦、优雅取消（彻底去 1s 强杀）、TV 层级与挂载/删除保护（提交 `cbe365b`，26 个文件）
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

### Wave 2：CD2/Watcher/NFO/字幕修复 + 确定高 ROI 性能优化与 PG19 索引（提交 `c541a70`，36 个文件）
- **CD2 / Watcher / NFO / 命名修复**：
  - `M3-P1-2` + `M3-OPT-11a`：`emby-clouddrive` 拆分瞬态 `StreamTruncated` 与永久 `Framing`，在拒绝 `is_decode()` 前遍历 `Error::source()` 链识别 reqwest 0.13.5 `Response::chunk()` 底层连接重置/断管/超时/瞬态 DNS，`GrpcStatus::Cancelled` 不入通用白名单仅限推送流服务端取消重连，收紧密码 JWT 刷新预算，对瞬时挂载失查增加有界重试与结构化丢弃日志（不清空 `last_good`、绝不重连自动扫云盘）；`indexing/cloud.rs` 预过滤无操作推送，基于 `IndexingState` 独立 `cloud_roots_tx` `watch::Sender<u64>` 缓存 `CloudRoots`（不抢占 `library_watchers_notify`）并记录丢弃计数与原因；
  - `M3-P1-4` + `M3-P2-8` + `M3-OPT-11b`：`watcher.rs` 拆分单根句柄并返回 `WatchRegistrationReport`（区分 `Transient` 指数退避重试与 `Degraded` 降级停旋，保留健康未变根），`indexing/mod.rs` 并发有界（4）可取消注册；`AutomaticRefreshIntervalDays` 首次唤醒按 `last_scan_at` 对齐并对过期库做确定性 15s 错峰；新增 `FsEventKind::ManualDirectoryRefresh`，`POST /Library/Refresh?Directory=<strict-subdir>` 走独立非折叠作用域递归扫并保留远端刮削/补图/TVDB 回填（不改整库 `last_scan_at`、不复位删库熔断、不扩大删除授权，`Directory == root` 与新增路径维持整根递归）；同步修复 `run_fs_event_router` 通道正常关闭提前窃取未调度队列问题，并在 `ingest_batch`/`flush_new`/`scan_single_library_inner`/`rescan_missing` 边界加 `Box::pin` 消除深层嵌套异步状态机栈溢出；
  - `M3-P1-9` + `M3-P2-3` + `M3-P2-11`：`sidecar.rs`/`nfo_writer.rs` 建立规范父目录+文件名级串行所有权任务 + `TempFileGuard` + 定长 45B `.linlang-{32hex}.tmp`（保留 `create_new`/`hard_link` 防覆盖）；发布前预登记原始+规范双键（失败回滚恢复），原生 `notify` 线程零同步 I/O（纯内存候选判断 + 防抖前异步核验，保持同长度外部编辑识别）；`nfo.rs`/`patch.rs` 对齐顺序无关标签别名优先级（`plot > description > outline`、`premiered > releasedate`/`aired`、`mpaa > contentrating > certification`、去重 `<credits>`/`<writer>`）并在首个 `</episodedetails>` 停止解析且写盘不截断多根文件；
  - `M3-P2-13` + `M3-P1-7`（降级 P2）+ `M3-P1-10`（降级 P2）：`ingestion.rs` 外挂字幕优先按 `raw_file_stem` 匹配保留 URL 编码 `.strm` 标签；`source.rs`/`realtime.rs`/`paths.rs`/`streams.rs`/`ingestion.rs` 完整区分 STRM 初建、签名轮换、内容替换（保留 `changed.size.is_none()`）、本地连续替换与 STRM↔本地切换（显式清 `strm_target = NULL` 并失效旧流/章节/缓存）；`media_name.rs` 定向清洗 `DDP5.1`/`AAC2.0`/`TrueHD.7.1`/`DTS-HD.MA.7.1` 等紧凑音频声道标签并保留 `0.5的男人`/`99.9`/`2.0` 等小数标题。
- **确定高 ROI 优化**：
  - `M3-OPT-7`：`emby-db` 新增 `version_paths_by_ids`（`SELECT id, path FROM media_versions WHERE id = ANY($1)`），`post_scan.rs` Phase 1 切轻量查询（保留缺失行与无路径合成行区分），Phase 2 保留完整投影；
  - `M3-OPT-6`：`scanner.rs` 新增 `scan_targets_stream_with_assets_cancelable` 在目录完整 EOF 后输出 `ScanEvent::DirAssets`（含 `.tbn`），`folders.rs` 复用缓存消除二次 `read_dir` 并保留未遍历父目录回退、`sink.folder` 按 `(item_id, kind, dir_path)` 去重，`hierarchy.rs` 去除 NFO 解析前冗余 `stat`，`post_scan.rs` 按扫描预计算 `BaseScrapeOptions`；
  - `M3-OPT-4`：`ingestion.rs` 新增零依赖保序有界预取 `run_ordered_bounded`（并发 8 + 按挂载弱引用信号量）预取本地 `probe_metadata` 与 `.strm` 解析，保持层级/缓存/DB/sink 严格串行并在提交前复核取消与改名保护；
  - `M3-OPT-5`：`insertion/batch.rs` 新增 `insert_scan_files_partitioned`，仅拆分结构不合资格、批内/库内已占 `source_group` 及 `content_identity` 冲突行至单插路径，其余独立行合并为 1 笔批插并保序防重；
  - `M3-OPT-2`：新增幂等迁移 [008_text_pattern_ops_indexes.sql](../../migrations/pg19/008_text_pattern_ops_indexes.sql)（`media_versions(library_id, path text_pattern_ops) WHERE path IS NOT NULL`、`media_presentations(library_id, source_group text_pattern_ops) WHERE source_group IS NOT NULL`、`images(path text_pattern_ops) INCLUDE (entity_id)`），同步更新 [verify.sql](../../docs/database/verify.sql) 与 `emby-db` `schema_tests.rs`（按 Codex 复审意见保留 `reconcile.rs` 双重 `COUNT` 保护）。
- **验证（Wave 2）**：
  - `cargo fmt --all -- --check` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`scripts/test_check_arch_boundaries.py` 全过、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；
  - 定向单测 291/291 全过（`emby-core` 3、`emby-clouddrive` 70、`emby-scanner` 122、`emby-db` 5、`emby-library` 26、`emby-app` 65）；
  - 独立 PG 19.0：`docs/database/verify.sh 19` 全过；非 C 排序 `en_US.utf8` 实测 `EXPLAIN (ANALYZE, BUFFERS)` 验证 3 条 `text_pattern_ops` 索引全命中（`media_versions_library_path_pattern_idx` Index Scan 0.221ms、`media_presentations_library_source_group_pattern_idx` Index Scan 0.231ms、`images_path_pattern_idx` Index Only Scan 0.196ms）；`emby-db::orm::schema_tests::target_schema_roundtrip`（含 `001..008` 幂等重放）1/1、`linlang-server`（默认栈大小）86/86、5 套集成（`library_test` / `search_and_index_regression_test` / `user_data_decoupling_test` / `resilience_test` / `clouddrive_test`）80/80 全过。

### Round 3 收尾：Codex 6.3 Astra Ultra 提交复审闭环 + 预提交自审修复（提交 `9d27db5`，18 个源码文件）
基于 Codex 对 `cbe365b` + `c541a70` 的 7 P1 / 7 P2 / 2 OPT 独立复审及对抗核验，落地 **12 项必改 + 2 项顺手优化**，并在预提交独立对抗自审中提前拦截修复 **3 项改名交接与路径保护缺陷**（`M3-R-P2-4` 局部反驳+延后、`M3-R-P2-7` 延后，均记入 [deferred-edge-cases.md](deferred-edge-cases.md)）：
- **多根删除隔离、停机恢复与 TV 孤儿清理**（`M3-R-P1-1` / `M3-R-P2-1` / `M3-R-OPT-1` / `M3-R-P1-4` / `M3-R-P2-2`）：`RealtimeDeleteProtection::for_library_paths` 按实际路径归属挂载根并三态返回 `Present / Missing / Unconfirmed { root, timed_out }`，先做可取消+单根超时止损探活再按确认缺失量 `reserve_batch`（消除过期删改 0 删除误熔断 10m），下推 5 列轻量 `delete_candidates_by_paths`；补齐停机期间 `execute_library_mutation_batch_locked`、`probe_modified_is_missing` 与关闭队列交接写入 `InterruptedScans`；`tv_orphan_prune_needed` 消费时走整库清理且失败回置。
- **防抖分槽、去重边界、链式改名、首次扫描持久化与 CD2 预算**（`M3-R-P1-2` / `M3-R-P1-3` / `M3-R-P1-5` / `M3-R-P2-5` / `M3-R-P2-3`）：`watcher.rs` 将 `ManualDirectoryRefresh` 与 `Renamed`/`Deleted` 分槽并存保住 `PathProtectionHandle`；移除 `batch_covers_path` 中 `path.parent() == existing` 误吞子目录；批内折叠 `A→B + B→C => A→C` 并支持跨防抖窗线性改名交接（`RenameHandoffStore`）；`WatcherReconcileState` 跨轮保留 `pending_initial_scans`；CD2 JWT 刷新成功立即扣减 `&mut u8` 预算。
- **锁定坐标、NFO/Scanner 协作取消与类型化错误**（`M3-R-P1-6` / `M3-R-P1-7` / `M3-R-P2-6` / `M3-R-OPT-2`）：`apply_episode_identity_reset` 拆离多版本剧集保留坐标锁；`canonical_path_key` 加 15s 超时、`write_nfo` 两阶段异步读取+移交锁与 `TempFileGuard` 落盘、`was_recently_written_by_linlang` 加 500ms 超时；`scanner.rs` 向信号量与目录遍历透传 `cancel_rx`；升级类型化 `DbError::MissingParent(i64)`。
- **预提交自审拦截 3 项阻断修复**：① `ProtectedPathEntry` 增加 `expires_at: Option<Instant>`（`RENAME_HANDOFF_TTL` 60s）避免未消费 `source_guard` 长期驻留；② `RenameHandoffStore::take_descendants_at` + `execute_resolved_rename_locked` 在父目录改名（`ShowB→ShowC`）时同步重写后代交接映射；③ `ProtectedPathEntry` 拆分 `source_paths` 与 `paths` 并纳入 `remaining_mutations` 句柄，防止 `Rename(C→B)` 目标路径误压制 `Rename(A→B)` 的 `DeleteSource(A)`。
- **验证（Round 3 收尾）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；定向单测 282/282 全过（`emby-core` 4、`emby-clouddrive` 71、`emby-scanner` 130、`emby-library` 27、`emby-app` `workers::tests` 18 + `indexing::tests` 32）；独立临时 PG 19.0 库 `linlang-server` 86/86 + 4 套集成（`library_test` / `user_data_decoupling_test` / `resilience_test` / `clouddrive_test`）67/67 全过。

---

## 六、M4：刮削编排、元数据 Provider 与封面/图片托管

经 3 路专职审查 + 2 路 Skeptic + Codex 6.3 Astra Ultra 交叉复审（0 证伪，补采纳 7 项 `M4-NEW-1..7` 与多项 Emby 兼容/锁序裁决），分 3 波实施：

### Wave 1：图片托管与资源预算、出站 SSRF/客户端加固与封面生成（提交 `d1fd5e4`，43 个文件）
- **图片渲染、磁盘预算、调度器与匿名读隔离**（`M4-P0-1` / `M4-P1-2` / `M4-P1-7` / `M4-P1-8` / `M4-P1-13` / `M4-P2-1` / `M4-P2-2` / `M4-NEW-4` / `M4-OPT-10`）：
  - 解耦源图上限（8192）与按需输出像素/工作内存预算（4096×2160 像素 / 64 MiB 溢出检查，保留 `8192×80` 与 4K Fill 兼容、拒绝 `8192×8192` OOM），在 `PreparedImageVariant::prepare` 与 `resize_dynamic_image` 双重守卫；
  - 新增 `RenderedDiskCacheBudget` 实时字节预留与 512 MiB 默认上限（保持 `rendered_image_disk_cache_bytes` 缺失 `None` / 损坏报错语义），匿名渲染可复用内存/磁盘缓存但不落盘（认证跟随者加入可升级落盘）；
  - `http_client.rs` + `artwork/remote.rs` 合并单次配置快照并在直连模式挂载 `.no_proxy()` + `ValidatingDnsResolver` 消除 DNS Rebinding TOCTOU；`serve.rs` 改用实时打开 FD `meta.len()` + `.take(len)` 消除陈旧 DB `size` 破帧；`GET /Genres/{name}/Images` 改纯只读 `SELECT` 且匿名读跳过尺寸回填；校验 13 种图片类型与 `index >= 0` 并拆分热/缺失目标缓存防洗空；`list_item_images` 切有界头解析与尺寸缓存；`ImageRenderScheduler` 拆分 `InternalValidation`/`Anonymous`/`Authenticated` 桶并加单桶/全局上限与在途渲染上限；远端图代理将上游 `401`/`403`/`407` 映射为 `502`；大载荷 Base64 与 SHA-256 下沉至 `spawn_blocking`。
- **元数据出站安全、流式上限、解码限流与客户端复用**（`M4-P1-1` / `M4-P1-6` / `M4-P2-5` / `M4-P2-9` / `M4-P2-11` / `M4-OPT-6`）：
  - `emby-core/src/outbound.rs` 新增统一 `OutboundPolicy`（默认 `PublicOnly`，显式 `AllowLoopbackForTests` 供测试 opt-in，零全局 `#[cfg(test)]` 放宽）、`is_public_ip` 与 `validate_public_http_url`；
  - `emby-metadata` 统一 `.redirect(Policy::none())`、直连 `ValidatingDnsResolver` 与受控逐跳重定向（跨源剥离敏感头、保留 CDN `http→https`），流式字节上限（JSON 8 MiB / TVDB login 64 KiB）与 4 MiB 单条缓存准入上限，类型化下载错误分类与凭据脱敏；TVDB 拒收空 token 并加按凭据隔离的登录退避；`IMAGE_DECODE_SEMAPHORE` 将 `OwnedSemaphorePermit` 移入 `spawn_blocking` 至解码结束；`ARTWORK_FLIGHTS` 按完整 URL SHA-256 安全单飞；Posterizarr 复用无密钥共享客户端按请求传 `x-api-key`。
- **封面生成与 `emby-cover-render`（保持 0 工作区依赖）**（`M4-P2-3` / `M4-P2-4` / `draw.rs` 长文本防护 / `M4-OPT-8` / `M4-OPT-9` / `M4-OPT-10`）：
  - 批刷取消传导至锁/信号量/候选读取（渲染许可与发布事务不中途丢弃），本地读图改 Unix `O_NONBLOCK` + 打开后 `fstat`；封顶合集候选分页步长与扫描总量；统一 Preview/Generate/SaveConfig 归一化配置与冻结副标题决策（保留持久化 Fail-Closed 解析）；渲染前后双重限制标题/副标题长度防 O(N²) 测量；`emby-cover-render` 切 SIMD `fast_image_resize::Resizer` 并去多余全图 RGBA 拷贝；候选有界并发预取保序消费 + 锁后提前跳过重检；字体 Base64 下沉 `spawn_blocking`。
- **预提交自审拦截 3 项阻断修复**：① `artwork/remote.rs` 统一委托 `validate_public_http_url` 补齐 `metadata.goog`/单标主机拦截并仅跟随 `301|302|303|307|308`；② `workers.rs` 修复 `ensure_seeded` 注册时序与双计竞态并将 `RenderedDiskReservation` 移入 `spawn_blocking` 防取消漂移（同步修复 `prune_rendered_image_cache` 并发 `NotFound`）；③ `scheduler.rs` 取消末等待者同步移除 `in_ring`/`ring` 防公平性倒挂与队列增长。
- **验证（M4 Wave 1）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；单元测试 416/416 全过（`emby-core` 71、`emby-cover-render` 27、`emby-metadata` 127、`emby-scraping` 71、`emby-app` `artwork` 28 + `cover_generator` 28 + `workers::tests` 19、`emby-api` `artwork` 46 + `cover_generator` 全过）；独立临时 PG 19.0 库 6 套集成（`images_test` / `cover_generator_test` / `resilience_test` / `posterizarr_test` / `scrape_governance_test` / `module4_metadata_images_test`）36/36 全过，自审复验 `images_test` + `cover_generator_test` + `module4_metadata_images_test` 14/14 全过。

### Wave 2：身份快照与字段锁、Bangumi S00/S01 隔离、演员锁序与元数据 Provider 正确性（提交 `4dea9ae`，24 个源码与测试文件）
- **身份一致性、字段锁、FillMissing、Bangumi S00-S01 与演员锁序**（`M4-NEW-3` / `M4-P1-9` / `M4-NEW-2` / `M4-NEW-5` / `M4-P1-10`）：
  - `bind_scraped_if_unchanged` / `attach_version_if_unchanged` / `apply_scraped_if_unchanged` 在远端元数据与抓图 I/O 后复核实体 ID、规范化 ProviderIds 与字段锁，并发手工编辑/识别时零写入回滚且不误结算新队列；
  - 修复 `MetadataLocks::RespectItem` 全 4 阶段语义（查源前屏蔽锁定 `ProviderIds` 冲突 NFO、禁迁带字段锁源实体、保留 DB 旧锁并合并 NFO 新锁、守 `ExternalUrls` 锁、NFO 回写按有效 DB 锁保护且不向磁盘写 DB 专有 `<lockedfields>`）；
  - `FillMissing` 追更模式守住非空 `Status`/`ProductionLocations`/`SortName`/`ExternalUrls`/合集字段；
  - `provider_bindings` 与 `user_data_key` 统一排除 `BangumiSeries` 及季级裸 `Bangumi` subject ID（保留 `subject:season` 坐标键），并在 Season 匹配、锁后核验、插入与迁移路径强制匹配有效季号，根治 Bangumi 特别篇（S00）与第一季（S01）实体与用户数据键合并；
  - 全链路移除 `"Official Website"` 出 `person_provider_ids`（仅入外链），`repo/people.rs` 与 `credits.rs` 统一「Tier 1 排序咨询锁 → Tier 2 人物行 → Tier 3 身份表」消除 AB-BA 死锁，主身份冲突回滚、补充身份跨人冲突告警跳过不触发 `23505`。
- **Metadata Providers 正确性与目录完整性**（`M4-P2-10` / `M4-P1-3` / `M4-NEW-7` / `M4-P1-4` / `M4-P2-6` / `M4-P2-7` / `M4-P2-8` / `M4-P2-11` / `M4-P2-15`）：
  - Bangumi 拆分全量目录遍历（提至 50 页，翻页耗尽/短页/总数漂移/超 20 季续集显式报错不截断覆写旧目录）与单集早退查找（保持 `ep > sort` 优先级）；`include_adult == true` 省略 `filter.nsfw`、`false` 传 `"nsfw": false`；数字单集 ID 刷新普通集不再臆造季号 1（仅 SP 返 0，正常集返 `None`）；
  - TVDB `get_images` 按 Movie/Series/Season 显式映射 v4 类型（丢未知类型与空白 URL）并归一化 ISO 639-3 语言；电影切 `?meta=translations`、跳过空白翻译、繁体优先 `zhtw -> zho -> eng`、季 `aired` 滤空、演职员稳定排序并设 50/10 上限；TMDB 过滤 `vote_average <= 0` 与 `runtime <= 0`；FanArt `"00"` 映射 `None`；TVDB/Bangumi 支持空名按 ID 手动搜索；季/集选图仅采信当前已验证 `TmdbSeries`（不盲信历史行且跨剧集不混父 TVDB ID）；BoxSet 手动刷新改用 `best_remote_image` 并尊重 `bypass_cache`。
- **预提交自审拦截 3 项阻断 + 4 项细节修复**：① `user_data_key.rs` + `insertion.rs` 同步按 `is_unique_binding` 过滤裸 `Bangumi` 季键防 NFO 重扫 `content_id` 碰撞；② `apply_scraped_if_unchanged` 区分 Step 4 抓图期并发手工识别与真正 `LockData`，防止误删新队列；③ `tvdb.rs` `Movie.characters`/`Series.characters`/`SeasonImageData.artwork` 改 `Option<Vec<_>>` 防 TVDB JSON `null` 反序列化失败；④ `lock_data`/`ordered_providers` 移至 `drop_conflicting_locked_nfo` 后计算、`migration.rs`/`insertion.rs` 传季号、跨剧集 `asset_ids` 隔离父 TVDB ID、补齐 `user_data_decoupling_test.rs` 7 处本地 mock 测试 `AllowLoopbackForTests`。
- **验证（M4 Wave 2）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；单元测试 355/355 全过（`emby-db` 136、`emby-metadata` 140、`emby-scraping` 78、`emby-app` 1）；独立临时 PG 19.0 库 4 套集成（`user_data_decoupling_test` / `scrape_governance_test` / `module4_metadata_images_test` / `seaorm_batch3_people_test`）43/43 全过。

### Wave 3：刮削队列治理、取消传播、演员监管运行时与任务级缓存（提交 `cbe26e7`，45 个源码、迁移、测试与文档文件）
- **取消传播、队列隔离与侧车路径持久化**（`M4-P1-5` / `M4-NEW-1` / `M4-NEW-6` / `M4-P1-11` / `M4-P1-12` / `M4-P2-12` / `M4-P2-13` / `M4-P2-14` / `M4-P2-16`）：
  - 全链路取消传播：`MetadataProvider::cancel_rx()` 统一暴露 5 大 Provider 取消信号至 `ArtworkDownload::fetch` 与 `refresh_collection_images`（接入 `download_image_with_policy_cancelable` 且不破坏 `user_data_decoupling_test` 入场后锁回报契约），`tmdb.rs` 补齐降级/补全循环取消、`posterizarr.rs` 升级结构化 `Cancelled`、`ws_sync.rs`/`execution.rs` 合并调用方取消与服务停机信号；
  - 新增最小前向迁移 `migrations/pg19/009_scrape_queue_replace_image_paths.sql`（同步 `docs/database/verify.sql`、SeaORM 实体与 443 列 `schema_tests.rs`），跨队列恢复与 `paths.rs` 重命名/拆离持久保留 watcher `replace_local_image_paths`；
  - `can_catch_up` 与 `list_recent_episodes_for_catch_up_page` 排除同类型活跃扫描队列项（`q.observed_type = media_entities.type`），`finish_catch_up_attempt` 绝不删减扫描队列行；
  - `POST /Items/Metadata/Reset` 按全局锁序原子清空刮削状态、`remote_episode_catalog` 与陈旧队列；手工编辑 `ProviderIds` 仅在行锁下确认可信绑定真实变更后清除 `needs_confirmation`；`service.manual()` 对锁定条目维持返回 `SkippedLocked`；
  - `metadata_scrape_queue` 在 `LIMIT` 前强制 `Series → Season → Episode` 排序并在 `resume.rs`/`next_due_delay_secs` 增加智能父剧集依赖守卫，按页刷新配置并修正 `scrape_counts` 统计口径；
  - 局部侧车读图按文件精准分类跳过 `NotFound`/空文件、包装瞬态 OS I/O 为可重试 `MetadataError::IoError`、保留权限错误为永久失败；`RemoteSearch/Apply` 在身份变更前设 2s 有界信号量等待（超时 503，保持 204 前身份已落库契约）；
  - 新增受服务监管的 `ActorEnrichmentRuntime`（由 `ScrapeService` 持有并在 `main.rs` 优雅停机排空），替换脱离监管的全局静态队列。
- **高 ROI 性能优化**（`M4-OPT-1` / `M4-OPT-2` / `M4-OPT-3` / `M4-OPT-4`）：
  - 以随 `ProviderBundle` 生命周期释放的有界 `TaskResponseCache`（`with_task_scoped_refresh()`）替换 `identify.rs`/`manual/refresh.rs`/`catch_up.rs` 盲目 `without_response_cache()`（零 `fresh_since`、零通用版本体系），避免百集剧集重复拉取整季 JSON；
  - 刮削与识别切换窄投影（`SCRAPE_ITEM_FIELDS` / `ROOT_REFRESH_ITEM_FIELDS` / `IDENTIFICATION_FIELDS`），`identify.rs` 500-ID 批量预加载并分阶段（Season→Episode）并发刷新；`catch_up` SQL 下推资格与 `locked_fields` 投影；`ProviderResponseCache` 全新键插入实现 O(1)。
- **预提交对抗自审拦截 3 项阻断 + 3 项优化修复**：① `ActorEnrichmentRuntime::default()` 持有内部保活发送端并把外部发送端关闭识别为已停机，根除空转自杀与 `JoinHandle` 泄漏；② `TmdbProvider::for_background_enrichment()` 脱离前台 `TaskResponseCache` 并恢复 24h 共享缓存，防止后台演员查询驱逐整季 JSON 或钉死 16 MiB 任务缓存；③ `local_artwork.rs` 将非跳过 I/O 错误统一包装为 `MetadataError::IoError`，确保 FUSE/CD2 `TimedOut` 走瞬态重试而非误删队列；④ 同步修复行锁下读取 `source_trusted_bindings`、catch-up 队列 `observed_type` 对齐、`identify.rs` 切 `IDENTIFICATION_FIELDS`；登记 M4 延后项至 [deferred-edge-cases.md](deferred-edge-cases.md)。
- **验证（M4 Wave 3）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`python3 -m unittest` 152/152、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；单元测试 517/517 全过（`emby-db` 142、`emby-metadata` 154、`emby-scraping` 88、`emby-app` 133）；独立临时 PG 19.0 库 `docs/database/verify.sql` + `target_schema_roundtrip`（443 列，`001..009` 幂等重放）1/1 + 5 套集成（`scrape_governance_test` 8、`module4_metadata_images_test` 6、`seaorm_foundation_test` 12、`user_data_decoupling_test` 24、`posterizarr_test` 4）54/54 全过。

### M4 收口（Codex 6.3 Astra Ultra Fast 提交复审闭环，31 个源码与测试文件）
针对 Codex 对 `d1fd5e4` / `4dea9ae` / `cbe26e7` 独立复审检出的全部 8 项 P1、8 项 P2 与 1 项 OPT（0 P0，`009` 迁移 0 缺陷）完成根因收口：
- **刮削身份、队列所有权、锁序与边界防护**（`M4-R-P1-01..03` / `M4-R-P1-05..08` / `M4-R-P2-05..08`）：
  - `ObservedScrapeIdentity` 补齐 `series_entity_id` / `parent_provider_ids` / `parent_index_number` / `index_number` / `index_number_end` 完整层级快照，并在 `bind_scraped_if_unchanged`、`attach_version_if_unchanged`、`apply_scraped_if_unchanged`、`settle_scrape_attempt`、`publish_scraped_image` 与 `replace_entity_images` 全链路行锁下原子校验；
  - 刮削结算改为单事务原子比对 `QueueRowSnapshot` + 实体身份快照与竞争队列归属（`QueueSettlement::Queued/Manual/CatchUp`），并跟踪合成层级合并后的 `TransferredScrapeQueue`（无竞争迁移 vs 并入已有队列），严禁在并发重识别/改名/新入队后误删新队列行；
  - `enqueue_scan_scrapes` 与 `merge_queued_metadata_item` 在同批路径变更时剥离旧路径侧车（`nfo_path`/`image_paths`/`replace_local_image_paths`），`publish_local_images` 在 `media_entities -> media_versions` 严锁序内原子校验版本归属与路径消除 TOCTOU；
  - `ActorEnrichmentRuntime` 升级为按 `entity_id` 串行化并尊重停机取消的受管工作器；`repo/people.rs` 人物身份写入全链路严守咨询锁序并阻断冲突覆盖；手工改 `ProviderIds` 仅在实际变更可信绑定后清理 `needs_confirmation`；`fill_posterizarr` 在 `asset_ids` 后立刻校验 `series_lookup_drifted`。
- **图片渲染、磁盘预算对账与元数据客户端加固**（`M4-R-P1-04` / `M4-R-P2-01..04` / `M4-R-OPT-01`）：
  - `RenderedDiskCacheBudget` 引入 `ReconcileWindow` 与 `record_file_removed` 零字节覆盖（防并发扫描与清理窗口双计/漏减）；`emby-api/src/artwork/{plan,render,serve}.rs` 与 `state/images.rs` 修复匿名/认证跟随者升级落盘竞争、尺寸校验与有界解码；`emby-metadata/{bangumi,images,provider/cache}.rs` 收口分页边界、重定向校验与缓存驱逐策略。
- **预提交对抗自审拦截 3 项阻断 + 2 项细节修复**：① `merge_queued_metadata_item` 路径变更时重置全部路径绑定侧车；② `publish_scraped_image` / `replace_entity_images` 接入 `ObservedScrapeIdentity` 事务内校验且 `fill_posterizarr` 提前检查 `series_lookup_drifted`；③ `publish_local_images` 事务内加 `media_versions FOR SHARE` 校验版本归属与实时路径并移除外置 TOCTOU 读；④ `workers.rs` `record_file_removed` 写入 `0` 字节记录；⑤ `apply_owned_queue_settlement` 在 `Manual(Some(_))` 缺失分支补齐竞争队列校验。
- **验证（M4 Closeout）**：`cargo fmt --all -- --check` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；单元测试 1,196/1,196 全过（`emby-app` 743、`emby-db` 153、`emby-metadata` 157、`emby-scraping` 93、`emby-api::artwork` 50）；独立临时 PG 19.0 库 9 套集成（`scrape_governance_test`、`module4_metadata_images_test`、`user_data_decoupling_test`、`seaorm_foundation_test`、`seaorm_batch2_test`、`images_test`、`cover_generator_test`、`posterizarr_test`、`seaorm_batch3_people_test`）73/73 全过。
- **M4 复审终极收口（Codex 6.3 Astra Ultra Fast 二轮核验 `9ca6823` 全部 13 项残余与新增问题闭环，18 个源码与测试文件）**：
  - `publish_local_images` 补齐 `ObservedScrapeIdentity` 校验并全链路透传队列 `observed_version_path`；Posterizarr 路径同步捕获 `parent_provider_ids` 快照；传统 NFO 裸 Bangumi subject ID 在 Season 路径不再与 `subject:season` 冲突或清空绑定；Bangumi 后续特别篇页 404 及缺失/零/负/非有限/溢出坐标返回显式 `BadGateway`（保留合法半集如 `1.5` 跳过），对齐 `catalog_for_replacement` 与 `episode_catalog.rs` 拒收 `episode_number <= 0`；
  - `scrape_tracked` 在 `_entity_guard` 下重读 `scrape_target` 并在早错前捕获身份快照，`settle_locked_attempt_tx` 无条件核验行锁下 `is_locked` / `needs_confirmation`；手工识别重定向前捕获队列归属避免误清另一实体 watcher 载荷；`scrape_tracking.rs` 禁止已过时/不匹配队列的 `ScrapeResult::Ok` 覆盖新失败/确认状态；`merge_queued_metadata_item` 仅在权威 `observed_version_path` 实际变更时重置侧车；写前校验可信电影坐标；落库后 NFO 导出失败告警不重放全量刮削；`bind_and_load_target` 仅在实际变更目录时置 `catalog_written` 并在漂移分支回传 `LockedAfterChange`；
  - `workers.rs` 引入 `InFlightRenderedRemoval` RAII 守卫与预扫注册根除并发清理/延迟注册双计与欠计漂移（补零 `sleep` 确定性回归测试）；在 `scrape_governance_test.rs` / `seaorm_batch2_test.rs` 补齐真实 PG19 并发结算、队列迁移与竞争队列集成回归。
  - **验证（M4 Final Polish）**：`cargo fmt --all -- --check` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings` 0 警告；单元测试 1,166/1,166 全过（`emby-app` 747、`emby-db` 165、`emby-metadata` 158、`emby-scraping` 96）；独立临时 PG 19.0 库 7 套集成 65/65 全过。
- **M4 三轮 Codex 核验全量收口（`465822a` 残余与字段锁重放回归清零，17 个源码、测试与文档文件）**：
  - 新增 `ScrapeResult::FieldLocked`，在 `settle_locked_attempt_tx` 内精准区分受字段锁保护的 `preserved_locked_target` 与全量 `is_locked` / `needs_confirmation`，彻底消除字段锁队列项无限立即重放回归，同时维持解锁后陈旧预守卫 `Locked` 结算的 Fail-Closed 拒绝；
  - `scraper/mod.rs` 在 `apply_scraped_if_unchanged` 提交后、进入 `refresh_related_metadata` 前立即置 `catalog_written = true`；
  - `bangumi.rs::classify_episode_number` 先校验显式 `ep`（负值/非有限/溢出立报 `Malformed`，仅 `None`/`0.0` 回退 `sort`），`append_catalog_entries` 对跨页重复坐标返回 `BadGateway`；
  - `identify.rs` + `apply_manual_identification_with_transfer` 保留无竞争纯元数据 A→B 迁移的队列所有权；`publish_local_images` 与 `write/paths.rs::lock_image_owners` 严守 `media_entities -> media_versions -> metadata_scrape_queue` 锁序并校验二级目录改名/摘除后的授权路径；`ObservedScrapeIdentity` 纳入 `EntityScrapeState` 堵住 `Manual(None)` 重绑定覆盖新终态失败的窗口；`scrape_governance_test.rs` 全面升级为基于 `pg_blocking_pids` 的零 `sleep` 真实 PG 锁交错回归；`P2-07`（落库后 NFO 导出瞬态失败不做全量重刮）作为刻意权衡登记为 `M4-DEFER-9`（[deferred-edge-cases.md](deferred-edge-cases.md)）。
  - **验证（M4 Final Closeout）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings` 0 警告；单元测试 420/420 全过（`emby-db` 164、`emby-metadata` 160、`emby-scraping` 96）；独立临时 PG 19.0 库 4 套集成（`scrape_governance_test`、`seaorm_batch2_test`、`user_data_decoupling_test`、`module4_metadata_images_test`）44/44 全过。**M4 全部彻底闭环。**

---

## 七、M5：浏览、发现、合集、播放列表、虚拟库与外部榜单

经 3 路专职审查 + 2 路 Skeptic + Codex 6.3 Astra Ultra 交叉复审（0 证伪，补采纳 4 项 `M5-NEW-1..4` 并严格保留 Option B 语义），分 2 波实施：

### Wave 1：直链/浏览/播放列表鉴权、外部榜单出站安全与本地化、持久化完整性与智能合集（64 个源码、迁移、测试与文档文件）
- **浏览与播放列表鉴权、缓存边界、分页上限与能力裁剪**（`M5-P1-1` / `M5-NEW-2` / `M5-P1-7` / `M5-NEW-4` / `M5-P2-13` / `M5-P1-2` / `M5-P1-4` / `M5-P1-5` / `M5-P2-3` / `M5-OPT-3` / `M5-P2-6`）：
  - `AdditionalParts` 解析目标 `user_id` 并统一走 `finalize_rows`（严格保持 Option B：`SimultaneousStreamLimit > 0` 脱敏 STRM，保留 `collapse_media_versions: false` 与多段排序）；`get_similar_items` 人员回退改用已解析 `user_id`；
  - `show_episodes_cache_key` 对受限条目级策略旁路 60s 编码缓存（保留无限制剧集页缓存契约），并纳入 `access.can_delete`；
  - 播放列表目标解析在 `targets` CTE 内联施加可见库与内容策略并统一返回隐蔽 404（消除 ID 存在性预言机）；`ordered_version_keys_orm` 在行锁后校验去重覆盖完整性（保留合法重复项）；拒绝 `Uuid::nil()` 所有者（400）并将不存在用户及并发删用户 `23503` 统一映射为 404；
  - `next_up_candidates.sql` / `next_up_series.sql` 增加命中部分索引 `idx_user_item_data_played` 的已播排除，保留 `MATERIALIZED` 计划与多集重叠优先级；
  - `/Items/Latest` 改为显式分组/非分组矩阵（保留 `tvshows + Movie + group_items=true => Series` 契约）；为 7 处浏览/发现接口补齐 handler 层安全上限（不修改 `effective_item_query_limit(None)`）；`/Persons` 统一支持 `SortBy=DateCreated` 并恢复省略 `Limit` 时的 `person_directory_page` 单飞合并；`UserAccessContext` 暴露 `can_delete` 经 `apply_viewer_capabilities` 统一裁剪媒体/祖先/`/Trailers` 的 `CanDelete` / `CanDownload`（保留合集/播放列表所有权语义）。
- **外部榜单出站安全、原子代理快照、本地化迁移 `010`、故障分类与放宽重刷**（`M5-P1-10` / `M5-NEW-1` / `M5-P2-17` / `M5-P1-11` / `M5-P2-16` / `M5-D8` / `M5-OPT-8` / `M5-P2-18` / `M5-P1-9` / `M5-D10`）：
  - `HttpClientSnapshot` 原子携带 `(client, has_proxy, proxy_url)`，直连模式挂载 `.no_proxy()` + 复用 `emby_core::outbound::is_public_ip` 的连接期 DNS 校验器，代理模式不挂公网解析器而保持逐跳与 TMDB 源钉住校验；移除生产 `trakt_api_base` 回环绕过并迁移集成测试至代理桩；全链路凭据脱敏并保留 `AppError` 状态码；
  - 新增前向迁移 `migrations/pg19/010_external_list_item_enriched_language.sql`（同步 `verify.sql`、SeaORM 实体与 444 列 `schema_tests.rs`），仅在 TMDB 富化实际成功提供本地化字段时记录 `enriched_language`，修复 Trakt/MDBList 二次同步把中文覆写回英文并支持语言切换重富化（保持 `xmin` 幂等）；
  - 区分瞬态/永久失败（富化 401/403/SSRF 立即熔断、连续 3 次瞬态熔断、支持 `cancel_rx` 协作取消），永久错误以 `[永久错误] ` 暂停定时自动重试并在配置/凭据/代理真实变更时跨重启清除；放宽 `collection_type`/`max_items` 保留旧快照即时本地重匹配且仅在启用自动刷新时标记待刷；强制 `PinnedItemIds` 仅允许 `Movie`/`Series`；外部榜单不可逆发布纳入 `jobs.run_owned`；`provider_from_str`/`output_mode_from_str` 改为 Fail-Closed。
- **显示偏好 Fail-Closed、智能合集所有权与批量删除/元数据清空**（`M5-P1-3` / `M5-P1-8` / `M5-P1-9` / `M5-OPT-4` / `M5-P2-8` / `M5-P2-9` / `M5-D6`）：
  - `DisplayPreferences` 在读写及行锁更新内严格校验容器 JSON 对象（保持 `TypedSettings` 缺失 `None` 与 `Some(Value::Null)` 语义及 `xmin` 不变），在双写路径施加 64 条目 / 128 键 / 256B-4096B / 64 KiB 聚合上限且校验失败原子不改原对象；
  - 智能合集编辑前一次获取 `lock_and_load`，解耦规则 `updated_at` 与同步 `last_synced_at`（保留跨进程陈旧发布冲突校验），不可逆变更纳入 `jobs.run_owned`，扫描后置按受影响物理库剪枝并批末单次受管失效；
  - `POST /Items/Delete` 校验 JSON 形态并支持多 ID 全量去重/父子级联预检后再执行删除；`POST /Items/{id}` 支持可空标量字段显式清空（重算 `search_text`/`pinyin_sort_name`，保持列表/对象 `null`=忽略）并切单调 `NEXT_MODIFIED`；`update_manual_metadata` 在行锁下拒绝修改 `smart`/`external` 托管合集。
- **预提交对抗自审拦截 6 项阻断与优化修复**：① `save_collection` 转换采纳合集按 `(min_id, max_id)` 严升序加锁根除 AB-BA 死锁；② `BatchInvalidationGuard` 升级 `SeqCst` Dekker 原子交接并为定时任务 `refresh_all_smart_collections` 接入 `jobs.run_owned` 防取消丢缓存失效；③ `ExternalListValidatingDnsResolver` 将 `lookup_host` 瞬态 DNS 错误与 `HostUnreachable`/`NetworkUnreachable` 归类为 `Transient` 防单次 DNS 抖动永久停刷；④ `configuration.rs` 仅在归一化 `http_proxy`/`tmdb_api_key` 实际变更时清除永久失败标记并记录 DB 告警，将内存失败凭据记录移入 `run_owned` 提交后并限制上限；⑤ 禁用/手动外部榜单放宽不置 `pending`；⑥ 同步修正 `http_sql.rs` 缺失本地文件 `live.m3u8`/`main.m3u8` 对齐 M2 404 契约与 `seaorm_batch2_curation_test.rs` 托管合集拒改断言。
- **验证（M5 Wave 1）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -- -D warnings` 0 警告；单元测试 1,265/1,265 全过（`emby-db` 149、`emby-catalog` 79、`emby-app` 740、`emby-api` 297）；独立临时 PG 19.0 库 `docs/database/verify.sql` + `target_schema_roundtrip`（444 列，`001..010` 幂等重放）1/1 + 12 套集成（`access_policy_test` 7、`external_lists_test` 9、`virtual_libraries_test` 9、`seaorm_batch2_curation_test` 1、`seaorm_batch2_test` 6、`system_test` 13、`high_value_contracts_test` 6、`search_and_index_regression_test` 13、`items_test` 34、`library_test` 29、`storage_cache_hardening_test` 4、`seaorm_batch3_lookup_hierarchy_test` 2）133/133 全过。

### Wave 2：合集/外部榜单作用域与筛选、有界虚拟库 CTE 分离、发现/分类修复与 SQL/海报缓存优化（35 个源码与测试文件）
- **合集、播放列表、外部榜单作用域、直查鉴权与虚拟海报受管缓存**（`M5-P1-12` / `M5-P2-7` / `M5-P2-10` / `M5-P2-12` / `M5-P2-15` / `M5-NEW-3` / `M5-D4` / `M5-D11` / `M5-OPT-7`）：
  - `repo/collections.rs` `member_entity()` 统一施加 `external_source_scope_guard()`（区分 `all_visible` 与空 `selected` 源），`charts/access.rs` 向 `browse_page` 传收敛 `&visible`，`catalog/collections.rs` + `boxsets.rs` 统一 `CollectionChildScope` 在静态回退路径仍约束 `query.library_ids`；`has_requested_member` 对 `ListItemIds` 先施加可见库与策略 ACL 再匹配 `content_id`；
  - `IncludeItemTypes=Playlist` 切换完整 `BaseItemDto` 投影与 `ListItemIds`/父级/元数据筛选；混合 `Ids=` BoxSet 分支接入父级作用域与 `force_empty`（保留 `boxsets` 视图例外与 `client_compat_test` 契约）；解耦 `actor_is_admin` 与 SQL `bypass_user_scope`（严禁用户视角开启 SQL 绕过，全局手动合集正确投影 `CanDelete: true`、托管合集保持 `false`）；拼音排序 `NameStartsWith=#` 对齐 `LEFT(sort_key, 1) !~ '^[a-z]$'`；
  - 外部榜单虚拟条目详情与海报直查统一校验有效排序榜单窗口并拒绝已本地匹配的陈旧虚拟 ID（含管理员）；`SortKey::Random` 每次请求仅算一次种子；外部榜单筛选补齐全部支持项（本地条目经 SQL 权威求交、虚拟条目对媒体/文件/演职员条件 Fail-Closed）且严格在有界榜单窗口之后计数分页；
  - 外部榜单虚拟海报在 ACL 之后接入 `ExternalArtworkCache`（独立目录 `cache_dir/external-artwork`、24h TTL、256 MiB 上限、`remote_image_download_lock` 单飞、`jobs.run_owned` + `TempFileGuard` 原子落盘、接入统一缩放/ETag/304/`nosniff` 流水线）。
- **有界虚拟库固定池分离、发现/分类修复与 SQL 优化**（`M5-P2-11` / `M5-P2-1` / `M5-P2-2` / `M5-P2-4` / `M5-P2-5` / `M5-P2-14` / `M5-OPT-1` / `M5-OPT-2` / `M5-OPT-5` / `M5-OPT-6`）：
  - 有界虚拟库（`max_pool_items.is_some()`）拆分为 Stage 1 `bounded_pool`（物理源 + ACL + 规则/置顶 + 虚拟库自身排序 + `LIMIT max_pool_items`）与 Stage 2 客户端筛选/排序/计数（同步修正 `Limit=0` 口味推荐过滤加载与 `seaorm_batch3_query_test` 契约）；
  - `/Shows/{Upcoming,Missing}` 优先解析物理/虚拟库 `ParentId` 并限制虚拟库至匹配剧集实体；统一在 `emby-db` 与 `emby-app` 边界裁剪 `name_contains`；首页 `"resume"` 聚合展示物理视图与展示虚拟视图可播实体（严格不越出 `visible_library_ids`）；`/Items/Prefixes` 非拼音补 `NULLIF(BTRIM(sort_name), '')` 且 `IncludeItemTypes=,` 归一化为 `None`；虚拟库自动物理源统一按 `collection_type` 过滤（含 `covers/mod.rs`、`roots.rs`、`rules.rs`）；
  - `json_facet_source` 无父级时直查 `media_entities` 并收窄 `GenreIds` 哈希回退作用域；`find_similar_items` SQL 内短路空 `genres`；`can_use_entity_primary_version_fast_path` 仅对严格证明等价的纯电影无上限实体规则放行并保持 `primary_version_id` 决胜一致；无上限纯规则虚拟库通过 SQL 半连接下推至 `resume` / `parent` / `episode_catalog` / `views`（带词法感知占位符偏移）。
- **预提交对抗自审拦截 2 项阻断 + 3 项细节修复**：① `ExternalArtworkCache` 将 `rename -> metadata -> prune -> remove_many -> insert` 统一纳入 `prune_lock` 临界区根除并发淘汰幻影索引与 `ENOENT`；② 补齐 `emby-catalog/src/covers/mod.rs:186` 自动物理源类型过滤；③ `shift_pg_placeholders_impl` 增加左标识符边界与 `--`/`/* */` 注释跳过、`build_bounded_pool_stage1_query` 防止 `has_explicit_client_sort` 时回退客户端排序、`resolve_genre_names_by_ids` 精确追踪未解哈希 ID 与 `query.library_ids`。
- **验证（M5 Wave 2）**：`cargo fmt --all -- --check` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings` 0 警告；单元测试 1,299/1,299 全过（`emby-db` 165、`emby-catalog` 85、`emby-app` 747、`emby-api` 302）；独立临时 PG 19.0 库 9+ 套集成（`external_lists_test`、`virtual_libraries_test`、`items_test`、`access_policy_test`、`client_compat_test`、`search_and_index_regression_test`、`seaorm_batch3_query_test`、`seaorm_batch2_curation_test`、`images_test`、`module4_metadata_images_test`、`cover_generator_test`）90/90 全过，自审复验 25/25 全过。

### Wave 3：共享生成封面受众安全与统一副标题解析
- **共享生成封面受众与交付校验**（`M5-P1-6`）
  - 物理库、规则库、外部榜单与共享合集按可访问受众求交，私有合集按所有者选图。策略解析支持 `EnableAllFolders`、`EnabledFolders`、`MaxParentalRating`、`BlockedTags`、`IsTagBlockingModeInclusive`、`BlockUnratedItems` 和 `IsDisabled`。出现不支持的 `AllowedTags` 或 `EnabledVirtualLibraries` 即报验证错误。没有启用的非管理员账户时，允许管理员生成和查看海报封面，匿名请求只可读取有明确空贡献者记录的装饰性生成封面。
  - 实体自身的条件可合并策略查询。涉及剧集分辨率、HDR、时长、个人观看状态或有上限的排序池时，按用户分别判断父实体，再对结果求交。无上限规则即使含置顶项也只按请求的贡献者实体 ID 复核，在来源和权限范围内判断置顶或规则命中。候选生成在 SQL 内排序分页。有上限的池先定排名再查成员。
  - 外部榜单虚拟库与已同步且展示缺失项的外部合集，在生成时逐个受众调用 `charts::cover_versions`，交付与发布在同一事务内按受众批量匹配，沿用榜单窗口、置顶、内容去重、缺失项占位与数量上限。同步前及仅展示本地内容的合集使用已提交的 `collection_items`。
  - `emby-cover-render` 保持零工作区依赖。`used_poster_indices()` 返回实际绘制或参与自动取色的原输入下标并集。配置按每个目标的存活 Primary 标签保存最多 64 条证据，每条最多 9 个不同的正实体 ID。显式空数组表示装饰图，旧标签缺失证据时拒绝交付，显式 null、重复键和非法证据均拒绝载入。发布时按替换后的所有 Primary 槽位清理失效记录。
  - GET、HEAD 和图片列表对所有 Primary 下标在同一只读可重复读事务中读取图片、配置、目标、策略、成员和贡献者。拒绝时单图返回 404，列表仅移除对应行。浏览、媒体库和合集投影批量去除不可见的 Primary 标签。生成图原图及变体的 200、304 和 HEAD 均设 `Cache-Control: private, no-cache`，并按 `X-Emby-Token`、`X-Emby-Authorization`、`Authorization` 区分缓存。带标签的普通图片维持原缓存策略。
  - 只读事务结束后仅为已认证请求的失效 Primary/0 触发自动修复。每目标互斥，最多同时运行 4 个完整修复任务，渲染另限 2 个。先在事务外暂存不可变内容寻址文件，取得设置和目标行锁后在发布事务内复核贡献者。失效时回滚，提交或回滚后立即释放配置互斥锁。跳过或失败时共享文件留给宽限期回收，缓存失效与旧路径清理均在锁外执行。
- **封面生成器与前端一致的统一默认副标题解析**（`M8-P1-4`）：
  - 统一 `crates/emby-app/src/cover_generator/{render,settings,targets,config}.rs` 围绕 `default_target_subtitle(default_name, kind)` 解析默认副标题，显式保留空字符串清空语义并拦截空白标题覆写，确保“自定义标题 + 清空副标题”在预览、即时生成与后续批量生成之间完全一致。
- **本轮回归覆盖**：在现有 PG19 用例中加入换序与压缩、并发变更、发布锁、缓存与浏览标签、榜单占位、剧集与置顶、管理员和匿名访问场景；单元用例覆盖证据解析、策略拒绝、渲染下标、修复并发与 SQL 范围。
- **M5 Wave 1+2 复审收口（Codex 6.3 Astra Ultra Fast 20 项全量闭环：5 P1 · 12 P2 · 3 OPT）**：
  - 外部榜单：`enriched_language` 仅在 TMDB 实际提供本地化标题与简介后才落盘（不因仅拉到海报污染文本 provenance）；新增 `emby-db/src/repo/external_lists/recovery.rs` 将永久 TMDB 富化失败、Trakt 失败凭据指纹与每榜 404 项 miss 摘要持久化至 `settings` 表（零新迁移），随凭据/代理真实变更在事务内自动重置；严格白名单化瞬态错误（未知 JSON 错误信封/状态码/DNS 报错默认永久错误）；非源/凭据编辑不再误重启永久失败列表；不确定 DB 提交报错一律失效缓存同时保留幂等无变更重放的 `media_read_cache_epoch` 稳定；
  - 智能合集与偏好：采纳升序换锁重入后及 PostgreSQL `FOR UPDATE` 行锁内比对预期虚拟库定义防并发编辑丢失；编辑发布在 `lock_current_rule()` 下同步校验 `last_synced_at` 与成员快照防覆盖跨进程更新；`DisplayPreferences` 在 `lookup()`、编辑闭包前及子树校验中全量施加 Fail-Closed 校验；
  - 浏览、外榜过滤、海报缓存与 SQL 优化：全路由统一透传运行态 `enable_pinyin_sort` 至有界虚拟库 Stage 1；首页 Resume 显式 `limit` 上限收口至 `1000`；外榜首映日期过滤取消伪造 `YYYY-01-01`（纯年份按日历年 Fail-Closed）；外榜标签过滤保留有效首尾空白；外榜虚拟海报切内容寻址路径并把冷缓存磁盘读/哈希纳入单飞锁与并发许可，测试以确定性 `poll!`/`Notify` 替换 `yield_now()`；播放列表 `ListItemIds` 筛选与 `ChildCount` 批量下推 SQL；混合数字与哈希 `GenreIds` 排除已解析数字 ID；6 项无上限虚拟库分类/前缀 SQL 下推函数全量接入生产路径。
- **验证（M5 最终收口）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings` 0 警告；单元测试 1,429/1,429 全过（`emby-cover-render` 28、`emby-db` 179、`emby-catalog` 90、`emby-app` 827、`emby-api` 305）；独立临时 PG 19.0 库 11 套集成（`cover_generator_test`、`images_test`、`access_policy_test`、`external_lists_test` 9/9、`virtual_libraries_test`、`items_test`、`seaorm_batch2_curation_test`、`seaorm_batch2_test`、`seaorm_batch3_people_test`、`seaorm_batch3_taxonomy_test`、`seaorm_batch3_query_test`）92/92 全过。**M5 全部彻底闭环。**

---

## 八、M8：Admin UI 前端安全、状态机与媒体库并发保护

- **请求路径、认证代际与会话安全**（`M8-P1-1` / `Deferred-5` / `M8-NEW-4`）：
  - 新增 `admin-ui/src/lib/{urls,httpError,socket,storage,libraryOptions}.ts`，全量移除 `allowSlash` 豁免并在发包前严格校验完整解码路径段（拒收 `/`、`\`、`.`、`..`、控制字符）；
  - `api.ts` 在 `fetch()` 返回后、解析错误体 `responseError(res)` 前后均执行 `assertCurrent(generation)`；`MetadataManagerPage.tsx` 与 `concurrency.ts` 绑定启动批次的认证代际，登录身份切换即刻中止出队，严禁跨账号续发写请求；
  - `ApiKeysPage.tsx` 分离吊销变更所有权与列表读取序号，标签页切换回前台不再掩盖已吊销密钥的清理与刷新。
- **媒体库配置 Fail-Closed 与无版本号行锁并发冲突校验**（`M8-NEW-1` / `M8-NEW-2`）：
  - 前端将持久化快照校验与显式草稿清空语义分离，拒收已持久化的 `null` 删除保护字段与空白哨兵文件名；新建媒体库省略 `TypeOptions` 直至显式配置，编辑单项图像上限按 `Type` 合并并保留未知属性及服务端默认 provider（含剧集 `Image Capture`）；
  - `LibrariesPage.tsx` / `api.ts` 提交 `POST /Library/VirtualFolders/LibraryOptions` 时携带去 `PathInfos` 的 `ExpectedLibraryOptions` 快照，遇 HTTP `409` 拒绝静默覆盖并刷新最新配置待管理员复核；后端 `crates/emby-app/src/library_admin/folders.rs` 在 `FOR UPDATE` 行锁内原子比对当前有效视图快照与 `ExpectedLibraryOptions`（无通用版本号字段，保持 Emby 客户端向后兼容，非法形态 Fail-Closed 报错）。
- **备份/恢复、Scrobble、日志滚动、批量编辑、WebSocket 与轮询状态机**（`M8-P1-4` / `M8-P1-6` / `M8-P2-3` / `M8-P2-4` / `M8-NEW-6` / `M8-NEW-7` / `M8-OPT-2`）：
  - 新增 `admin-ui/src/pages/useBackupMonitor.ts`：备份按 `Operation + StartedAt` 匹配（兼容启动时 `BackupName: null` 到成功填充文件名的完整周期），恢复保留文件名匹配；提交恢复 POST 前即登记恢复意图并锁写其他设置页、对模糊响应走状态 GET 对账不重发 POST，先分类终态再决定是否清空草稿（确认恢复前校验失败保留未保存草稿）；
  - `ScrobbleProviderPage.tsx` 记录重授权前已有绑定状态，拒绝把旧账号误判为新授权成功；`LogsPage.tsx` / `logsLogic.ts` 区分跟随活跃日志与主动浏览历史文件，跨 UTC 午夜自动切向新日志文件并做有界目录复查；`MetadataManagerPage.tsx` 跨筛选与重试保留按 ID 维度的未决结果；`MediaPage.tsx` WS 重连对账期间保留待完成刷新 ID 直至事件或超时；`PosterizarrPage.tsx` 保存成功后显式 `refresh(true)` 恢复暂停的轮询并仅在权威读取成功后清除轮询报错；`coverGeneratorLogic.ts` 与后端 M5 Wave 3 统一默认副标题解析保持一致。
- **验证（M8）**：Codex 6.3 Astra Ultra Fast 预合入审查 17 项（4 P1 · 13 P2）全部闭环；`admin-ui` `tsc --noEmit` 0 错误、`npm test` 153/153 全过、工作树 Chromium `npm run test:browser` 32/32 全过、`vite build` 1.24s 通过（不污染 `web/`）；Rust `fmt` / `check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy -p emby-app --all-targets --locked -j 3 -- -D warnings` 0 警告、`library_admin` 单元测试 25/25 全过、独立临时 PG 19.0 `library_test` 29/29 全过。

---

## 九、M7：Emby 迁移全链路原子性、锁序与性能优化

经多角度对抗审查 + Codex 6.3 Astra Ultra 交叉复审 + Codex 6.3 Astra Ultra Fast 预合入深度审计（全部 22 项：14 P1 · 8 P2 彻底闭环，38 个源码与测试文件）：
- **事务内身份校验、层级原子提交与锁保护**（`M7-#1..#10` / `M7-#13` / `M7-#15` / `M7-#16`）：
  - 新增 `apply_imported_checked` / `insert_migrated_checked`：在事务行锁内完整校验物理版本归属、媒体库、物理标记、路径、类型、实体及父级后再写元数据、技术信息与章节；在事务内按锁过滤后计算有效剧集跨度，拒绝删除受保护的 `ProviderIds` 绑定；将季编号、同辈 content key 更新与子集写入合入单事务，提交后再发布层级映射；
  - 每次迁移写入返回权威 `post_bind_snapshot` 并沿文件夹定稿、图片发布与延迟加锁全链路透传（并在 Series 定稿升级/重定向时同步更新 `committed_folders` 与 `LockPlans` 下子集快照）；独立建模附件处置标记，禁止版本附加触发整实体加锁；受保护 `Cast` 缺失/未解析时拒绝冻结合并（保留显式 `People: []` 合法清空）；
  - 合集重导在排他行锁下读取 `is_locked` 返回 `PreservedLocked`，并在图片发布与采纳加锁事务内复验源身份、provider 绑定、修改时间与未锁状态；用显式 `unresolved_after_lock` 代替去重后计数；
  - 图片发布改为按精确槽位比对观察到的 `(path, tag)`（支持不同索引共享同内容章节缩略图且拒绝覆盖管理员新上传本地海报）；`emby-metadata/src/images.rs` 在写锁守卫下按内容字节校验并原子替换同长度损坏文件；人物肖像/缺失清理/简介更新全链路带 `person_id` CAS 谓词；按实体维度独立追踪失败与延迟加锁，避免单条失败压制无关成功实体的锁保护。
- **文件系统边界、活跃导入互斥、用户锁钉与查询优化**（`M7-#11` / `M7-#12` / `M7-#14` / `M7-#17..#22`）：
  - 根目录及子目录逐段实时 `symlink_metadata` 探测（`NotFound`/`NotADirectory` 准确映射为 `LibraryPathMissing`），仅允许叶节点常规文件符号链接；
  - 导入准入与 `library_admin/folders.rs` / `indexing/mod.rs` 删除所有权协同，活跃导入期间拒绝管理员删库/删路径并守护实时删除；
  - 播放列表与历史回填在事务内先解内容再 `pin_users_ordered` 校验完整用户集后写入；用户导入 `23505` 冲突恢复严格限定于 `users_name_key` / `idx_users_name_lower_unique` / `users_source_identity_unique`；终态对账对模糊提交后的 0 行更新先核验再发广播；
  - 任务历史下推 SQL 有界排序分页与 UUID 直查对账；物理目标发现替换为单次库级批量路径投影消除稀疏 ID N+1；已解析人物通过类型化内部结构直接钉住 `(person_id, identity_key)`，消除冗余 stub 重复查写。
- **验证（M7）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings` 0 警告；单元测试 427/427 全过（`emby-db` 164、`emby-metadata` 160、`emby-app::emby_migration` 91、`emby-api::emby_migration` 12）；独立临时 PG 19.0 库 4 套集成（`emby_migration_test` 52、`storage_cache_hardening_test`、`user_data_decoupling_test`、`seaorm_batch3_people_test`）85/85 全过。

---

## 十、M6：系统任务、备份恢复、Webhook、Scrobble 与运行时停机治理

经多角度对抗审查 + Codex 6.3 Astra Ultra 交叉复审 + Codex 6.3 Astra Ultra Fast 预合入双波审计（全部 19 项：9 P1 · 10 P2 彻底闭环，68 个源码、依赖、前端与测试文件）：
- **维护准入、优雅停机、数据库端点钉住与真 TLS 等价**（`M6-#1..#5` / `M6-#8` / `M6-#9` / `M6-#17`）：
  - `JobRuntime` 新增原子 `try_track_job`、`try_acquire_maintenance_lease` 与单次 OAuth 关键交换排空注册表（`try_begin_critical_exchange` / `close_critical_exchanges` / `drain_critical_exchanges`）；分离式渲染落盘、Scrobble 派发器与启动搜索回填全部纳入维护准入与停机排空；`main.rs` 彻底移除调度器超时 `.abort()`，改为保留所有权直至当前 DB 操作与事务结算完成，停机/`exec()` 前强制排空全部单次 OAuth 交换；预关库 worker panic 进入受管恢复/受控重启转换同时维持 HTTP 503 Fail-Closed；
  - 备份/恢复在进入维护前解析并校验单一 TCP 地址，显式透传 `hostaddr` 至 `pg_dump` / `psql` / 重置与验库重连同时保留原始 `host` 供 TLS 主机名/SNI 校验；在工作区 `Cargo.toml` 为 `sqlx` 启用 `tls-rustls-ring-native-roots`（`Cargo.lock` 仅增 3 行内部边），实现 SQLx 与 libpq 真实 TLS 模式等价；备份归档改为直读校验文件描述符流式压缩（消除整目录 staging 复制）。
- **认证/WebSocket、配置不确定提交、调度器、Webhook 与 Scrobble 加固**（`M6-#6` / `M6-#7` / `M6-#10..#16` / `M6-#18` / `M6-#19`）：
  - `/socket` 在首帧心跳与所有会话/全局/管理员广播分发前校验注册有效性（拆分为 `dispatch_socket_event` / `handle_client_frame` 严守认知复杂度限制）；配置与 Webhook 在不确定 DB 提交结果（丢失 ACK）下于受管串行锁内立即失效并从存储对账（网络信任变更与已发布运行态快照对比，CSV 尾部空段 Fail-Closed 拒收）；
  - 调度器分离显式改期通知与结算通知，抑制确认回滚失败的自我唤醒；启动搜索索引回填共享 `search_index_rebuild_running` RAII 守卫、批次间响应取消并在部分写入后失效缓存；
  - Scrobble 保留已被认领的 OAuth 流程避免并发过期轮询销毁有效凭证；凭据回执 `action` 走显式白名单并独立限长脱敏；分页与嵌套剧集 50k 上限下推至有界流式 `serde::de::Visitor` 反序列化期；部分回填拆分为独立 watched 与 playback-progress 追踪避免重复写入；
  - `environment.rs` 目录遍历切入有界 `spawn_blocking`；`activity.rs` 缓存并失效管理 `ui_culture`；`workers.rs` 日常维护清理复用单条非事务连接；`admin-ui`（`LogsPage.tsx` / `logsLogic.ts` / `api.ts`）接入后端单趟 `Tail=true&Limit=N` 日志尾部接口（闭合 `M8-Deferred #3`）；Wave 1+2 全量新增测试零 `.unwrap()`/`.expect()`。
- **验证（M6）**：`cargo fmt --all` 0 差异、`check-arch-boundaries` / `check-runtime-guards` 0 违规、`cargo clippy --workspace --all-targets --locked -j 2 -- -D warnings` 0 警告；`admin-ui` `tsc --noEmit` 0 错误、`npm test` 153/153 全过；Rust 单元与服务端测试 1,450/1,450 全过（`emby-core` 72、`emby-db` 173、`emby-app` 813、`emby-api` 305、`linlang-server` 87）；独立临时 PG 19.0 库（隔离容器配齐 `postgresql-client-19` 19.0）`emby-app::tasks::pg19` 50/50 + 5 套集成（`backup_test` 3、`scrobble_test`、`webhooks_test`、`system_test`、`auth_test`）55/55 全过。

---

## 十一、第二轮：全量源码独立深度审计与高 ROI 结构精简（M1–M8）

在第一轮 M1–M8 全部收口后（基线 `876c409`），针对**当前代码本体**（非 diff、不钻牛角尖）按模块逐一派发独立 Codex 6.3 Astra Ultra Fast 只读深度审计（含专项架构精简与可读性审计），并对全部检出项执行源码与 Emby 协议兼容性的独立二次核验（double-check），逐模块落地修复、结构拆解与测试回归：

| 模块 | 提交 | 核心缺陷修复 | 高 ROI 结构精简与可读性优化 |
|---|---|---|---|
| **M1** 认证、会话与 WebSocket | `9ee6fe2` | 轨道偏好落库与隔离加固；`sessions.capabilities->'LinlangSessionState'->'PlaybackActivityAtMs'` 播放活跃度防陈旧（零迁移）；同会话最多 8 路并发 WebSocket 标签页；WS 帧缓冲提至 1 MiB 兼顾有界快照截断；严格保留 Emby `SupportsRemoteControl` + `/Command` HTTP 204 兼容并增补非破坏性 `HasActiveWebSocket` / `X-Linlang-Command-Delivered` | 抽离 `crates/emby-app/src/authentication/revocation.rs` 统一令牌/会话/设备吊销与认证辅助逻辑 |
| **M2** 播放、转码、直链与 CloudDrive2 | `911d1c3` | `open_media_for_delivery` 根路径授权前置于直链发放；本地播放列表扩展名/魔数头拒收与 FFmpeg `-format_whitelist`/`-protocol_whitelist`；HLS 字幕/Stop 清理/陈旧 TTL 重连/字幕子进程回收；渐进式封装编解码器元组校正；CloudDrive 无锁 `watch` 令牌刷新与永久查找错误精确抑制；播放统计重启用快照对账（延续 Option B 与 `emby-clouddrive` 0 工作区依赖） | 收敛交付、转码计划与播放信息重复分支（`M2-1`、`M2-3`–`M2-6`） |
| **M4** 刮削、元数据与图片托管 | `911d1c3` | 本地图片与侧车切换防符号链接打开 FD + 魔数头校验（`emby-metadata/src/images/verified.rs`、`emby-api/src/artwork/serve/local.rs`）；NFO 字段锁别名补齐 `outline`/`description`/`certification`/`contentrating`/`releasedate`/`writer`；`resume.rs` 永久 DB 错误单条隔离；手工刷新 `metadata_only` 队列结算保护与 `local_cancel_rx`/`cancel_rx` 职责分离；下载前槽位 CAS、无 provider NFO 演职员复用、纯图 provider 判定、持久化刮削选项 Fail-Closed 与有界挂载探测截止时间 | 拆分 `tmdb/{mapping,schema}.rs`、`scraper/sources/persisted.rs` 与 `artwork/serve/local.rs`，合并重复本地/远端校验逻辑（`M4-1`、`M4-3`–`M4-6`） |
| **M8** Admin UI 管理端与 CloudDrive 配置 | `44e71ee` | 全量修复 12 项缺陷（`A01`–`A12`）：CloudDrive `ExpectedOrigin` 源站绑定防跨源错发凭据（含 `emby-dto`/`emby-app` 409 冲突保护，无通用版本号）；移除 `location.state.parentPreview` 改为会话隔离内存预览；数值输入 Fail-Closed 禁静默截断；批量封面覆盖同意单次消费；备份/恢复判别式状态机（修复 503 拒收死锁）；查询所有权快照防过期行残留；智能规则/外榜结构化列表编辑器与严格置顶 ID 校验；Webhook 不可见作用域暴露；定时任务保留 `MaxRuntimeTicks`；Scrobble 脏表单保护；播放列表跨页选中对账；Emby 迁移游标分页历史 | 拆解超大单文件：`api.ts`（1,702→30 行门面 + `clients/`/`models/`）、`ServerSettingsPage.tsx`（1,011→81 行）、`ItemDetailModal.tsx`（1,034→147 行）、`MediaPage.tsx`（1,099→155 行）、`MetadataManagerPage.tsx`（951→65 行），并抽离 `useEmbyImportJobs` / `usePaginatedQuery` / `useScrobbleDeviceFlow` / `useCoverPreview` |
| **M3** 扫描、监控与入库 | `0a887bf` | 全量修复 11 项缺陷（`P0-1`–`P2-1`）：全量对账删除前有界并发 `NotFound` 实测确认；`Linlang*` 删除保护键严格 Fail-Closed 校验（保留标准 Emby 兼容键）；父目录删除全链路尊重待决重命名保护；实时重命名 4 态分类与行锁下配置根授权；watcher `(dev, ino)` 身份监控检测静默重挂；饱和队列升级库级恢复扫（闭合原 `M3-DEFER-16`）；单文件移动重算自动 `source_group`；严格落实 `EnableMultiVersionByFiles`（`FOR KEY SHARE` 不阻塞并发库设置更新）；规范化 `CollectionType` 大小写；永久 DB/FS 错误停止 watcher 死循环重试；不完整扫描准确上报任务失败 | 拆解 8,312 行 `crates/emby-app/src/indexing/mod.rs` 为 7 个生产子模块 + 7 个测试子模块，拆解 2,983 行 `crates/emby-scanner/src/watcher.rs` 为 7 个 `watcher/*.rs` 子模块，统一 `ingestion.rs` TV/非 TV 发现流水线并去重目录删除分支 |
| **M5** 浏览、发现、合集与封面 | `97c4640` | 全量修复 12 项缺陷（`M5-BUG-01`–`12`）：`user_policy.rs` 对已知安全键大小写/空白冲突 Fail-Closed（保留标准 Emby 兼容键）；外榜分页预算耗尽拒绝部分覆盖；HTTP 浏览入口施加 100k `Limit=None` 保护（保持 `emby-db` 内部契约不变）；推荐与 Next Up 无上限虚拟规则下推 SQL 并限定规则命中版本；外榜 `max_items`/`auto_refresh_hours` 严格校验与坏凭据记录隔离；无周期随机有界虚拟库确定性库级种子；拼音排序穿透封面验证；`AdditionalParts` 键集分页（闭合原 `M5-DEFER-1`）；合集与物理库封面候选 SQL 有界采样与 `offset` 修正；封面信号量仅包裹 CPU 渲染且本地读图限时防挂死 | 合并 `QueryPlan` 谓词/连接计算、拆分 `execute_items_query` 移除认知复杂度豁免、统一 `external_lists/charts.rs` 榜单加载、收敛 `TaxonomyScope` 并保留全部 20 处历史签名、共享 `prepare_rule_query` 与智能合集发布流程 |
| **M7** Emby 迁移 | `4804ec8` | 全量修复 8 项缺陷（`B1`–`B8`）：多集文件解析统一排除单集直连 provider ID 恢复观看状态与容器成员；物理版本 `LinlangEmbyImport` 持久化至 `media_versions.extra_data`（同时保留 `media_entities.extra_data` 兼容旧测试与合成层级，并修复历史冲突更新 `COALESCE` 覆盖）；多版本 `PendingLock::compatible` 实体级合并；已入库 `.strm` 重导刷新目标地址；基于已有任务 UUID 幂等建单与丢 ACK 对账恢复；人物永久肖像失败按作业缓存避免重复拉取；按所有者批量单锁图片发布消除百万级往返放大；紧凑内存层级索引 + 匿名临时文件顺序回放控制大型剧集库 RSS | 引入 `ResolverContext` 统一 3 处引用解析（`S1`）、`SourcePageCursor` 统一分页控制流（`S2`）、`HierarchyCoordinator` 消除 `O(S×(F+P))` 全表扫描（`S3`）、解耦条目提交/后置规划/恰好一次进度记账（`S4`） |
| **M6** 系统任务、备份恢复、Webhook、Scrobble 与运行时 | `a23b527` | 全量修复 13 项缺陷（`M6-A01`–`A13`）：落实 `RemoteIPFilter`/`IsRemoteIPFilterBlacklist`（LAN 豁免、空列表放行、变更吊销受影响会话）；删用户同步退役并核验 Webhook；日维护清理器 `symlink_metadata` 拒绝符号链接缓存根；备份目录 `0700` 与归档文件 `0600` 权限；恢复/回滚三阶段有序 `sync_all` + 父目录同步后才删恢复标记；启动读取失败/损坏时对出站代理与 LAN 发现显式 Fail-Closed；`middleware/maintenance.rs` + `http_listener.rs` 实现只读流式响应持有租约并协作响应 `shutdown_rx`（零 `sleep` 宽限强杀）；`pg_dump` 30m 托管预算 + 架构重置原生 PG `NOWAIT`；坏任务实例记录按任务隔离并可重存自愈；Scrobble 停机排空保留既有队列所有权；观看快照严格解码 provider ID 防损坏 ID 误清已看记录；增强配置丢 ACK 读回对账；`server-id` 损坏/不可读 Fail-Closed 且先检查中断恢复标记 | 抽离 `configuration/fields.rs` 统一字段规格（`M6-B01`）、`webhooks/queue.rs` + `payload.rs` 分离派发与载荷构造（`M6-B02`）、`workers/rendered_cache.rs` 独立渲染缓存子系统（`M6-B03`）、合并 Scrobble 电影/剧集分类同步（`M6-B04`）、以实例自有 `TaskTestHooks` 取代 9 个全局指针测试注册表（`M6-B05`） |

### 最终全量端到端验证结果（M1–M8 全量收口）
- **格式与守卫**：`cargo fmt --all -- --check` 0 差异、`scripts/check-arch-boundaries.py` **0 违规**、`scripts/check-runtime-guards.py` **0 违规**、`scripts/test_check_*.py` **152/152** 全过、`cargo clippy --workspace --all-targets --locked -- -D warnings` **0 错误**（严格 `unwrap_used` / `expect_used` / `cognitive_complexity` deny）。
- **全工作区单元测试**：**2,452/2,452** 全过（`emby-api` 315、`emby-app` 913、`emby-catalog` 93、`emby-clouddrive` 76、`emby-core` 77、`emby-cover-render` 28、`emby-db` 200、`emby-dto` 37、`emby-library` 32、`emby-media` 144、`emby-metadata` 163、`emby-playback` 65、`emby-scanner` 136、`emby-scraping` 107、`linlang-server` 65 + `probe_worker` 1）。
- **独立临时 PG 19.0（`postgres:19-trixie`）全量验证**：
  - `migrations/pg19/001..010` + `docs/database/verify.sql`：`schema checks passed`；
  - `emby-db --lib --include-ignored`：**221/221** 全过（含 `target_schema_roundtrip` 45 表 / 444 列 / 57 FK）；
  - `emby-app --lib tasks::pg19 --include-ignored`：**50/50** 全过；
  - `linlang-server --include-ignored`：**91/91** 全过；
  - `emby-integration-tests` 全量套件：**480/480** 全过（零跳过、零失败）。
- **Admin UI**：`npx tsc --noEmit` 0 错误、`npm test` **200/200** 全过、Playwright Chromium `tests/browser.test.mjs` **37/37** 全过、`npx vite build` 754ms 通过且仓库无生成产物残留。
