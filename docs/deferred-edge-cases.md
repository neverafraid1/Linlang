# 延后处理的极端边界问题台账（Deferred Edge Cases）

> 本文档记录逐模块深度代码审查中**源码已核实属实、但触发前置条件极端或改造性价比低**、暂不阻塞当前主线修复的边界问题，以及**经对抗核验后刻意不采纳的建议**（避免后续重复踩坑）。
>
> 维护规则：
> - 每项必须记录精确代码定位、触发前置条件、暂缓原因与未来落地方向；
> - 后续如在对应模块改造中顺手解决，及时移至「已解决归档」并注明提交哈希。

---

## 一、M2 模块（播放、转码、直链、CloudDrive2、字幕）

基线提交：`32e3fb1`（来自 Codex 6.3 Astra Ultra 复审及双路对抗核验）

| ID | 问题简述 | 定位 | 触发前置 / 影响 | 暂缓原因 | 未来根因方向 |
|---|---|---|---|---|---|
| **M2-DEFER-1**（原 C3） | 转码、预览、内嵌字幕/附件提取在 `authorize_local_media_*` 校验 FD 后立即关闭句柄，FFmpeg 按字符串路径重新打开存在 TOCTOU 窗口 | `crates/emby-app/src/delivery.rs:327-335,765-779`、`crates/emby-api/src/routes/streaming/{progressive.rs,hls_playlist.rs}`、`crates/emby-app/src/subtitles/extraction.rs`、`crates/emby-app/src/analysis/previews.rs` | 需攻击者**已具备宿主机授权媒体目录写/重命名权限**，并在授权与 FFmpeg 启动的微秒窗口精确替换文件或父目录 | 极端本地目录写者竞态；Linux `fd:3` (`pre_exec` `dup2`) 需处理重试 `lseek(0)` 共享偏移量、低版本 FFmpeg 兼容以及与 FUSE 挂载隔离（I11）的顺序交互 | 保留 `VerifiedMediaInput { file, logical_path, canonical_path }`，Linux 子进程经 `pre_exec` `dup2` + `lseek(0)` 传 `fd:3` 并加 `-protocol_whitelist fd`；受管挂载放入 `--probe-local` 子进程内打开 |
| **M2-DEFER-2**（原 C5） | 字幕删除授权先 `canonicalize(parent)` 后再走 DB 事务与 `remove_file`，存在父目录替换越界窗口 | `crates/emby-app/src/delivery.rs:607-648`、`crates/emby-app/src/subtitles/management.rs:281-318` | 需外部进程具备媒体目录写权限并在 DB 提交期间替换父目录 | 同属极端本地目录写者竞态（本轮优先根治并发锁与补偿分裂 I12） | 在 `AuthorizedDeleteTarget` 持有经 `/proc/self/fd` 校验的 `O_DIRECTORY` `OwnedFd` + 末级 `CString`，在 `spawn_blocking` 中用 `libc::unlinkat(dirfd, name, 0)` 删除 |
| **M2-DEFER-3**（原 C6.4） | HLS 分片交付路径未重新校验当前客户端 `RemoteClientBitrateLimit` | `crates/emby-api/src/routes/streaming/hls_segment.rs:149-190`、`crates/emby-app/src/streaming/segments.rs:67-106,174-209` | 仅当客户端在 LAN 启动无限制 HLS 后中途切换至 WAN 复用同一会话，或管理员在播放中途调低限速时触发（公网新建 HLS 已在 playlist 阶段拦截） | 边缘中途切网场景，优先级低于 `/File` 与 MKV 码率求和（列表/详情页依 Emby 标准语义仅在 `SimultaneousStreamLimit > 0` 时脱敏，见第三节第 6 条） | 在 `HlsOutputInfo` 记录 `effective_bitrate_bps` / `created_on_lan`，全局限速变更时递增缓存 epoch，分片热路径利用内存态 `client_network` 零 DB 校验并回收超限公网会话 |
| **M2-DEFER-4**（原 C4b 后半段） | FFmpeg 转码/探测追踪 HTTP 302 重定向链时无法在逐跳重定向阶段拦截云元数据 IP | `crates/emby-media/src/command.rs`、`crates/emby-media/src/probe/native.rs`、`crates/emby-media/src/bif.rs`、`crates/emby-media/src/chapters.rs` | 需恶意远端 STRM 返回指向 `169.254.169.254` 等地址的 302；且 FFmpeg 无法解复用纯文本元数据，仅属**盲 SSRF**（不会向客户端回传响应体） | FFmpeg 无原生重定向回调或 `-max_redirects 0`，唯一彻底解法是自建本地 loopback HTTP/CONNECT 代理并传 `-http_proxy`，复杂度高；本轮已先补齐初始 URL 校验、`-protocol_whitelist` 与非盲 SSRF 的 `StrmRelayHandler` DNS 拦截 | 如需纵深防御，可为 FFmpeg 远程输入增加轻量受控 loopback HTTP 代理或在出站网络层（Docker/iptables）屏蔽链路本地云元数据网段 |
| **M2-DEFER-5**（原 M1） | FFmpeg stderr 保留尾部 32 KiB 后再脱敏，若截断边界恰好落在带签 URL 的 `://` 之后，残留查询参数可能入日志 | `crates/emby-media/src/transcode/process.rs:191-235`、`crates/emby-media/src/strm.rs:191-213` | 仅在 FFmpeg stderr 超 32 KiB 且截断字节恰好劈开带签 URL 时触发 | 极端截断边界，不影响运行正确性与常规日志脱敏 | 在 `spawn_stderr_collector` 按行流式脱敏后再写入 32 KiB 尾部缓冲，若发生截断则丢弃首段残缺行/词元 |
| **M2-DEFER-6**（原 M2） | 非管理员查询 CD2 账号信息时先遍历全部全局挂载拉取账号，再按用户可见库过滤 | `crates/emby-app/src/clouddrive/admin.rs:174-181,348-360`、`crates/emby-clouddrive/src/client.rs:635-724` | 多挂载且用户仅可见子集、同时无关挂载故障时，放大 gRPC 开销或受无关挂载异常牵连 | 数据返回已按权限过滤，无越权泄漏，属性能与故障隔离优化 | `accounts_for` 在空授权根直接返回空；在 `emby-clouddrive`（保持 0 工作区依赖）增加前缀过滤参数，发 gRPC 前先收敛挂载集合 |

### Round-2 延后边界（基线提交 `5815adc` / `e6d0b1c`）

| ID | 问题简述 | 定位 | 触发前置 / 影响 | 暂缓原因 | 未来根因方向 |
|---|---|---|---|---|---|
| **M2-DEFER-7**（原 `I-R6` 后半段） | 2 分钟无心跳清理 `sessions.now_playing_item_id` 与下一次重绑心跳之间，若后台批量进度刷盘恰好触发（或客户端直接崩溃未发 `Stop`），尚未落库的排队 seek 位置无法经 `sessions` 行绑定写入 | `crates/emby-app/src/playback/{mod.rs,plan.rs,publish.rs}`、`crates/emby-playback/src/progress.rs` | 仅在「排队 seek 尚未刷盘 → 恰好跨越 2m 会话清理阈值 → 批处理在重绑心跳前落盘且客户端随后崩溃无 `Stop`」四重条件叠加时丢弃单次未落盘 seek（`I-R6` 前半段已修复静止暂停 `Stale` 重绑误撤销排队 seek） | 极端时序叠加；常规暂停/恢复/停止或下次心跳均会重新落盘 | 在批处理刷盘前检查待写入 `PlaybackProgress` 的会话是否因 2m 清理失绑，若内存中会话仍存活则走直接 `playstate` 持久化而非依赖 `sessions.now_playing_item_id` |
| **M2-DEFER-8**（原 `I-R7`） | 宿主机 NTP 时钟大幅回拨时，DB 侧 `playstate` 写入层仍按 wall-clock `last_played_date` 比较新旧，可能导致回拨窗口内新进度被判定为早于旧时间戳 | `crates/emby-db/src/repo/playstate/{report.rs,local.rs,remote.rs}` | 仅在宿主机发生跨秒/跨分钟级 NTP 阶跃回拨期间，且同一用户连续播放同一条目时触发（内存单调守卫已在 `emby-app/src/playback` 豁免 NTP 回拨） | 生产环境常规 chrony/systemd-timesyncd 采用 slew 平滑调时，阶跃回拨罕见；改动涉及 `user_data` 跨设备合并语义 | 在 `user_data` 侧引入独立单调版本/逻辑时钟列或基于 `GREATEST(existing.last_played_date, reported_at)` 与会话代际号协同比较 |
| **M2-DEFER-9**（原 `I-R10a`） | 本地 ext4 媒体目录内若存在指向卡死 FUSE/CD2 挂载的符号链接，`delivery` / 探测路径解析阶段可能因宿主机进程 `canonicalize` 阻塞 | `crates/emby-app/src/delivery.rs`、`crates/emby-app/src/media_probe/{pipeline.rs,sidecar.rs}` | 需运维或外部脚本在普通本地磁盘库内显式创建指向无响应 FUSE 挂载点的 symlink（正常 CD2 挂载路径均已通过 `isolate_probe` 走可击杀的 `--probe-local` 子进程） | 非标准跨文件系统符号链接拓扑；将所有本地路径 canonicalize 全部子进程化会带来显著热路径进程开销 | 对探测阶段统一保留子进程隔离；如未来支持跨盘 symlink 挂载，增加非阻塞 `lstat` 逐段检出 symlink 目标并路由至 `--probe-local` |
| **M2-DEFER-10**（原 `I-R11`） | 同一物理字幕文件被 `/real` 与 `/alias`（bind mount / symlink）双路径索引到两个媒体库时，从其一删除字幕未按 `(dev, ino)` 做跨路径共享引用计数 | `crates/emby-app/src/subtitles/management.rs`、`crates/emby-app/src/delivery.rs` | 仅当管理员故意把同一物理目录经不同路径重复挂载到两个库并触发字幕删除时，另一库记录会指向已删文件 | 重复挂载双索引属于非推荐配置；字幕物理删除本身已做库根与路径串行化锁防护 | 删除字幕前按 canonical path（及可选 `(dev, ino)`）检查 `media_streams` 是否仍存在其他媒体条目引用，仅在最后一个引用释放时 `unlink` |
| **M2-DEFER-11**（原 `E-R1`） | 极少数非标准封装/异构流元数据缺少可靠码率或流索引映射时，端到端码率预算估算仍依赖启发式兜底 | `crates/emby-app/src/streaming/params.rs`、`crates/emby-media/src/playback/plan.rs` | 仅影响既无 `BitRate`/`BPS` 标签又无 `Size`/`RunTimeTicks` 的异常容器或未探测流 | 已有 `C6.3a`、`I-R1` 与 `UNKNOWN_COPIED_AUDIO_RESERVE_BPS` 保底；强行拒播会破坏合法未探测流 | 待后台异步探测补齐容器元数据后自动收敛，或引入可配置的未知码率策略项 |
| **M2-DEFER-12**（原 `E-R2`） | 并发会话/转码控制跨进程边界或极端高并发重放时的边缘观测窗口 | `crates/emby-media/src/transcode/{lifecycle.rs,stream.rs}`、`crates/emby-app/src/playback/` | 仅在极短微秒窗口内同一 `PlaySessionId` 遭遇高频并发 Stop/Start/Fallback 交错时触发（`I-R8` 已封闭 `ProgressiveFallbackGuard` 注册竞态） | 现有 `registry_lock` + `session_lock` + 代际号已覆盖主干竞态，进一步串行化会牺牲正常切集延迟 | 如有需要，将 progressive 与 HLS 会话状态机统一收敛到单一有限状态机表驱动模型 |
| **M2-DEFER-13**（原 `E-R3`） | CloudDrive2 远端服务端瞬态异常/半开连接期间，挂载列表与预取状态存在短时 TTL 滞后 | `crates/emby-clouddrive/src/{client.rs,service.rs}` | 仅在 CD2 服务卸载挂载或重启后的单个 TTL 窗口（`DEFAULT_MOUNT_CACHE_TTL`）内，缓存与远端真实状态短暂不一致（`I-R9` 已修复冷启动 403 与过期刷新） | 为避免文件交付热路径每次请求都发 gRPC，TTL 缓存是必要权衡 | 结合 CD2 推送通道断连/重连事件主动触发 `mark_mount_cache_stale()`，缩短状态收敛延迟 |

---

## 二、M1 模块（认证、鉴权、会话与 WebSocket）

基线提交：`32e3fb1`（来自 M1 多 Agent 对抗审查与 Skeptic 核验）

| ID | 问题简述 | 定位 | 触发前置 / 影响 | 暂缓原因 | 未来根因方向 |
|---|---|---|---|---|---|
| **M1-DEFER-1**（原 M1-P2-4） | 空密码账号传入非空密码时 `verify_password` 纳秒级返回 `false`（未走 `dummy_password_hash()`）；`ForgotPassword` 对已存在用户在 10 分钟内返回冻结 `PinExpirationDate` | `crates/emby-app/src/user_helpers.rs:19-26`、`crates/emby-app/src/authentication/users/reset.rs:111-185` | 未认证公网攻击者通过精细计时测量或连续重复调用找回密码接口推断账号是否存在 / 是否空密码 | 典型边信道/计时极端 corner case，优先级低于反代 IP、远程访问开关、吊销与 DoS | `hash.is_empty() && !password.is_empty()` 时执行一次 `dummy_password_hash()` 校验并返回 `false`；`ForgotPassword` 公开 DTO 统一返回 `Utc::now() + PIN_TTL` |

---

## 三、经核验刻意不采纳的建议（防回流记录）

以下审查建议经源码与生产场景核验后确认**照搬会破坏合法业务或反致 DoS**，明确记录不予采纳：

1. **禁止按 `MountPoint.read_only` 拒绝 `NotifyFolderChanged`（原 M2 Codex `I13-①`）**：CD2 `GetSubFiles(force_refresh = true)` 是只读目录缓存刷新而非写操作，生产环境 CD2 挂载普遍以只读方式挂载；应通过原子冷却限流、单用户配额与库路径授权防护，而非绑死 `read_only`。
2. **禁止在 `PlaybackDirect` 满容时拒绝新请求以替代 LRU（原 M2 Codex `I13-④`）**：`DIRECT_TTL` 为 12 小时且 302 直链只写 `true` 不写 `false`，拒绝新请求既会破坏当前正在播的第 65 个视频防预取，又允许 64 个异常会话填满 4096 全局容量造成 12 小时全站 DoS；应保留按会话 LRU 并补齐非管理员路径授权校验。
3. **禁止对未知码率远程 STRM 一刀切拒播/强转码（原 M2 Codex `C6.2/C6.3b`）**：默认 `extract_remote_strm_media_info = false`，新入库未探测远程 STRM 首次播放码率为 `None`，一刀切会打断默认配置下所有未探测远程 STRM 直链播放；真正需要封堵的是 `/Items/{Id}/File`（`C6.1`）及 MKV 缺视频码率时误拿音频之和（`C6.3a`），详情/列表页则依 Option B 保持 Emby 标准语义（见第 6 条）。
4. **禁止在公网登录失败时永久锁死账号（`LockedOutDate`）（原 M1 C9 建议）**：未认证公网攻击者可低成本永久锁死管理员账号（包括阻断局域网登录）；公网限流必须采用有界滑动窗口/短时冷却。
5. **保留禁用账号登录返回 `403`（原 M1 C12a 建议）**：`tests/auth_test.rs:608-615` 显式断言且 Emby 客户端依赖该状态码区分禁用账号与密码错误。
6. **保持 Emby 标准语义（Option B）：禁止因 `RemoteClientBitrateLimit` 在列表/详情/播放列表/PlaybackInfo 中脱敏 STRM URL 或分裂详情缓存（原 M2 `C6.5` / `C-R1`）**：STRM URL 剥离（`require_server_playback` / 清空远程 `Path`）仅在 `SimultaneousStreamLimit > 0`（`stream_limited`）时生效；`RemoteClientBitrateLimit` 按标准 Emby 语义只在 `/Items/{Id}/File`（`C6.1`）、`PlaybackInfo` 直播判定与转码码率规划阶段生效，不得在浏览/详情热路径额外拉取网络配置、分裂 `:rcap=` 缓存键或清空未探测/直链 STRM 的 `MediaSources[*].Path`。
7. **禁止因客户端 `MaxStreamingBitrate` 强制开启 1× CBR / 禁用 CRF（原 M2 `I-R3`）**：客户端上报的 `MaxStreamingBitrate` 属于画质偏好上限而非管理员公网带宽硬红线，软件编码保持 capped-CRF（`-crf` + 2× `-maxrate` + 4× `-bufsize`）可兼顾观感与码率效率；仅在管理员/用户 `RemoteClientBitrateLimit` 生效时才启用严格 VBV 1× 封顶（`enforce_video_bitrate_ceiling`）。
8. **禁止在 `media_probe/{manual.rs,enrichment.rs}` 中预填 `known_local_file_size`（原 M2 `I-R10b`）**：保持 `known_local_file_size: None` 确保手动重扫与元数据补全路径始终实时读取磁盘文件大小，从而可靠感知被同路径替换后的本地媒体文件，避免用陈旧库内字节数掩盖文件变更。
9. **无需为 PG19 Savepoint 回滚手工释放 `pg_advisory_xact_lock`（原 M3 `M3-P2-2`）**：PostgreSQL 19 事务中在 `SAVEPOINT` 内获取的 `pg_advisory_xact_lock` 会在 `ROLLBACK TO SAVEPOINT` 时由引擎原子释放，无需额外应用层解锁逻辑。
10. **禁止按目录键聚合 `watcher.rs` 防抖队列（原 M3 `M3-OPT-8b`）**：按父目录合并会丢失同目录内独立文件的创建/重命名/删除语义（如单集更新与同目录删旧并存），防抖必须维持文件级事件粒度以保证精确增量对账。
11. **禁止在 `sidecar::publish` 中引入可变父目录内存缓存（原 M3 `M3-OPT-9c`）**：外部进程或同步工具随时可能重建/替换目录，缓存可变父目录状态容易引入陈旧缓存与竞态误判，得不偿失。
12. **禁止在 CloudDrive2 重连时自动触发全库云端扫描（原 M3 `M3-D3`）**：网络抖动或 CD2 进程重启在生产环境中高频发生，自动全库扫描会瞬间打满网盘 API 配额并引发风控限流/封禁；云端扫描必须保持显式触发或由增量变更事件驱动。
13. **禁止将全局 4 并发 watcher 许可移入 `spawn_blocking` 持至 syscall 返回（原 M3 Codex `M3-R-P2-4` 建议）**：4 个卡死 FUSE 挂载将永久占满全部全局并发许可并彻底饿死健康本地库的 watcher 注册；现有 `in_flight_roots.try_claim((library_id, path))` 已严格保证每个配置根最多 1 个在途阻塞线程，足以防止耗尽阻塞线程池。
14. **禁止在图片渲染中一刀切禁止精确盒 `Fill` 放大（原 M4 `M4-P0-1` 初稿建议）**：`emby-api/src/artwork/plan.rs:288-298` 及现有 Emby 布局契约显式要求预算内精确 `Fill` 放大（如 `MAX_RENDER_DIMENSION × 80`）；根因解法是引入独立输出像素/工作内存上限（4096×2160 / 64 MiB）与实时磁盘缓存字节预留，而非破坏合法 `Fill` 语义。
15. **禁止以裸 `fresh_since: Instant` 或全局通用 version/revision/generation 计数器实现刮削任务刷新复用（原 M4 `M4-OPT-1` 初稿建议）**：任务级新鲜度应直接用随任务 `ProviderBundle` 生命周期自动释放的有界 `TaskResponseCache` 表达，不得引入通用版本/代际体系或把强刷瞬态结果写回污染全局缓存。
16. **禁止在 `RemoteSearch/Apply` 返回 204 前放弃身份提交契约（原 M4 `M4-P2-13` 初稿建议）**：调用方依赖 `204` 时身份已完成绑定；应在身份变更之前执行有界 2s 信号量准入（超时 503），而非在身份落库前异步化返回。
17. **禁止移除 `get_user_item` 详情缓存命中后的同步 PG `visible_identity()` 校验（原 M5 审查边缘项 #3 建议）**：`tests/access_policy_test.rs:780-793` 显式强制要求数据库带外修改标签/分级后立即返回 404，不得为省单次主键校验引入越权窗口。
18. **保留 Emby 客户端核心协议契约（第二轮全量源码审计 double-check 核验）**：
    - `SupportsRemoteControl` 保持能力声明语义，`/Sessions/{id}/Command` 在无活跃 WebSocket 时继续返回 HTTP `204`（以非破坏性 `HasActiveWebSocket` 与 `X-Linlang-Command-Delivered` 暴露实时投递状态）；
    - `LibraryOptions` 与 `UserPolicy` 仅拒绝已知安全/删除保护键的大小写与空白冲突，继续兼容标准 Emby 客户端扩展字段；
    - `emby-db::repo::items::query::effective_item_query_limit(None)` 保持内部调用无上限契约，仅在 HTTP 浏览入口施加 100k 上限；
    - `LinlangEmbyImport` 在物理版本 `media_versions.extra_data` 精确持久化的同时，继续兼容写入 `media_entities.extra_data` 保障既有索引与合成层级断言。

---

## 四、M3 模块（扫描、监控、Sidecar、入库与清理）

基线提交：`e6d0b1c`（来自 M3 深度代码审查及 Codex 复审降级项）

| ID | 问题简述 | 定位 | 触发前置 / 影响 | 暂缓原因 | 未来根因方向 |
|---|---|---|---|---|---|
| **M3-DEFER-1** | `scanner.rs` 跳过 `ino() == 0` 的目录防环键 | `crates/emby-scanner/src/scanner.rs:459` | 仅在极少数不提供非零 inode 的伪文件系统/异常 FUSE 驱动上存在符号链接环路检测降级（普通 Linux/FUSE/CD2 均返回非零 inode） | `ino == 0` 无法作为唯一目录标识，强行纳入会把所有 `ino == 0` 目录误判为同一目录导致全库漏扫 | 遇到 `ino == 0` 时退回到 canonical path 集合做环路检测，并保留最大递归深度护栏 |
| **M3-DEFER-2** | `"(2023) Movie"` 等年份前置命名解析启发式偏差 | `crates/emby-scanner/src/naming.rs` | 仅当文件名将括号年份放在片名最开头且无常规 `Title (Year)` 结构时，可能把标题解析偏窄或误判年份 | 非主流媒体命名规范，改动正则容易误伤真实含年份片名（如 `2001 A Space Odyssey`、`1917`） | 收集真实边缘样本建立命名回归语料表后，再以确定性优先级规则扩展前缀年份解析 |
| **M3-DEFER-3** | 非 ASCII 字符与 Unicode NFD/NFC 组合字符的大小写折叠差异 | `crates/emby-scanner/src/{scanner.rs,sidecar.rs,naming.rs}` | 仅当 macOS（NFD）与 Linux（NFC）混用同步同一目录且含重音字母（如 `é`）时，同义文件名在字节层面不相等，可能影响 sidecar 匹配或去重 | 仅影响跨平台 NFD/NFC 混合同步目录；引入全路径 Unicode 归一化需评估索引键兼容性与迁移成本 | 在 sidecar 匹配与名称归一化比较层引入可选 NFC 归一化（保持落库原始磁盘路径不变） |
| **M3-DEFER-4** | `discover_tv_folder_local_metadata` 对目录内元数据文件的 `is_file` 判断 | `crates/emby-library/src/folders.rs:30-78` | 仅当剧集目录内以符号链接或特殊条目放置 `tvshow.nfo` / 本地海报且目标状态异常时触发差异 | 极端本地元数据文件类型场景，常规文件与有效文件 symlink 均可正常识别 | 统一元数据发现时的文件系统探测语义并在异常条目时记录结构化 debug 日志 |
| **M3-DEFER-5** | 规范化 watcher 对符号链接路径的 `RenameMode::Both` 事件映射 | `crates/emby-scanner/src/watcher.rs:247` | 仅当库根配置为符号链接路径且内核 inotify 上报规范化前后不一致的成对重命名路径时，可能退化为删除 + 新增而非原地重命名 | 需库根经符号链接跳转且触发成对重命名；退化为删除 + 新增仍保持最终一致，仅损耗单次重命名优化 | 在 watcher 初始化阶段维护逻辑库根与 canonical 根双向映射表，事件入队前统一回映为逻辑库路径 |
| **M3-DEFER-6** | 5 秒防抖窗口内发生 3 路循环移动（`A→B, B→C, C→A`） | `crates/emby-scanner/src/watcher.rs`、`crates/emby-library/src/realtime.rs` | 仅当用户/脚本在单个 5 秒防抖合并窗口内对三个已入库媒体文件执行首尾相接的循环重命名时，可能退化为局部重扫而非完美原子置换 | 极端人工/脚本循环置换操作，几乎不会在真实媒体库整理中发生 | 在实时增量对账中检测到移动图成环时，直接将环内路径降级为受影响目录的一次标准增量对账 |
| **M3-DEFER-7** | 存在重复合成 `Season` 记录时选择顺序非确定性 | `crates/emby-library/src/{hierarchy.rs,reconcile.rs}` | 仅在异常历史库数据中同一剧集出现多条同季号合成 `Season` 行时，查询未带稳定次级排序可能导致归属抖动 | 正常入库链路有唯一约束保护，仅极端脏数据可能命中 | 查询同季号 `Season` 时统一增加 `ORDER BY id ASC` 确定性决胜，并在维护任务中合并重复合成季 |
| **M3-DEFER-8** | 本地/FUSE 探测在扫描取消时的边界响应延迟 | `crates/emby-media/src/probe/worker.rs`、`crates/emby-app/src/media_probe/pipeline.rs` | 扫描取消触发时，已派发至阻塞 I/O 或 `--probe-local` 子进程的单次探测可能多运行至单文件超时上限才退出 | 已有单次探测超时与子进程强杀兜底，不会永久泄漏进程或阻塞主运行时 | 将扫描 `CancellationToken` 透传至 `--probe-local` 调度器，取消信号到达时立即 `start_kill()` 活跃探测子进程 |
| **M3-DEFER-9**（原 `M3-P2-4`） | `StagedDeletion` 跨两段事务/清理提交窗口 | `crates/emby-db/src/repo/items/write/deletion.rs:146-275` | 仅在 DB 事务提交与外部资源/级联清理之间的极窄窗口进程崩溃时，可能遗留少量待下次清理任务回收的孤立缓存或附属文件 | 进程崩溃恢复窗口极窄，且后续定期清理与对账可自愈，拆分或并入单事务会显著拉长 DB 持锁时间 | 引入持久化待清理墓碑/outbox 表，由后台幂等清理任务在重启后自动续扫 |
| **M3-DEFER-10**（原 `M3-P2-5`） | 扫描与对账并发元数据更新的边缘竞争（Codex 降级） | `crates/emby-library/src/{reconcile.rs,ingestion.rs}` | 仅在全量扫描、实时监控与手工刮削同时命中同一条目时，后完成写者可能短暂覆盖前者的次要字段 | 最终一致性可控，下次刷新或单条刮削即可收敛，加全局粗锁会严重拖慢扫描吞吐 | 对条目级元数据写入采用字段级版本/来源优先级合并（用户锁定 > 刮削 > 本地 NFO > 文件名推断） |
| **M3-DEFER-11**（原 `M3-P2-12`） | 批量删除/清理路径极端异常分支的边缘补偿（Codex 降级） | `crates/emby-app/src/media_cleanup.rs`、`crates/emby-library/src/reconcile.rs` | 仅在磁盘部分文件权限异常或并发外部删改与库删除同时发生时，个别附属文件可能需等待下轮清理 | 不影响主条目数据一致性，无越权风险 | 汇总批量清理失败子项并在维护摘要中结构化上报，供按失败子作用域重试 |
| **M3-DEFER-12**（原 `M3-OPT-3`） | 扫描热路径的进一步分配/I/O 微优化（Codex 降级） | `crates/emby-scanner/src/scanner.rs`、`crates/emby-library/src/ingestion.rs` | 仅在十万级超大型本地媒体库全量冷扫描时显现 CPU/内存分配微差 | 非功能缺陷，当前吞吐满足生产需求，避免过早复杂化代码 | 结合火焰图剖析后再针对热点做路径缓冲复用与批量通道调优 |
| **M3-DEFER-13**（原 `M3-OPT-9`） | Sidecar 读写与发布路径的次级性能优化（Codex 降级） | `crates/emby-scanner/src/sidecar.rs` | 仅在单目录海量 NFO/字幕同时发布时触发额外元数据 stat 系统调用（已刻意不采纳可变父目录缓存，见第三节第 11 条） | 安全性与一致性优先于微秒级 stat 省略 | 如确需优化，在单次批处理生命周期内使用只读不可跨批次复用的短命目录快照 |
| **M3-DEFER-14**（原 `M3-OPT-10`） | 监控与增量入库批处理调度细节微调（Codex 降级） | `crates/emby-scanner/src/watcher.rs`、`crates/emby-library/src/realtime.rs` | 仅在短时突发数万个文件系统事件风暴下可能出现队列背压与合批延迟波动 | 现有有界队列与防抖已防止 OOM，无正确性回归 | 按库级背压信号在事件风暴溢流时自动折叠为受影响库的一次增量扫描 |
| **M3-DEFER-15**（原 `M3-R-P2-4` 后半段） | 合法超大目录树首次递归 `notify::watch` 耗时超过 10s 触发超时与退避重试 | `crates/emby-scanner/src/watcher.rs`、`crates/emby-app/src/indexing/mod.rs` | 仅当单个本地/挂载目录树含数万级子目录导致 `inotify_add_watch` 递归遍历超过 10s 单根超时窗口时，注册调用超时并在下一轮重试（全局 4 并发许可不可移入 `spawn_blocking`，见第三节第 13 条） | 超大目录树递归加监控在极端场景罕见，拉长超时会拖慢卡死 FUSE 的故障隔离 | 将递归 `add_watch` 改为协作式可取消逐层遍历并在健康进度推进时刷新活跃心跳 |
| **M3-DEFER-16**（原 `M3-R-P2-7`，**已于 `0a887bf` 解决**） | `LibraryEventBucket` 超过 512 个互异 `ManualDirectoryRefresh` 严格子目录时静默丢弃超额条目 | `crates/emby-app/src/indexing/event_router.rs` | 饱和桶现已跨全事件类型升级为有界库级恢复扫描并保留重命名保护 | 已解决归档（`0a887bf`） | — |

---

## 五、M4 模块（刮削编排、元数据 Provider 与封面/图片托管）

基线提交：`4dea9ae`（来自 M4 深度审查与 Codex 6.3 Astra Ultra 交叉复审收敛）

| ID | 问题简述 | 定位 | 触发前置 / 影响 | 暂缓原因 | 未来根因方向 |
|---|---|---|---|---|---|
| **M4-DEFER-1** | Keep-alive 干净 FIN 无内层 `io::Error` 分类偏差 | `crates/emby-metadata/src/provider.rs:124-133` | 仅在上游代理/CDN 无 `io::Error` 源头直接关闭空闲 keep-alive 连接且 `reqwest` 包装为顶层 body/request 错误时触发一次非重试失败 | 极端底层传输边界；常规 `io::Error` 断连已在瞬态白名单内重试 | 升级/核验 `hyper`/`reqwest` 连接关闭错误特征后再精确纳入瞬态白名单 |
| **M4-DEFER-2** | API Key/Token 粘贴非 ASCII 控制字符与 Bangumi TTL 内切换不同权限账号 | `crates/emby-metadata/src/{tmdb.rs,bangumi.rs}` | 仅当管理员粘贴含非法控制字符凭据，或在 24h 共享缓存 TTL 内将 Bangumi token 更换为不同 NSFW/权限账号时短暂复用旧缓存 | 极低频管理端操作边界；保存配置时已有首尾裁剪与凭据校验 | 在配置保存入口拒绝控制字符，并将 Bangumi token 指纹（非明文）纳入共享缓存键 |
| **M4-DEFER-3** | `ProviderIds: {"Imdb": ".."}` 路径规范化与 `normalized_search_key` 非 ASCII 大小写折叠 | `crates/emby-metadata/src/{tmdb.rs:997,provider.rs:334}` | 仅在恶意/异常 `Imdb` ID 或非 ASCII 大小写混合搜索键时影响缓存命中或路径段构造 | 已有上游 ID 校验护栏，非 ASCII 搜索键仅影响缓存命中率不影响正确性 | 对路径段统一做百分号编码，并在搜索缓存键使用 `to_lowercase()` 替代 ASCII 折叠 |
| **M4-DEFER-4** | 管理员自托管 `PosterizarrConfig` 未拦截 IMDS IP | `crates/emby-app/src/posterizarr/config.rs:42` | 仅当管理员显式将 Posterizarr 服务地址填为云元数据 IP（`169.254.169.254`）时触发（Posterizarr 本身常部署于 LAN/Docker 内网） | 需保留 LAN/loopback 自托管 Posterizarr 可达性，禁止一刀切套 `PublicOnly` | 在 `PosterizarrConfig` 单独禁止云元数据链路本地地址段（`169.254.0.0/16`、`fe80::/10`）而保留私有 RFC1918/loopback |
| **M4-DEFER-5** | TMDB 新增单集瞬间 CDN 短暂不一致导致目录计数漂移 | `crates/emby-metadata/src/tmdb.rs:55` | 仅在 TMDB 刚发布新集、各边缘节点 `number_of_episodes` 与剧集数组短暂不一致时拒绝用残缺目录覆盖旧目录 | 刻意 Fail-Closed 保护，避免残缺响应清空既有完整剧集目录，下轮重试自愈 | 保留 Fail-Closed 校验，无需放宽 |
| **M4-DEFER-6** | 双合成剧集合并后 `emit_for_outcome` 用旧 `item_id`、覆盖模式替换悬空图片软链与淘汰图先落 blob | `crates/emby-scraping/src/{execution.rs:219,scraper/local_artwork.rs:240,scraper/artwork.rs:263}` | 仅在合并两份合成剧集瞬间派发 Posterizarr、或媒体目录存在悬空侧车软链、或远端候选因 `min_width`/去重淘汰时遗留孤立 blob 至每日维护清理 | 无数据损坏或越权；孤立 blob 由定期垃圾回收兜底 | 将存活 `version_id` 回传至 `emit_for_outcome`，在写盘前完成 `min_width`/去重判定 |
| **M4-DEFER-7** | `emby-api`/`emby-app` 边缘图片运维项（DB 注入 `../` `chapter_image_asset`、`.gif`/`.bmp` 缩放、`SIGKILL` 残留 `.tmp`、`ExcludedTargetKeys` JSON 双源冗余、本地直出 `nosniff`、并发封面重传极窄窗口） | `crates/emby-app/src/{artwork/assets.rs:413,image_store.rs:387,cover_generator/}`、`crates/emby-api/src/artwork/serve.rs` | 需直接篡改 DB 路径字段、上传极少见 `.gif`/`.bmp` 缩略图、进程被 `SIGKILL` 强杀或微秒级并发覆盖同槽位封面时触发 | 常规路径受认证、路径归属锁与 `TempFileGuard` 保护；改造性价比低 | 后续维护中为章节图增加库根校验、启动清扫孤立 `.render-*.tmp`/`.image-*.tmp`、补齐本地直出 `X-Content-Type-Options: nosniff` |
| **M4-DEFER-8**（原 `M4-OPT-5` / `M4-OPT-7` / `M4-OPT-11`） | Codex 复审降级的 3 项低收益/易过期微优化（4 处 TMDB/TVDB 键微对齐、刮削会话内目录 `read_dir` 缓存、`MAX_CACHED_FONTS` 4→6） | `crates/emby-metadata/src/{tmdb.rs,tvdb.rs}`、`crates/emby-scraping/src/scraper/local_artwork.rs`、`crates/emby-app/src/cover_generator/fonts.rs` | 仅在极端多语言/多字体或超大单目录刮削时存在微小重复开销 | Codex 独立复审证实缺乏实测收益证据，且目录 `read_dir` 缓存存在过期风险 | 待真实生产火焰图定位瓶颈后再按需实施 |
| **M4-DEFER-9**（原 `M4-R-P2-07`） | 元数据提交后 NFO 导出暂时失败 | `crates/emby-scraping/src/scraper/{mod.rs,nfo.rs}`、`tests/scrape_governance_test.rs` | 磁盘或挂载短暂不可写时，已提交的元数据仍按成功结算并记录脱敏告警。NFO 可能缺失或过期，重启和 `RetryFailed` 均不会补写 | 现有刮削队列只能重放整次任务，仓库没有独立的 NFO 导出重试队列。重跑会重复查源、下载和写库 | 存储恢复后可手工刷新并启用本地元数据保存。若需自动恢复，应仅重试未完成的导出，写前复核实体归属、目标路径和字段锁 |

---

## 六、M5 模块（浏览、发现、合集、播放列表、虚拟库与外部榜单）

基线提交：`cbe26e7`（来自 M5 深度审查与 Codex 6.3 Astra Ultra 交叉复审；其中原 `M5-D4`/`M5-D6`/`M5-D8`/`M5-D10`/`M5-D11` 已提升并入 M5 正式修复）

| ID | 问题简述 | 定位 | 触发前置 / 影响 | 暂缓原因 | 未来根因方向 |
|---|---|---|---|---|---|
| **M5-DEFER-1**（原 `M5-D1`，**已于 `97c4640` 解决**） | `AdditionalParts` 单目录超过 1,000 文件递归路径查询截断 | `crates/emby-app/src/browse/discovery/mod.rs` | 已切换为 `list_scoped_physical_paths_after` 键集分页并带游标推进校验 | 已解决归档（`97c4640`） | — |
| **M5-DEFER-2**（原 `M5-D2`） | `POST /DisplayPreferences/{id}` JSON body 传入 `CustomPrefs: null` / `SortOrder: null` 返回 400 | `crates/emby-api/src/routes/display.rs:155-170` | 仅当非标准客户端在 JSON body 显式发送 `CustomPrefs: null` 或 `SortOrder: null` 时触发（已确认 `SortBy: null` 正常兼容） | 无实测客户端阻断证据，待按真实客户端样本决策 API 入口宽容度（持久化层仍严格 Fail-Closed） | 如确需兼容特定客户端，仅在 API 反序列化边界将显式 `null` 归一化为默认值，保持持久化层 Fail-Closed |
| **M5-DEFER-3**（原 `M5-D3`） | `TasteRecommend` 历史已看种子未重检后期收紧的 `VisibilityPolicy` | `crates/emby-db/src/repo/items/taste.rs:245-269`、`crates/emby-catalog/src/virtual_libraries/rules.rs:137-148` | 仅当管理员事后收紧某用户的标签/分级限制后，其过去已看记录仍间接影响推荐流派权重（最终返回结果集仍严格受当前 `VisibilityPolicy` 过滤，无受限条目直接泄漏） | 无越权数据暴露，给种子聚合叠加全套继承标签/分级过滤需单独评估查询开销 | 如需严格隔离推荐权重，在 `taste.rs` 种子查询内复用当前策略过滤并基准验证性能 |
| **M5-DEFER-4**（原 `M5-D5`） | 管理员通过他人路径代查详情/收藏时的 `is_admin` 透传口径 | `crates/emby-app/src/browse/items/query/detail.rs:50-75`、`crates/emby-app/src/browse/items/user_data.rs:65-75` | 仅当管理员显式调用 `/Users/{other_user_id}/...` 详情或收藏接口时，沿用已认证管理员身份（`tests/items_test.rs:1449-1458` 显式要求管理员可收藏空合集） | 属已认证高权限管理员视角语义而非越权；列表路径已与 `CanDelete` 解耦 | 保持现有管理员自访问与测试契约，待统一定义「管理员模拟普通用户」只读视角模式后再演进 |
| **M5-DEFER-5**（原 `M5-D7`） | `http_proxy` 模式下外部榜单目标域名由代理侧解析 | `crates/emby-app/src/external_lists/http.rs`、`crates/emby-app/src/http_client.rs` | 当显式配置 HTTP 代理时，目标域名 DNS 解析委托给代理服务器（应用层仍拦截协议、内嵌凭据与私网 IP 字面量） | `reqwest` 代理架构下挂载公网 DNS 解析器会阻断 `127.0.0.1`/内网代理主机名，属固有部署信任边界 | 运维部署侧须为显式出站代理配置目标网段 ACL（含重定向目标） |
| **M5-DEFER-6**（原 `M5-D9`） | TMDB 公开片单上游实时删改导致 `item_count` 与实际接收条数漂移时拒绝覆盖旧快照 | `crates/emby-app/src/external_lists/tmdb.rs:151-166,255-273` | 仅当同步分页途中上游 TMDB 片单刚好被作者增删导致页总数漂移时触发单次瞬态错误并保留旧快照 | 刻意 Fail-Closed 保护，严禁用已知残缺快照覆盖有效榜单，下轮定时同步自动收敛 | 保留 Fail-Closed 校验，无需放宽 |
