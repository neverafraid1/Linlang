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
| **M2-DEFER-3**（原 C6.4） | HLS 分片交付路径未重新校验当前客户端 `RemoteClientBitrateLimit` | `crates/emby-api/src/routes/streaming/hls_segment.rs:149-190`、`crates/emby-app/src/streaming/segments.rs:67-106,174-209` | 仅当客户端在 LAN 启动无限制 HLS 后中途切换至 WAN 复用同一会话，或管理员在播放中途调低限速时触发（公网新建 HLS 已在 playlist 阶段拦截） | 边缘中途切网场景，优先级低于 `/File`、MKV 码率求和与详情 STRM 脱敏 | 在 `HlsOutputInfo` 记录 `effective_bitrate_bps` / `created_on_lan`，全局限速变更时递增缓存 epoch，分片热路径利用内存态 `client_network` 零 DB 校验并回收超限公网会话 |
| **M2-DEFER-4**（原 C4b 后半段） | FFmpeg 转码/探测追踪 HTTP 302 重定向链时无法在逐跳重定向阶段拦截云元数据 IP | `crates/emby-media/src/command.rs`、`crates/emby-media/src/probe/native.rs`、`crates/emby-media/src/bif.rs`、`crates/emby-media/src/chapters.rs` | 需恶意远端 STRM 返回指向 `169.254.169.254` 等地址的 302；且 FFmpeg 无法解复用纯文本元数据，仅属**盲 SSRF**（不会向客户端回传响应体） | FFmpeg 无原生重定向回调或 `-max_redirects 0`，唯一彻底解法是自建本地 loopback HTTP/CONNECT 代理并传 `-http_proxy`，复杂度高；本轮已先补齐初始 URL 校验、`-protocol_whitelist` 与非盲 SSRF 的 `StrmRelayHandler` DNS 拦截 | 如需纵深防御，可为 FFmpeg 远程输入增加轻量受控 loopback HTTP 代理或在出站网络层（Docker/iptables）屏蔽链路本地云元数据网段 |
| **M2-DEFER-5**（原 M1） | FFmpeg stderr 保留尾部 32 KiB 后再脱敏，若截断边界恰好落在带签 URL 的 `://` 之后，残留查询参数可能入日志 | `crates/emby-media/src/transcode/process.rs:191-235`、`crates/emby-media/src/strm.rs:191-213` | 仅在 FFmpeg stderr 超 32 KiB 且截断字节恰好劈开带签 URL 时触发 | 极端截断边界，不影响运行正确性与常规日志脱敏 | 在 `spawn_stderr_collector` 按行流式脱敏后再写入 32 KiB 尾部缓冲，若发生截断则丢弃首段残缺行/词元 |
| **M2-DEFER-6**（原 M2） | 非管理员查询 CD2 账号信息时先遍历全部全局挂载拉取账号，再按用户可见库过滤 | `crates/emby-app/src/clouddrive/admin.rs:174-181,348-360`、`crates/emby-clouddrive/src/client.rs:635-724` | 多挂载且用户仅可见子集、同时无关挂载故障时，放大 gRPC 开销或受无关挂载异常牵连 | 数据返回已按权限过滤，无越权泄漏，属性能与故障隔离优化 | `accounts_for` 在空授权根直接返回空；在 `emby-clouddrive`（保持 0 工作区依赖）增加前缀过滤参数，发 gRPC 前先收敛挂载集合 |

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
3. **禁止对未知码率远程 STRM 一刀切拒播/强转码（原 M2 Codex `C6.2/C6.3b`）**：默认 `extract_remote_strm_media_info = false`，新入库未探测远程 STRM 首次播放码率为 `None`，一刀切会打断默认配置下所有未探测远程 STRM 直链播放；真正需要封堵的是 `/Items/{Id}/File`、MKV 缺视频码率时误拿音频之和（`C6.3a`）及详情 URL 脱敏（`C6.5`）。
4. **禁止在公网登录失败时永久锁死账号（`LockedOutDate`）（原 M1 C9 建议）**：未认证公网攻击者可低成本永久锁死管理员账号（包括阻断局域网登录）；公网限流必须采用有界滑动窗口/短时冷却。
5. **保留禁用账号登录返回 `403`（原 M1 C12a 建议）**：`tests/auth_test.rs:608-615` 显式断言且 Emby 客户端依赖该状态码区分禁用账号与密码错误。
