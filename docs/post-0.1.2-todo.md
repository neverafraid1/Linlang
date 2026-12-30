# Linlang v0.1.2 后续待办

2026-12-30 · 基线 `a157e00` · 依据 v0.1.2 接口验收、[Lux 源码](https://github.com/Qoo-330ml/Lux/tree/71782f1d11d88cda53359facfccc383c7834eab7)和 [Meridian 源码](https://github.com/Alumos/Meridian/tree/f00fef26f0e56bddb43a6131ba3d4c8c398dca84)整理。

前四轮按编号逐项处理。第五轮允许独立的场景并行，构建和隔离验证统一安排。先核对请求、业务逻辑和数据读写，再补场景回归。完成后在原项下记录验证结果并勾选。核查项若未发现问题，记录证据即可。验证遵守[工程宪法](engineering-constitution.md)，数据库测试使用隔离 PG19 临时库。

## 第一轮 · 修复实机确认的三个问题

- [x] **01 智能合集评分规则读取失败（F3）**　[启用 JSON 浮点数精确往返](../Cargo.toml#L46)，保留[原有严格校验](../crates/emby-core/src/virtual_library.rs#L390)和 SQL 评分上下限比较。无需修改已有规则。
  - [数字回归](../crates/emby-core/src/virtual_library.rs#L675)覆盖 0 到 10 的 101 个一位小数及越界、有损值。[隔离扫库](../tests/virtual_libraries_test.rs#L1521)确认新建上限 `9.9` 与旧值 `9.899999618530273` 均只选中 9.9 分影片，排除 10 分影片，旧值保持不变。
- [x] **02 人物和制片厂的 ID 筛选失效（F1）**　[分类查询](../crates/emby-app/src/browse/taxonomy.rs#L112)按各自公开 ID 先筛选，再统计和分页。人物和类型由数据库过滤，制片厂和标签按已去重的名称匹配哈希或标签值。
  - [四类列表回归](../tests/items_test.rs#L1837)覆盖单个、多个、重复、无效、不存在、跨库不可见、包含与排除重叠、分页和仅计数。[人物回归](../tests/person_credits_test.rs#L568)确认显式指定的同名不同人均保留，收藏与可见范围继续生效。
- [x] **03 人物列表忽略图片限制（F2）**　[取数](../crates/emby-app/src/browse/taxonomy.rs#L553)与[响应投影](../crates/emby-app/src/browse/taxonomy.rs#L671)均遵守图片开关、类型和数量限制。
  - [人物回归](../tests/person_credits_test.rs#L568)确认 `EnableImages=false`、`ImageTypeLimit=0` 和仅请求 `Logo` 时均无主图，恢复后头像正常，人员、顺序和计数一致。[PG19 执行计划](../tests/search_and_index_regression_test.rs#L1816)确认按 ID 查询命中 `people_pkey` 和 `credits_by_person`，禁用主图时 SQL 不读取头像列。

第一轮验证（2026-12-30）通过工作区单测 1,727 项、隔离 PG19 接口集成测试 463 项、守卫测试 152 项。格式化与全工作区 Clippy 通过，架构和运行时守卫均为 0 违规。执行计划验证使用 PostgreSQL 默认同步提交，临时库已删除。

## 第二轮 · 让管理员看见问题和缺集

- [x] **04 按需系统体检**　管理员在[控制台](../admin-ui/src/pages/SystemHealthDialog.tsx)手动请求 `GET /Linlang/System/Health`，独立检查任务、智能合集、挂载、目录、PostgreSQL、Redis、TMDB、FFmpeg 和 FFprobe。异常优先显示。任务按 ID 打开，日程损坏时可查日志，合集按 ID 打开对应 BoxSet。体检不参与控制台轮询或 `/System/Ping`。
  - [接口回归](../tests/system_test.rs#L44)覆盖管理员权限、有效的 9.9 分规则和损坏的来源库字段、任务日程损坏、缺失的目录与挂载标记、可选服务及模拟的 TMDB 故障。检查前后核对规则内容、行版本和成员不变。[控制台回归](../admin-ui/tests/systemHealth.test.ts)覆盖异常排序与处理入口。
- [x] **05 缺集与将播**　[剧集详情](../admin-ui/src/components/VirtualEpisodes.tsx)按需请求现有的 [Missing 和 Upcoming](../crates/emby-app/src/browse/discovery/shows.rs#L150)，只列出远端目录中有播出日期、本地未收录的单集。没有播放入口，空列表只表示暂无已知记录。
  - [接口回归](../tests/items_test.rs#L2103)覆盖无目录、日期或简介缺失、编号不连续、已入库单集和跨库可见性。[前端回归](../admin-ui/tests/virtualEpisodes.test.ts)核对剧集、用户、分页与图片参数。

第二轮验证（2026-12-30）通过工作区单测 1,728 项、隔离 PG19 集成测试 465 项、前端测试 131 项和守卫测试 152 项。管理端构建、格式化、Clippy、架构和运行时守卫均通过。另用隔离 Redis 验证缓存连通性，用本地模拟数据验证桌面与手机浏览器交互。临时库与测试容器已清理。

## 第三轮 · 多人共享

- [x] **06 建号时沿用普通用户权限**　[新建用户](../admin-ui/src/pages/UsersPage.tsx)可跨页选择普通用户，预览并勾选媒体库、分级与标签、播放权限。[服务端](../crates/emby-app/src/authentication/users/policy.rs#L10)只读取来源策略，带密码和审计一次落库。未选组沿用新用户默认值。`/Users/New` 保留原 Emby 行为。
  - [接口回归](../tests/auth_test.rs#L1560)覆盖登录、媒体库实际可见性、只选一组、来源损坏或不存在、管理员来源和失败回滚。新用户不继承身份、设备、会话、观看记录、下载和删除权限。[管理端回归](../admin-ui/tests/userPermissions.test.ts)核对预览、单次建号请求和上限校验。
- [x] **07 单用户并发播放限制**　原先只保存 `SimultaneousStreamLimit`。[播放入口](../crates/emby-app/src/streaming/limits.rs)按账号和登录会话计数，0 不限。超限返回 403。同一登录的 Range、重连和 HLS 分片复用名额。已交付的外链由上游控制，详见[使用说明](guide/users-and-system.md)。
  - [双端回归](../tests/direct_link_test.rs#L541)覆盖直放、原片、302、HLS 复用、分片、FFmpeg 转码、请求失败、暂停与停止。[远端播放源回归](../tests/access_policy_test.rs#L13)核对详情、列表、队列、会话和 PlaybackInfo 在两种权限下的响应。[并发单测](../crates/emby-app/src/streaming/limits.rs#L186)使用虚拟时间和屏障验证占位、心跳、断线回收与迟到的停止通知。
- [ ] **08 邀请注册与审批（已搁置）**　按共享需求评估一次性邀请和人工审批。若采用，验证过期、撤销、重复兑换、审批前不可访问及授权范围，沿用第 06 项的普通用户权限。

第三轮验证（2026-12-30）第 06、07 项通过工作区单测 1,732 项、隔离 PG19 集成测试 469 项、前端测试 134 项和 Python 测试 195 项。格式化、Clippy、管理端构建和两项工程守卫均通过。桌面及手机尺寸的 Chromium 使用模拟数据验证建号和上限保存。两次已生成 HLS 分片请求分别返回 200 和 403，[均未执行 SQL](pg19-http-sql-audit.md)。第 08 项暂缓。

## 第四轮 · 元数据纠错和媒体管理

保留已完成的第 09 项，第 10 至 13 项搁置，先进行第五轮工程回归。

- [x] **09 刮削歧义待确认**　[最高分对应多个不同外部 ID](../crates/emby-scraping/src/scraper/identity.rs#L388) 时保留资料、图片与身份，转入[元数据管理的「待确认」列表](guide/libraries-and-metadata.md#4-元数据治理与手动识别)。自动刮削、批量重试和递归刷新跳过待确认条目。管理员核对原文件名、解析的年季集、当前和候选 ID、已知差异及锁定字段后再确认。
  - [TMDB 别名回归](../crates/emby-metadata/src/provider/retry_tests.rs#L855)覆盖调换候选顺序及重复 ID。[接口回归](../tests/scrape_governance_test.rs#L1134)覆盖已有身份重搜、IMDb 对应多个 TMDB 编号、预览、锁定和确认。[换绑回归](../tests/db_multiversion_test.rs#L1915)核对数据库回滚与共享资料保护。[管理端回归](../admin-ui/tests/identification.test.ts)核对提交范围和后台结果。
  - 2026-12-30 验证通过工作区单测 1,736 项、隔离 PG19 接口测试 471 项、数据库测试 21 项、管理端测试 141 项、Python 测试 195 项及格式化、Clippy、管理端构建和两项工程守卫。桌面及手机尺寸使用 Chromium 模拟交互。另在隔离库对 1 万条模拟记录执行[迁移 005](../migrations/pg19/005_scrape_needs_confirmation.sql)，原记录未变，重复执行保留约束和索引的对象 ID，按库和类型筛选待确认项命中 `media_entities_scrape_issues_idx`。已清理临时库和测试容器。
- [ ] **10 人物身份纠错**　先展示外部编号、头像来源、作品和署名，再支持按署名纠正与撤销。验证同名不同人、同一人兼任导演和编剧、头像错配，不按姓名自动合并。
- [ ] **11 多版本对照**　展示文件名、版本 ID、时长、分辨率、音轨、字幕和容量，接入[合并与分离](../crates/emby-api/src/routes/videos.rs#L21)。覆盖同目录不同文件名、不同剪辑和语言版本。改变展示分组不删除源文件。
- [ ] **12 多用户求片**　管理员按作品和季归并处理，用户可独立申请、撤回和查看状态。两人求同一部片时，一人撤回不影响另一人。入库后只通知有权访问的申请人。
- [ ] **13 片头片尾手动纠偏**　在[按季自动检测](../crates/emby-app/src/analysis/intro.rs#L51)基础上允许设置季默认值和单集例外。验证重新检测保留手工设置、不同版本按实际时长计算片尾。

## 第五轮 · 工程回归

[复跑说明](development.md#第五轮工程回归)列出了隔离库约束、测试入口和实测磁盘写满的挂载方式。

- [x] **14 故障与恢复演练**　[断开挂载标记](../tests/system_test.rs#L202)后，任务报告故障库，保留旧记录和恢复计划，健康库继续入库。标记必须是普通文件。扫描首个目录提交后[中断并重建服务](../crates/emby-server/src/tests.rs#L3624)，旧 ID 不变，恢复只广播新增加的条目，再扫无重复广播。
  - [NFO 与海报回归](../tests/scrape_governance_test.rs#L492)在专用 64 KiB 内存盘上实际触发空间不足。确认失败可见、原文件未被覆盖、无临时文件残留。释放空间后手动重试，两种场景的海报各只下载一次。另覆盖缓存目录不可写。
- [x] **15 整个业务流程的 SQL 次数与写放大**　[同季扫描回归](pg19-query-plans.md)覆盖 1、256 和 257 集。257 集不变重扫 10 次，替换一集 19 次，只有目标版本行改变。同季新增 255 集分两批，SQL 从 3,836 次降至 41 次。新文件按批校验归属、按表合写，单集替换及已存在的分组保留原判定。详见[业务 SQL 复核](pg19-business-sql-review.md)。
- [x] **16 管理端浏览器回归**　[隔离 Chromium 测试](../admin-ui/tests/browser.test.mjs)通过 9 项。修复首页四个栏目单独失败会拖垮整页的问题。六个栏目逐一注入 503，全部失败时显示重试并保留上次加载结果。保存失败保留输入，替换海报仅更新目标预览和缩略图。
- [x] **17 分批任务中断核查**　[刮削队列回归](../tests/scrape_governance_test.rs#L652)从实际扫描入口注入第二批入队失败和结算失败。多批任务复用扫描恢复记录，首批提交前保留重扫入口，释放库级调度权后唤醒恢复线程。失败的结算同时回滚任务删除和刮削状态。重复入队时，首批 256 行的重写次数从 256 降到 0。重扫恢复 257 条不同的 NFO 简介。此次验证覆盖数据库任务和目录变更，不保证第三方 Webhook 跨进程恰好投递一次。
- [x] **18 远程媒体探测**　[本机 HTTP Range 回归](../crates/emby-media/src/probe/tests/remote.rs)中，带 1 MiB 字体附件的 MKV 请求 1 次，读取 1,066,436 字节。尾部索引 MP4 请求 3 次，读取 66,535 字节。断连和取消各在发送 8 字节后触发。扫描取消现可中止远程读取，并发额度保留到 FFmpeg 实际退出。未改变探测调度。

2026-12-30 验证通过工作区单测 1,740 项，媒体探测关闭和开启原生特性各 99、111 项，隔离 PG19 数据库 21 项、任务 50 项、服务端 25 项和接口集成 475 项，管理端单测 141 项及 Chromium 回归 9 项，Python 195 项。格式化、Clippy、管理端构建和两项工程守卫通过。临时库、故障演练挂载和隔离 PG19 容器均已清理。

后续补查通过 1,743 项工作区单测、476 项接口集成测试、96 项 PG19 专项和 197 项 Python 测试。已修复源端锁在演职员或图片导入失败时提前生效，以及附件接口错发容器或视频编码头的问题。[接口成功路径复核](pg19-business-sql-review.md#仅有错误响应的-41-个操作)记录新增的 18 个成功路径及剩余 23 个操作的分类。

## 有外部条件时验证

- [ ] **19 OpenSubtitles 下载正向验收（低优先级，暂缓）**　具备有效授权和下载额度后，验证获取字幕内容和保存到条目的两个接口，核对字节、语言和回读。当前只覆盖错误路径。
- [ ] **20 发布流水线实测**　[本地改动](development.md#发布镜像构建)已通过 9 项离线回归，尚未推送。下次获准发布时记录两个架构的预编译与复用情况、五项 CI 结果、镜像内二进制一致性和总耗时。对照 v0.1.2 区分等待与实际编译时间。
