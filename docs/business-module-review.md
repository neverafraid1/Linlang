# 业务模块审查台账

2026-12-30，以本地提交 `f9992c2` 为基线。编号对应[资源操作与回归用例](database/resource-review.md)。按资源分批核对入口、领域调用与持久化，再从写入表和后台作业反查消费者。每行列出重点路径和代表性回归，动态验证范围见文末。

## 本轮范围

| 审查深度 | 场景及编号 |
|---|---|
| 重点复核 | 重导播放列表、合集和播放历史（1、2、26、29）。从原有成员和历史键反查写入者，验证同值重放、重排、删除和归属冲突，检查实际改行数 |
| 重点复核 | 扫描、监听和资料发布（7、13–15、35）。跟踪文件变更、重扫、取消、补图到通知和缓存失效的顺序 |
| 重点复核 | 播放源、音轨、字幕和日志（19、22–27）。核对选中版本、播放清单、实际读取、暂停和停止结算 |
| 分批复核 | 账户、鉴权和设备（16–18），再看会话、偏好与个人数据（19–21）。交叉核对登录、撤销、活动回写、收藏及播报 |
| 分批复核 | 智能合集、榜单和虚拟库（3–5），再看实体库、条目和剧季集（6、8、9）。检查成员及父行更新、同值保存、首页显示顺序、版本和来源时长 |
| 分批复核 | 人物、分类、发现与搜索（10–12）。从词典值查回条目，检查 ID、范围、投影及分页，沿个人历史和虚拟库追踪推荐候选 |
| 分批复核 | 调度、Webhook、Scrobble（28、30、31）。核对设置、排队、取消、回执和结算 |
| 分批复核 | 系统、增强设置和备份（32–34）。比对保存值和生效值，核对恢复失败与下次启动 |
| 分批复核 | 直链与目录浏览（36、39），再看封面生成和 Posterizarr（37、38）。核对路径解析、按需取材、发布和失效 |

## 入口清点

从 [Axum 路由声明](../crates/emby-api/src/routes)提取的 376 条路径、472 个方法与路径组合，按方法、路径、处理函数逐条对照[接口清单](pg19-http-sql-coverage.tsv)，无漏项或改名。35 个路由分组和以下 39 组业务是多对多关系。同一条播放请求可同时经过会话、进度、轨道、日志和报表。历史 SQL 与后台调用见[指纹复核](pg19-http-sql-recheck.md)。入口清点、代表性计划检查及 HTTP 回归分别记录。没有重新采集全部 HTTP SQL 指纹。

## 编排与媒体库

| 编号与资源 | 核对路径与处置 | 回归入口 |
|---|---|---|
| 1 播放列表 | 修复 Emby 重导时删除再插入全部成员的问题。以内容及出现次序匹配已有成员，重排保留 PlaylistItemId，同序且有空档时不整理序号 | `test_emby_migration_preserves_containers_on_post_lock_missing_and_malformed_dto` |
| 2 合集 | 修复导入与规则同步重复写。按内容合并，保留加入时间，区分漏项和明确清空。手动改名、简介、提供商无变化时保留修改时间。取消未收藏的合集不再创建空关系，历史 false 行仍按未收藏读取 | `collections_smart_adoption_and_external_list_item_id_preservation` |
| 3 智能规则 | 修复调度遇到同一规则手动同步时取消未生效的问题。反查接管、解绑、删除与发布的父行锁顺序。新建或接管时仅改写一次合集主行，改名和换成员合并更新，成功同步仍记录 LastSyncedAt | `cancelling_while_a_manual_sync_owns_the_rule_skips_scheduled_work`、`smart_collection_adopt_external_ids_boxsets_view_library_scope_and_date_played_top_n` |
| 4 外部榜单 | 修复无效响应覆盖已有快照及整榜替换。按上游条目保留稳定行，处理分页与位置互换。来源按集合、置顶按实体顺序变更。重放跳过主行及关联库，超过 100 个去重后的置顶编号返回 400。分页矛盾拒绝发布，取消不记失败 | `external_list_snapshot_rejects_damage_and_preserves_unchanged_rows`、`external_list_mdblist_virtual_library_full_chart_and_missing_items`、`external_list_collection_sync_with_pinned_and_full_chart` |
| 5 虚拟库 | 核对规则预览与发布、真实成员与缺失条目、源库限制和管理模式切换。规则目录只查虚拟库。预览只取基础字段和主图，重复保存不写库或失效缓存 | `virtual_library_admin_crud_templates_preview_and_guards` |
| 6 实体库和视图 | 修复保存库显示顺序时整行加载库配置及相同设置重复清缓存。限定可见库，保留系统合集隐藏规则。重复保存和导入跳过无效更新，改名不重载目录监听。损坏的显示顺序阻止读取及覆盖，旧版空列表与明确隐藏全部保持区分 | `smart_collection_adopt_external_ids_boxsets_view_library_scope_and_date_played_top_n`、`test_rename_virtual_folder_requires_auth` |

## 目录、元数据和扫描

| 编号与资源 | 核对路径与处置 | 回归入口 |
|---|---|---|
| 7 内容与文件版本 | 修复同路径换片沿用旧时间轴。版本按完整路径区分，变更签名和补探测保留同一文件的章节 | `db_multiversion_test`、`resilience_test` |
| 8 条目读写 | 修复指定 ID 混合人物、库、合集时先展开明细再分页。手工补丁区分字段缺失、显式空值和锁定。拒绝空白名称、无效工作室及链接，按播放源的有效时长比较版本，避免被数据库修正后仍更新修改时间 | `virtual_person_fallback_pages_filtered_profiles_and_merges_media`、`manual_metadata_edits_preserve_omissions_and_replace_provider_bindings`、`scalar_edits_distinguish_omission_clear_and_invalid_values` |
| 9 剧季集 | 修复重刷整剧远端单集目录。按季集坐标合并，先过滤本地已有及无日期记录再分页。缺集及待播按开关计算总数，只为当前页读取所需剧图与缩略图 | `virtual_episode_pages_exclude_local_and_undated_entries_before_counting`、`leaf_repositories_roundtrip_upserts_returning_and_filters` |
| 10 人物 | 修复部分人物解析失败覆盖署名，完整批次按署名序号合并。人物身份、职务和头像分开核对。按人物 ID 查一条可见署名即可判断能否收藏。取消仅删除有效收藏。父级范围关闭总数时检查生成的 SQL | `reimport_preserves_incomplete_credits_and_accepts_explicit_clear`、`person_credits_test`、`people_page_live_count_and_lateral_name_lookup` |
| 11 分类与标签 | 修复工作室筛选的范围及大小写匹配，兼容两种历史编号。核对词典分页前去重。标签大小写代表值固定。容器、音视频和字幕的筛选与词典值统一，包含次视频流 | `seaorm_batch3_taxonomy_test`、`resilience_test`、`genre_taxonomy_crud_and_scoped_facets_prefixes_ratings_dictionaries` |
| 12 发现与搜索 | 核对 NextUp、推荐候选批读和剧名变更后的父项检索。推荐区分人员身份和职务，同作品多个版本只计一次。虚拟库推荐限制观看历史、冷启动和候选范围，保留 Fields 投影。相似项尊重总数开关，NextUp 零条请求跳过载荷查询 | `series_and_season_renames_keep_episode_search_keys_local`、`browse/discovery/tests.rs`、`person_favorite_recommendations_parent_id_env_json_download_and_capabilities` |
| 13 图片 | 修复补图覆盖并发上传、重新识别后旧来源发布、替换整个图片组。只改变化的槽位，同一内容修复缺失文件时防止旧清理误删 | `images_compaction_reference_checks_and_user_collection_lock_order` |
| 14 扫描与监听 | 修复中断和增量扫描误记完整扫描时间。无变化不清读缓存，批内逐文件响应取消，按路径查重，确定有待删内容后才取删除预算 | `full_scan_reconcile_aborts_when_mount_backoff_recorded_even_with_mass_delete`、`batch_stops_between_items_without_processing_duplicates` |
| 15 识别与刮削 | 修复批读错误退化成逐条查、失败继续下一阶段。保留已启动任务的收尾与已完成的通知 | `batch_load_skips_removed_rows_and_drains_started_work_on_error`、`cancellation_during_phase1_skips_phase2` |

## 账户、会话与个人数据

| 编号与资源 | 核对路径与处置 | 回归入口 |
|---|---|---|
| 16 初始化与账户 | 核对首个管理员、配置复制和改名后附加用户的显示。只写确实变动的名称或配置。创建、改密、策略和删除的必要审计在已有事务内完成。相同策略跳过修改和撤销，公开列表不加载凭据与私有配置 | `session_additional_users_follow_rename_and_deletion`、`assert_configuration_copy_isolates_accounts`、`test_last_active_administrator_cannot_be_deleted_demoted_or_disabled` |
| 17 鉴权与密钥 | 修复并发等待旧令牌查询时沿用过期状态。核对禁用、撤销和 API Key 身份。仅受理的会话更新活动，迟到心跳不写已退出会话。密钥和设备列表共用分页语义 | `cold_token_waiters_use_live_session_and_device_state_after_load`、`assert_api_key_revocation_from_two_devices` |
| 18 设备 | 核对内部注册编号、客户端标识、重配对、禁用和会话归属。删除按解析时的注册身份执行。相同自定义设备名不写，空页和短页减少额外查询 | `assert_device_identifiers_and_options`、`test_auth_policy_disabled_sync_public_user_id_login_and_device_rejection` |
| 19 会话与队列 | 修复上集迟到的停止和不完整队列覆盖当前状态。复核 WebSocket 撤销、播放会话冷读及活动写回重试。远程控制先验证对象和目标 ID，非法输入不下发 | `delayed_completion_and_stop_cannot_change_the_next_episode`、`partial_queue_and_malformed_stop_preserve_items_and_entry_ids` |
| 20 用户偏好 | 修复反复保存客户端显示设置、链接与类型化配置导致无效写入。无变化仍成功，找不到用户仍报错。客户端偏好和类型化设置只查对应 JSON 键，区分显式空值和缺失 | `private_preferences_survive_configuration_edits_and_preserve_client_identity` |
| 21 进度与收藏 | 修复重复暂停、收藏和隐藏续播重复更新及事件。核对内容级收藏与文件级时长、切集时未落库的位置。空白条目取消收藏或隐藏不落空行。相同进度重导不写，手动清除仍保留阻止旧状态回流所需的时间 | `synchronous_pause_keeps_only_the_resume_write_in_the_batch`、`seaorm_batch2_playstate_test` |

## 播放与统计

| 编号与资源 | 核对路径与处置 | 回归入口 |
|---|---|---|
| 22 音轨 | 修复记忆剧集和单文件选择时两表同值写。改变其中一侧时另一侧的行版本不变 | `leaf_repositories_roundtrip_upserts_returning_and_filters` |
| 23 来源与探测 | 修复相同探测结果重复更新。使用既有锁复核文件身份，保留字幕。详情返回同作品多来源时按实际依赖失效 | `concurrent_probe_and_subtitle_edits_keep_both_stream_lists_in_sync` |
| 24 播放与下载 | 修复 HLS 主列表始终采用首轨属性和换片重用旧 BIF。核对选轨、分段授权、Range、下载策略和转码复用 | `hls_direct_stream_attributes_only_emit_complete_supported_codec_sets`、`ensure_bif_singleflights_passes_skip_frame_nokey_and_preserves_index_on_failure` |
| 25 字幕与时间轴 | 统一旧字幕的内外置判断、章节数字字符串解析。补片头保留片尾，相同章节图不重写。按版本和槽位核对提取、上传与探测 | `only_embedded_subtitles_need_the_mount_guard`、`directory_rename_escapes_like_wildcards_and_chapter_marker_updates_preserve_existing_images` |
| 26 播放报表 | 修复快照重复落库及旧快照回退。重导历史保留最长时长、补缺失关联，区分已同步和跨用户冲突 | `playback_reporting_fk_23503_fallback_streaming_heatmap_and_analytics` |
| 27 活动记录 | 开始和停止时一次查出用户名和本次设备名，去掉整个会话读取。省略 ItemId 仍显示当前片名，以前的事件保留原文 | `check_report_rollback`、`assert_prune_respects_boundary_and_cancellation` |

## 后台与外部服务

| 编号与资源 | 核对路径与处置 | 回归入口 |
|---|---|---|
| 28 调度 | 修复快速批次重复写任务进度。核对执行身份、取消和完成通知。同一间隔重复保存保留下次执行时间。智能合集报错与榜单部分失败传到调度结果 | `fast_batches_bound_progress_writes_and_report_completion_once`、`tasks::pg19`、`builtin_reinitialization_never_overwrites_custom_schedule`、`smart_collection_failure_reaches_scheduled_task_result` |
| 29 Emby 导入 | 修复重导资料、章节、播放历史与容器的重复写。单实例入口互斥，阶段取消保留已提交批次 | `shutdown_during_next_playback_window_preserves_committed_batch`、`emby_migration_test` |
| 30 Webhook | 脱敏配置原样保存保留时间戳和排队通知。内存未加载订阅时重新读库。核对范围变化和已移动的项目。嵌套播放流复用脱敏逻辑，限制认证失败去重窗口，查库失败不作为匿名事件发送 | `test_webhooks_emby_rest_contract_and_permissions`、`item_subscribers_require_the_actual_library_and_reject_moved_items`、`auth_failure_burst_keeps_the_deduplication_window_bounded` |
| 31 Scrobble | 修复倍速播放误判拖动及接受不完整成功回执。按账号检查失败重试和游标归属。只增删变更的排除库关系。回执需要明确动作，合并文件只有确认已看才提交其余集 | `variable_rates_preserve_real_seeks_and_the_keepalive_deadline`、`scrobble_test`、`scrobble_receipts_require_an_explicit_action`、`test_scrobble_realtime_dual_provider_batch_and_exclusions` |
| 32 系统与品牌 | 修复设置原样保存重写，按键过滤批量更新。复核系统配置、日志和静态内容的读取边界。局域网发现地址在保存、读取与启动时统一检查，拒绝含凭据或缺少主机的地址 | `check_server_partial_settings`、`persisted_settings_test`、`unsafe_persisted_discovery_url_cannot_be_published_or_logged` |
| 33 增强与编码 | 核对持久化配置损坏、局部覆盖及按库比较，避免一次更改导致全目录更新。按生效值比较。缺失或稀疏配置原样保存不会补写整份默认值或唤醒监听器 | `invalid_imported_enhancements_are_rejected_before_target_lookup`、`persisted_settings_test`、`saved_encoding_options_preserve_new_nested_defaults` |
| 34 备份与恢复 | 修复备份暂存和活跃目录互相嵌套可能引发的递归复制和恢复覆盖。核对归档清单、回滚与引用文件。上传检查拒绝文件冲突，恢复标记完整写入后独占发布。上次恢复中断时，在关闭连接池前拒绝再次恢复 | `staging_and_live_trees_must_be_disjoint_before_backup_or_restore`、`an_interrupted_restore_preserves_the_recovery_point_and_blocks_startup`、`inspection_rejects_unrestorable_file_collisions` |
| 35 CloudDrive | 修复每个变动都读取整份库配置。每批只取物理库 ID 和路径。隔离坏库，目标不明的改名不推断为删除 | `blocked_prefetch_allows_exact_file_events_and_cancels_independently`、`media_update_path_targets_only_containing_libraries` |
| 36 直链 | 核对缓存键中的配置、设备和文件身份，下载、直放、预取的分支和 Range 行为。同值保存不改行，保留已解析的签名缓存。修改配置、主动清理及诊断仍各按原有语义处理 | `wan_direct_play_redirects_ranges_and_suppresses_session_prefetch`、`real_item_test_bypasses_cache_and_clear_forces_fresh_remote_resolution` |
| 37 封面 | 核对手工覆盖、物理库、虚拟库和合集目标。发布时复核 TMDB 身份和槽位。定向批量按请求编号选库、合集和主图。系统合集只取启用用户的策略。单合集按评分或入库时间在 PG 排序，分批取图，保留置顶、同分顺序和随机种子。相同配置不补写默认值 | `cover_generator_config_preview_and_generate_for_physical_virtual_and_collection`、`cover_generator_batch_respects_manual_covers_and_exclusions`、`collection_cover_pages_preserve_rank_pins_and_seed` |
| 38 Posterizarr | 修复按项重复读候选与图像截断仍发布。按版本批读，发送前复核分组，下载后校验像素与目标身份。事件两次查询按需投影。提供商明确无素材才尝试伴生路径，403 直接记错，同图不重复发布 | `mixed_episode_queue_reads_each_other_show_once_and_rechecks_matches`、`posterizarr_asset_updated_respects_scope_and_lock`、`falls_back_to_poster_assets_when_provider_api_returns_404` |
| 39 环境浏览 | 核对挂载链接、目录边界、写探测与临时文件归属。目录浏览除共用鉴权外没有业务 SQL。非法路径返回 400，根目录不再把自身当父级。GET 和 POST 的目录过滤默认值沿用各自契约 | `directory_listing_follows_mount_links_without_lossy_filename_aliases`、`parent_path_stops_at_the_filesystem_root`、`malformed_filesystem_paths_are_client_errors` |


## 跨资源核对

| 起点与结果 | 实际检查 |
|---|---|
| 账户与设备变更 → 会话、心跳和远程控制 | 账户必需审计与账户数据同时提交。撤销后检查已排队的活动写回，重复操作不再清缓存。控制消息在进入会话队列前校验 |
| 来源库与版本 → 榜单与合集 → 用户视图 | 逆序或重复的来源库、同一实体的不同文件均重放两次。对照榜单、来源、置顶及关联库行，检查排序、命中数与缓存。视图损坏时读写都拒绝，原行保持不变 |
| 名称与字段编辑 → 检索、分类和推荐 | 词典返回值反查原条目。按虚拟库限制同一作品的历史和候选版本。手动填写与实际播放源冲突的时长不改版本行 |
| 详情 → 本地与共享缓存 → 个人状态 | 先让两名用户同时请求一个版本，随后只失效第二名用户的响应和进程内共享详情。检查第二名用户的收藏状态，最后按版本失效并复查第一名用户的收藏 |
| 播放 → 会话、报表、Webhook 与 Scrobble | 对照迟到的停止、同一会话的多集进度、合并文件、异常回执和重复事件。验证远程播放地址脱敏、只按失败账号重试与本地记录边界 |
| 调度 → 榜单、智能合集和图片发布 | 同一间隔重放不推迟执行。损坏的智能规则保留原成员并把失败传到调度结果。封面定向批量限定目标，远端图像发布时复核目标身份与锁 |
| 备份 → 文件与恢复窗口 | 临时目录验证重叠、冲突、回滚及恢复中断标记。未在真实数据上执行恢复 |

## 写入量验证

除下表的计划实测，还在隔离数据库通过 `xmin`、关联行是否存在、修改时间、审计条数及缓存失效次数核对同值重放。行版本能揭示无效更新，不能测出全部 WAL、索引维护和行锁开销。心跳、同步成功时间和阻止旧进度回流的时间仍保留业务所需的写入。

用独立的 PG19 临时库和合成数据，对仓库中的原始语句执行 `EXPLAIN (ANALYZE, WAL, COSTS OFF, TIMING OFF, SUMMARY OFF)`。下表只统计目标表的变更行，锁、索引维护、父行写入和端到端耗时另计。

| 场景 | 数据与动作 | 执行计划和结果 |
|---|---|---|
| [播放列表](../crates/emby-db/src/repo/playlists.rs) | 1,000 个列表各 100 项。向第 2 个原样重放，再交换首尾 | `idx_playlist_items_playlist_sort`，原样重放在一次性条件处跳过合并，交换更新 2 行，保留 98 行 |
| [合集](../crates/emby-db/src/repo/collections.rs) | 同样规模与动作 | `idx_collection_items_collection_sort`，原样不写，交换更新 2 行。稀疏排序号和父行由集成用例核对 |
| [播放历史](../crates/emby-db/src/repo/playback_reporting/write.rs) | 10 万行中重放 200 条，再把其中 1 条已有时长缩短后重放 | `playback_activity_source_import_key_unique`，同一条批量请求内查键 200 次。首次无写，第二次只更新 1 行 |

播放历史的同值过滤依据语句开始时能看到的行。单实例导入入口由 `try_begin_emby_migration` 互斥。绕过入口直接并发调用仓储写相同键时，冲突分支可能重复更新一次。当前不增加新锁。

## 单合集封面读取验证

在隔离 PG19 中生成 1 万部电影，每部一张主图，100 个合集各 1,000 个成员。对集成测试实际发出的选材和路径查询执行 `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`。评分和最近入库两种排序在自定义计划与通用计划下均命中 `idx_collection_items_collection_sort`、`media_entities_content_idx` 和 `images_entity_slot`。九宫格首批用 top-N 排序返回 46 个 ID，末项只用于判断是否还有下一页。应用一次查询前 45 个成员的图片路径，读够 9 张就停止。

数据库仍要检查目标合集的全部成员才能决定排名。缺失图片槽位的成员不参与评分和时间排序。若图片已有记录但文件不可读，应用会增大下一页的 ID 数量，减少重新排序次数，图片路径仍按原批量读取。随机模式需保留所有成员的位置供固定种子洗牌，无可读槽位的成员只占位，洗牌后跳过。

## 业务精简复核（2026-12-30）

按五批核对 18 项。以下定向集成用例数按批次记录，包含重复覆盖，不与全量回归相加。

| 批次 | 改动与必须保留的行为 | 定向 PG19 用例 |
|---|---|---|
| 合集、播放列表、分段视频 | 合集和播放列表每页共用投影规则，重复成员保留各自的条目编号。合集成员计数由详情或显式字段触发，禁图时省去标签查询。分段视频一起取 ID 和路径，最终仍核对可见性和分段序号 | 4 |
| 元数据、刮削、根目录 | 问题列表仅取展示所需字段。版本归属和可重试时间一次判断，永久失败保留手动重试。全局根目录提前判定是否接受 Folder，保留用户根目录原有语义 | 8 |
| 头像、会话、播放源、报表 | 用户和头像槽位一次左连接。会话摘要仅计数，详情保留队列顺序。明确选择当前文件且技术信息完整时跳过其他版本查询。统计跳过已排除的排行，沿用 SQL 排序和条数限制 | 11 |
| 任务、Scrobble、外部榜单 | 结算传入完整领取身份和动作，首写与重试共用入口。三种远端播放状态共用绑定和内容身份校验，每批单独提交。榜单创建和删除直接使用仓储，保留提交后的缓存和图片清理 | 28 |
| 导入、Webhook、增强设置、云盘、Posterizarr | 收藏按每批 200 条查来源及当前状态。播放通知只取客户端字段。增强设置读取物理库和显式目标，保留无效目标的错误区分。云盘改名复用目标库匹配。剧和季通知沿用逻辑单集代表及排序，只取第一集 | 69 |

### 片单身份与收藏写入

- 个人播放列表按目标用户、来源服务器和来源片单编号区分。两个用户导入同一片单时可以引用同一个内容，成员和顺序各自保存。Emby 合集按来源服务器和来源合集编号区分，收藏属于用户。外部榜单由管理员创建，快照按本地榜单编号保存，同一来源创建两份会保留两份快照。
- 在隔离 PG19 中按仓库表约束插入两名用户、两份相同来源的个人片单和一个内容，删除一人的成员后另一份仍有一项。同一 TMDB 来源的两条外部榜单记录分别保存了一个条目。此项验证数据库关系，未请求外部服务。
- 合集来源映射与当前收藏状态一次关联读取，去掉导入期间的合集映射副本。重复来源按输入次数记账，缺失映射按跳过计数，只有需要写入的批次才开启事务。写前按用户删除相同的顺序先取得用户键共享锁，避免批次先更新旧的 false 关系，再插入新关系时与级联删除相互等待。回归见 [check_boxset_favorite_batch](../tests/emby_migration_test.rs)。
- 使用 5 万个合集、10 万条收藏关系，按上述查询的等价 SQL 一次查 200 个来源编号。自定义计划和通用计划均使用 `collections_source_identity_unique` 和 `user_collection_collection_idx`，数据库内部对收藏关系进行 200 次索引查找。未增加索引或迁移。

### 本次精简验证结果

工作区单测通过 1,724 项。另在独立 PG19 临时库通过默认模式集成 461 项、数据库专项 21 项、任务专项 50 项、服务端专项 24 项。数据库专项首次运行时，模式往返测试因临时库名校验拒绝运行，改用指定的 `linlang_db_unit_test` 重跑全部通过。格式检查、工作区全部目标的 Clippy 严格检查和 `git diff --check` 通过。架构与运行时守卫均为零违规，Python 守卫相关测试通过 152 项。本次未重跑 Redis 模式及真实外部服务测试，未做端到端耗时压测。

## 保留行为与验证边界

- `/Search/Hints` 延续空数组兼容响应。实际搜索通过条目查询的 `SearchTerm` 路径验证。任务的 `MaxRuntimeTicks` 只校验、保存和回传。调度记录保留下次时间，未记录具体命中的触发器，未把此字段作为全部任务的强制中止条件。
- 大合集、超大虚拟库、显式多音轨编码筛选的成本未做实库量化。外部导入缩减根目录仍由后续扫描对账。
- 恢复前归档检查记录文件名以发现冲突，内存随归档条目数量与路径长度增加。实际解包仍逐文件处理。外部接口只使用模拟服务，未验证真实上游在回执丢失时的投递次数。

## 此前审查回归结果

- 单合集封面优化后定向验证通过 23 项相关单测、5 项隔离 PG19 集成测试（`cover_generator_test::`、`seaorm_batch2_curation_test::`）。新增回归覆盖缺文件补页、置顶去重、跨页背景图、同分顺序、排除项和固定种子。格式、工作区 Clippy、工程守卫和 PG19 台账检查通过。以下全量结果保留自此前审查。
- 工作区单测通过 1,720 项，使用 `cargo test --workspace --exclude emby-integration-tests --frozen`。媒体模块关闭默认特性通过 99 项，启用 `native-probe` 通过 109 项。格式化和全工作区 Clippy 通过，架构与运行时守卫均为零违规。
- 使用两套隔离 PG19 临时库运行同一集成套件。默认模式 460 项通过，设置 `LINLANG_TEST_REDIS_URL` 连接一次性 Redis 8 后再次 460 项通过。数据库专项通过 21 项，任务专项通过 50 项。导入和外部服务使用合成数据、模拟上游与本地测试文件。
- 两次全量之后，单独扩展并在两种模式下复跑 [多用户详情回归](../tests/media_versions_test.rs) 的 `cached_detail_retry_updates_both_views_of_one_file`。全套首次开启 Redis 时，内存缓存已处理重复请求，Redis 统计为 0 次命中。定向测试使用本地条目零 TTL 和用户响应失效，保留 Redis 键。隔离实例实际增加 1 次命中。逐连接核对预备语句次数，开启 Redis 时重读详情没有执行宽投影和多版本查询，关闭时各执行 1 次，显式失效版本后两种模式均各执行 1 次。可见性与用户数据仍单独检查。
- 服务端重启恢复会消费库级恢复计划，执行全库扫描。该用例与其他建库用例并行时发生过一次路径唯一键冲突。现为其创建独立临时库，保留并发和原有约束，断言失败时也清理数据库。修复后服务端 24 项并行测试通过。
- 新增用例同时覆盖旧字幕没有外置标志、章节数字字符串和未知目录的改名事件，见 `legacy_subtitle_paths_are_classified_before_the_dto_loses_the_flag`、`chapter_offsets_roundtrip_through_the_existing_dto` 和 `invalid_roots_isolate_changes_without_turning_renames_into_deletions`。
- 管理端在隔离开发容器内运行 126 项测试并构建通过。Python 工程与工具测试通过 188 项，其中 171 项在开发容器，11 项对照守卫及 6 项 PG19 工具测试在宿主机。
- 默认工作区跳过 100 项，另在隔离 PG19 执行其中 95 项。本次没有执行真实 CloudDrive2 探测、3 项独立 Redis 用例及 PostgreSQL 专用恢复演练。开发容器内 pg_dump 和 pg_restore 为 17，未用它们对 PG19 操作。备份目录、标记与解包测试使用临时路径。未做耗时压测，未对生产实例或真实媒体执行任何操作。
