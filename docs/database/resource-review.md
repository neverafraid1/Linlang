# 按资源核对用户操作与数据归属

排查一个场景时，先从入口确定实际读写对象，再由主键、外键和删除规则反查所有使用者。表内给出各组的代表行为和回归用例，字段约束见[数据字典](fields.md)。用例链接指向断言或包含断言的辅助函数，悬停可查看函数名。

业务审查的处置、写入量和验证范围见[业务模块审查台账](../business-module-review.md)。

## 跨资源场景

| 用户操作 | 需要保持的行为 | 回归用例 |
|---|---|---|
| 目录下架与重新接入 | HTTP 新建库，处理入队的扫描事件，读取本地 NFO，设置收藏和进度并加入合集、播放列表。移除目录保留原文件，清除旧路径、图片和排队资料的引用。重新接入后文件编号可以变，收藏、进度和成员身份仍可恢复。 | [集成](../../tests/high_value_contracts_test.rs#L403 "library_refresh_restores_curated_items_and_user_data_after_directory_reattach") |
| 文件变动和重扫 | 连续替换同一路径时保留最新的文件大小，早先的探测结果不能覆盖新文件。改名保留字幕、图片与队列的路径归属。 | [PG19 1](../../crates/emby-server/src/tests.rs#L1661 "rescan_preserves_uploaded_managed_subtitles_while_syncing_sibling_subtitles") · [集成 2](../../tests/clouddrive_test.rs#L861 "test_rename_path_migration_preserves_watch_history_and_atomic_orphan_and_subtitles") |
| 手动编辑与自动刮削 | 自动重试未到期或已经停止时，明确修改的本地 NFO 和图片仍然生效。手工锁定的字段不被改写。 | [PG19](../../crates/emby-server/src/tests.rs#L3535 "watcher_incremental_sidecar_refresh_updates_changed_slots_and_nfo_only") |
| 剧名修改与播放事件 | 剧名和季名改变后，单集详情的 Etag 跟随显示名变化，重扫不改写原标签。搜索匹配当前父项，新通知和活动记录使用新名称，旧记录保留原文。 | [集成 1](../../tests/seaorm_batch3_item_aux_test.rs#L16 "series_and_season_renames_keep_episode_search_keys_local") · [集成 2](../../tests/high_value_contracts_test.rs#L700 "test_scoped_search_ancestors_acl_and_per_user_item_counts") · [集成 3](../../tests/webhooks_test.rs#L498 "test_webhooks_playback_ordering_strm_sanitization_and_events") |
| 导入与播放 | 按文件导入已有库，重跑后从 PlaybackInfo 跟随播放地址，检查实际字节与音轨。只对选定文件补齐探测值，同时清除引用这份播放源的本片详情缓存。 | [集成 1](../../tests/emby_migration_test.rs#L4256 "test_emby_direct_migration_without_scanner_skips_ghosts_and_supports_cancel") · [集成 2](../../tests/media_versions_test.rs#L1893 "cached_detail_retry_updates_both_views_of_one_file") |
| 开始、暂停和恢复 | 同一播放实例重复开始只计一次。中间一次进度上报省略暂停标志时，保留状态，下一次恢复仍会记入报表。 | [用例 1](../../crates/emby-app/src/playback/tests.rs#L92 "time_update_omitting_instance_and_pause_does_not_swallow_resume") · [用例 2](../../crates/emby-app/src/playback/plan.rs#L311 "repeated_start_forwards_pause_without_completing_from_the_opening_seek") |
| 续播、已看和重置 | 同片 120 分钟和 240 分钟两个文件，长版看到第 114 分钟可续播，短版同一位置达到完播阈值。手工标记已看会清除续播，恢复未看按内容重置。 | [集成 1](../../tests/playback_reporting_test.rs#L53 "test_playback_reporting_lifecycle_legacy_and_emby_endpoints") · [集成 2](../../tests/seaorm_batch2_playstate_test.rs#L433 "playstate_heartbeat_guard_unplayed_import_protection_and_resume_index") |
| 榜单发布到合集 | 置顶和自动匹配到同一内容时按内容去重。智能合集先选每部影片的最高排名，再截断。开启显示缺失项时，详情计数与完整列表一致。 | [集成 1](../../tests/external_lists_test.rs#L759 "external_list_collection_sync_with_pinned_and_full_chart") · [集成 2](../../tests/virtual_libraries_test.rs#L2044 "smart_collection_adopt_external_ids_boxsets_view_library_scope_and_date_played_top_n") |
| 密钥、设备和密码登录 | 同一密钥可以服务两台设备。撤销密钥清理两台设备上的关联会话，保留同一设备上的密码登录。 | [集成 1](../../tests/sessions_test.rs#L388 "test_create_api_key_requires_auth") · [集成 2](../../tests/sessions_test.rs#L534 "check_login_and_key_on_one_device") |
| 挂载设置和字幕提取 | 配置载入失败时拒绝新启动的内嵌字幕提取。已有缓存继续可读。未配置挂载时本地提取照常工作。 | [用例 1](../../crates/emby-app/src/subtitles/tests.rs#L114 "unavailable_mount_policy_blocks_only_uncached_embedded_subtitle_extraction") · [用例 2](../../crates/emby-app/src/playback_info/tests.rs#L144 "clouddrive_subtitle_guard_fails_closed_on_cold_error") |
| 备份和恢复 | 用独立库验证续播文件、实际时长和密钥会话的恢复。截断的备份和包含无效任务计划的完整备份都应触发回滚，旧库可读，原配置文件保留。 | [PG19](../../crates/emby-app/src/backup/tests.rs#L1227 "postgres_dump_restore_and_automatic_rollback") |

### 同一内容的两种时长

在断网的临时 Emby 4.10.3.0 中，用相同 TMDb ID 的两份本地文件核对了详情、手工标记、播放上报和续播。每份文件的详情会同时列出两个播放源，当前文件在前。通过 `GroupItems=false` 导入时，每个文件单独返回。

| 操作 | Emby 对照结果 | Linlang 的处理 |
|---|---|---|
| 手工标记已看或未看 | 两版一起变化，位置归零 | 同一用户与内容只写一行，清除续播文件 |
| 240 分钟版看到 114 分钟 | 两版都未完播，长版详情显示 47.5%，短版显示 95% | 保留绝对进度，各自按文件时长显示百分比 |
| 120 分钟版看到 114 分钟 | 两版都已看 | 以实际播放文件判断完播，清除进度 |
| 上报短版条目 ID，实际选择长版播放源 | 实测长版 114 分钟也会判完播 | 以已解析的长版时长判断，保留续播 |
| 续播 | 可能返回默认版本 | 优先返回上次文件，下架后保留内容历史 |

对照范围仅限这组样本。文件只有同名或位于同一目录时，不能据此推断属于同一内容。不同剪辑之间没有时间轴映射，切换文件时不换算场景位置。

## 资源内的操作和归属

### 合集、播放列表与媒体库

| 资源和入口 | 归属与数据来源 | 关键行为 | 回归用例 |
|---|---|---|---|
| 1. 播放列表<br>`/Playlists`、`/Items/{id}` | 列表 ID、成员出现编号<br>`playlists` `playlist_items` | 追加时允许同一影片出现多次，移动和删除按成员编号，离线位置保留。改名或调整顺序会更新修改时间，重复提交且内容未变时保留 ETag。 | [集成 1](../../tests/items_test.rs#L3528 "playlist_edits_advance_the_detail_and_sort_revision") · [集成 2](../../tests/seaorm_batch2_test.rs#L869 "playlists_duplicate_entries_visibility_and_repeated_id_reorder") |
| 2. 合集<br>`/Collections`、`/Items/{id}` | 合集 ID、内容 ID<br>`collections` `collection_items` `user_collection_data` | 个人合集按内容去重，重复增删不改时间。自动管理期间详情不显示可删除。 | [集成](../../tests/items_test.rs#L2063 "box_set_membership_changes_advance_modified_time_and_etag_only_once") |
| 3. 智能编排规则<br>`/Linlang/VirtualLibraries`、规则同步 | 目标合集 ID<br>`smart_collections` `collections` `collection_items` | 接管一次写入简介、锁定和管理来源。先按内容保留排名最高的副本，再应用数量上限。 | [集成 1](../../tests/virtual_libraries_test.rs#L1526 "smart_rule_collection_crud_sync_boxset_visibility_and_mode_switch") · [集成 2](../../tests/seaorm_batch2_curation_test.rs#L590 "check_smart_membership_refresh") |
| 4. 外部榜单<br>`/Linlang/ExternalLists`、榜单同步 | 榜单 ID、排名、置顶条目<br>`external_lists` `external_list_items` `external_list_sources` `external_list_pins` | 普通分页先确定排名和缺项，再读取当页资料。置顶、去重和范围规则在列表、计数、封面之间一致。 | [集成 1](../../tests/external_lists_test.rs#L280 "external_list_mdblist_virtual_library_full_chart_and_missing_items") · [集成 2](../../tests/external_lists_test.rs#L759 "external_list_collection_sync_with_pinned_and_full_chart") · [用例 3](../../crates/emby-catalog/src/charts/evaluation.rs#L774 "rank_filters_and_paging_preserve_missing_slots_before_hydration") |
| 5. 虚拟库<br>虚拟库预览、保存与浏览 | 虚拟库 ID、来源库 ID<br>`libraries` | 保存和预览校验来源。浏览只读所选实体库，来源为空直接返回空页。 | [集成](../../tests/virtual_libraries_test.rs#L106 "virtual_library_admin_crud_templates_preview_and_guards") |
| 6. 实体媒体库/目录/视图<br>`/Library/VirtualFolders`、用户视图 | 库 ID、路径<br>`libraries` `users` | 创建和改名拒绝空白名称，目录去重，响应隐藏凭据。移除目录只下架未被其他目录覆盖的文件，保留原片和同目录字幕，清理下架文件的托管字幕和旧目录引用。 | [集成 1](../../tests/items_test.rs#L2463 "public_library_options_update_retains_import_marker_and_path_credentials") · [集成 2](../../tests/high_value_contracts_test.rs#L262 "shared_tv_folders_drop_only_detached_root_references") |

### 目录、资料与索引

| 资源和入口 | 归属与数据来源 | 关键行为 | 回归用例 |
|---|---|---|---|
| 7. 内容身份/版本组和文件 CRUD<br>`/Videos`、拆分与合并版本 | 内容、库内条目、展示组、物理文件<br>`content_identities` `content_keys` `media_entities` `media_presentations` `media_versions` | 同目录各版本独立保存时长。合并与拆分只支持电影、剧集单集，其他类型在修改前拒绝。拆分后只保留各自的可检索名称。 | [集成 1](../../tests/db_multiversion_test.rs#L1016 "check_split_video_sources") · [集成 2](../../tests/media_versions_test.rs#L197 "source_group_versions_share_metadata_but_keep_presentations_separate") · [集成 3](../../tests/db_multiversion_test.rs#L981 "check_video_merge_rejected") |
| 8. 条目查询与元数据编辑<br>`/Items`、管理端编辑 | 版本定位条目，条目拥有元数据<br>`catalog_entries` `media_entities` `media_entity_provider_ids` | 先按资源类型分发，再写提交的字段。按请求 ID 顺序分页。清空标语或署名与省略字段含义不同。 | [集成](../../tests/module4_metadata_images_test.rs#L494 "manual_metadata_edits_preserve_omissions_and_replace_provider_bindings") |
| 9. 剧季集和远程目录<br>`/Shows`、远端剧集刷新 | 父条目、季号与集号<br>`tv_folder_scope` `media_entities` `remote_episode_catalog` | 季路径与 SeasonId 使用同一父级和排序规则。改名只更新父项，剧集由目录视图读取父项当前名称。 | [用例 1](../../crates/emby-app/src/browse/discovery/tests.rs#L91 "episode_query_scope_accepts_yamby_season_path") · [集成 2](../../tests/items_test.rs#L1825 "virtual_episode_pages_exclude_local_and_undated_entries_before_counting") · [集成 3](../../tests/seaorm_batch3_item_aux_test.rs#L327 "episode_reads_follow_committed_parent_moves_and_renames") |
| 10. 人物署名<br>`/Persons`、人员条目、资料刷新 | 人物 ID、条目 ID、角色<br>`people` `person_provider_ids` `person_credits` `person_profiles` `user_person_data` | 候选按署名限定范围，资料和收藏按人物 ID 取。同名不合并身份，按名和 ID 的详情共用修改时间。 | [集成 1](../../tests/person_credits_test.rs#L568 "persons_fast_path_ordering_dedup_visibility_paging_and_fallbacks") · [集成 2](../../tests/user_data_decoupling_test.rs#L6422 "person_refresh_keeps_concurrent_portraits_and_updates_profile") |
| 11. 分类、词典、标签<br>`/Genres`、`/Studios`、`/Tags`、`/Items/{id}/Tags` | 类型、归一名称或条目 ID<br>`taxonomy_items` `media_entities` | 标签增删和字典按相同大小写语义去重，分页前计数。重复提交不改版本。 | [用例](../../crates/emby-app/src/browse/taxonomy.rs#L902 "tag_dictionary_folds_unicode_case_before_counting_and_paging") |
| 12. 搜索/推荐/发现<br>`/Search`、推荐和继续观看 | 标题归条目，续播归用户与内容<br>`catalog_entries` `tv_folder_scope` `user_item_data` | 单集只存自身检索词。带父级标签的单集按当前关联的可见父级检索。推荐和继续观看各自遵循候选范围及排序。 | [集成](../../tests/seaorm_batch3_item_aux_test.rs#L16 "series_and_season_renames_keep_episode_search_keys_local") |
| 13. 图像与头像<br>条目图、人物图、头像和清理任务 | 归属、类型、槽位、文件路径<br>`images` `user_images` | 多张背景按路径区分，手工排序后替换不覆盖首图。缺图清理核对行和路径，头像 GET 与 HEAD 一致。 | [集成 1](../../tests/images_test.rs#L14 "listing_after_missing_backdrop_returns_compacted_deletion_indices") · [用例 2](../../crates/emby-scraping/src/queue.rs#L524 "multiple_backdrops_are_queued_only_when_a_local_slot_is_missing") |
| 14. 扫描/增量索引<br>扫描、目录变更通知 | 媒体库、路径、文件修订<br>`libraries` `media_entities` `media_versions` | 改名保留文件归属。连续换文件时核对最新大小与修订，拒绝旧探测回写。 | [集成 1](../../tests/user_data_decoupling_test.rs#L6241 "scanner_skips_renamed_versions_and_replaces_paths_atomically") · [PG19 2](../../crates/emby-server/src/tests.rs#L1661 "rescan_preserves_uploaded_managed_subtitles_while_syncing_sibling_subtitles") |
| 15. 刮削队列和识别<br>识别、手动刷新、延迟重试 | 版本、队列到期时间<br>`metadata_scrape_queue` `media_versions` `media_entities` | 远程重试按到期时间执行。本地 NFO 和海报变动立即生效，保留远程退避记录。 | [集成 1](../../tests/scrape_governance_test.rs#L420 "scrape_queue_retains_paths_and_retry_budget_until_expiry_or_completion") · [PG19 2](../../crates/emby-server/src/tests.rs#L3535 "watcher_incremental_sidecar_refresh_updates_changed_slots_and_nfo_only") |

### 账号、设备与个人数据

| 资源和入口 | 归属与数据来源 | 关键行为 | 回归用例 |
|---|---|---|---|
| 16. 用户初始化与账户<br>`/Startup`、`/Users` | 用户 UUID、唯一用户名<br>`users` | 初始化、改名与登录使用相同的账号状态。复制保留播放偏好和库顺序，排除 Connect 绑定与客户端私有设置。 | [集成 1](../../tests/system_test.rs#L926 "assert_configuration_copy_isolates_accounts") · [集成 2](../../tests/auth_test.rs#L1634 "assert_password_reset_ownership") |
| 17. 认证与 API Key<br>登录、注销、管理 API 密钥 | 凭据、会话 ID<br>`api_keys` `sessions` `session_access_tokens` `users` | 登录返回实际入库时间。撤销密钥时清除关联的设备会话和缓存，其他登录继续可用。 | [集成 1](../../tests/sessions_test.rs#L388 "test_create_api_key_requires_auth") · [集成 2](../../tests/auth_test.rs#L1918 "assert_current_login_dates") |
| 18. 设备<br>`/Devices` | 注册编号与客户端设备 ID<br>`devices` `sessions` | 注册编号与客户端 ID 分开解析，重新配对保留设备身份。删除同时处理所属会话。 | [集成](../../tests/seaorm_foundation_test.rs#L666 "assert_device_identifiers_and_options") |
| 19. 会话与队列、WebSocket<br>`/Sessions`、播放队列、WebSocket | 当前会话 ID<br>`sessions` `session_access_tokens` | 同设备重登与查询返回相同能力、队列和在播状态。注销后不能再改会话。 | [集成 1](../../tests/sessions_test.rs#L1924 "assert_session_and_queue_scope") · [集成 2](../../tests/access_policy_test.rs#L194 "revoked_or_disabled_session_closes_active_websocket") |
| 20. 用户偏好和显示<br>用户配置和 `/DisplayPreferences` | 用户与客户端标识<br>`users` | 局部修改不能覆盖未提交字段。修改显示选项保留字幕开关和模式，显式重置后重新继承全局设置。 | [集成 1](../../tests/playback_track_preferences_test.rs#L72 "test_global_playback_track_preferences_and_playback_info_selection") · [集成 2](../../tests/system_test.rs#L736 "private_preferences_survive_configuration_edits_and_preserve_client_identity") |
| 21. 用户进度、评分、收藏<br>已看、评分、收藏、播放记录 | 用户与内容、合集或人物的组合键<br>`user_item_data` `user_collection_data` `user_person_data` | 已看和进度按内容保存，续播优先选上次文件。评分、收藏与隐藏只改对应字段。 | [集成 1](../../tests/sessions_test.rs#L2024 "user_data_edits_affect_only_the_requested_fields") · [集成 2](../../tests/playback_reporting_test.rs#L53 "test_playback_reporting_lifecycle_legacy_and_emby_endpoints") |
| 22. 音轨选择<br>播放时记忆音轨、清除偏好 | 用户与文件或整剧的组合键<br>`user_track_selections` `user_series_track_selections` | 记忆具体文件的轨道，跨集按语义复用。同文件声轨和字幕可一次保存。 | [集成 1](../../tests/media_versions_test.rs#L1574 "track_memory_follows_selected_file_under_a_shared_item") · [集成 2](../../tests/playback_track_preferences_test.rs#L460 "test_cross_episode_semantic_track_memory_and_clear") |

### 播放、字幕与报表

| 资源和入口 | 归属与数据来源 | 关键行为 | 回归用例 |
|---|---|---|---|
| 23. 播放信息与探测<br>`/Items/{id}/PlaybackInfo`、后台探测 | 文件 ID、播放源 ID<br>`media_versions` | 只探测指定文件。详情列出同组来源，探测后失效引用该文件的详情缓存。起播时同一播放源复用已授权版本。 | [集成 1](../../tests/media_versions_test.rs#L1893 "cached_detail_retry_updates_both_views_of_one_file") · [集成 2](../../tests/media_versions_test.rs#L1686 "playback_info_only_probes_the_requested_version_in_a_shared_directory") · [用例 3](../../crates/emby-app/src/playback/tests.rs#L45 "canonical_playback_source_reuses_the_authorized_version") |
| 24. 串流、转码、下载<br>`/Videos`、文件下载、HLS | 文件修订和转码会话<br>`media_versions` | 按实际打开的文件响应范围请求。远程 HEAD 和 416 保留语义。内容修订变化后不复用原 HLS 分片。 | [集成 1](../../tests/resilience_test.rs#L3209 "remote_file_head_and_unsatisfiable_ranges_preserve_upstream_semantics") · [用例 2](../../crates/emby-media/src/transcode/tests.rs#L287 "matching_hls_playlist_reuses_the_existing_process_output") |
| 25. 字幕<br>`/Videos` 的字幕操作、附件读取 | 版本、轨道号、字幕文件<br>`media_versions` | 上传、列出、读取和删除选中同一物理版本。修订变化拒绝旧写入，附件与提取缓存隔离不同文件修订。 | [集成 1](../../tests/media_versions_test.rs#L1802 "subtitle_upload_stream_and_delete_follow_the_chosen_file") · [集成 2](../../tests/db_multiversion_test.rs#L1096 "concurrent_probe_and_subtitle_edits_keep_both_stream_lists_in_sync") |
| 26. 播放报告<br>播放事件、报表和保留期清理 | 用户与播放会话<br>`playback_activity` `playback_reporting_ignored_users` | 重复起播不重复记账。普通心跳保留暂停状态，忽略名单和保留期同时约束报表。 | [用例 1](../../crates/emby-app/src/playback_reporting/tracker.rs#L1057 "late_heartbeat_cannot_change_a_newer_pause_or_method") · [集成 2](../../tests/playback_reporting_test.rs#L925 "assert_ignore_list_round_trip") |
| 27. 活动日志<br>活动查询、后台清理 | 日志及参与用户映射<br>`activity_log` `activity_log_user_ids` | 首次身份映射和日志一起落库。并发首写不重复，清理核对保留边界和取消。 | [集成 1](../../tests/system_test/activity.rs#L8 "assert_rollback_and_history") · [集成 2](../../tests/system_test/activity.rs#L114 "assert_prune_respects_boundary_and_cancellation") |

### 任务、同步和系统服务

| 资源和入口 | 归属与数据来源 | 关键行为 | 回归用例 |
|---|---|---|---|
| 28. 计划任务<br>`/ScheduledTasks`、启动恢复和调度 | 任务键和运行实例<br>`scheduled_tasks` | 任务键唯一，替换前完整校验计划。领取、取消和结算核对同一次运行，重新初始化时保留自定义触发器。 | [PG19 1](../../crates/emby-app/src/tasks/pg19.rs#L479 "assert_corrupt_schedule_rejected_and_repairable") · [用例 2](../../crates/emby-db/src/repo/tasks.rs#L1112 "assert_task_identity_constraints") |
| 29. 导入作业<br>导入、取消和历史清理 | 作业 ID、源库 ID<br>`emby_import_jobs` `emby_import_job_libraries` | 按文件导入。多来源缺少条目 ID 且唯一命中 STRM 文件路径时，只取该文件的资料。取消后停止拉取，等待正在写入的操作结束再结算。 | [集成 1](../../tests/emby_migration_test.rs#L4256 "test_emby_direct_migration_without_scanner_skips_ghosts_and_supports_cancel") · [用例 2](../../crates/emby-app/src/emby_migration/mapping/media_info.rs#L357 "strm_import_uses_the_unique_wrapper_path_without_item_ids") |
| 30. Webhook 通知<br>通知订阅、投递和重试 | 订阅 ID 和配置版本<br>`user_notifications` | 无匹配订阅时不读取条目和用户。按条目实际所属库投递，删除后旧更新不能恢复订阅。重试只针对失败的订阅。 | [集成 1](../../tests/webhooks_test.rs#L1428 "test_webhooks_unrelated_delete_preserves_fifo_but_own_delete_stops_retry") · [用例 2](../../crates/emby-app/src/webhooks/dispatcher.rs#L1620 "unrelated_item_events_return_without_querying_the_database") · [用例 3](../../crates/emby-app/src/webhooks/dispatcher.rs#L1679 "item_subscribers_require_the_actual_library_and_reject_moved_items") |
| 31. Scrobble 账号<br>授权绑定、回传和双向同步 | 账号、排除库和同步游标<br>`user_scrobble_accounts` `scrobble_excluded_libraries` | 按账号刷新令牌、处理排除库和游标。不完整的分页结果不能作为删除依据。 | [集成 1](../../tests/scrobble_test.rs#L2503 "test_scrobble_partial_pages_and_unknown_ids_never_prove_absence") · [用例 2](../../crates/emby-app/src/scrobble/sync.rs#L1331 "damaged_cursors_never_get_replaced_by_a_fresh_sync") |
| 32. 服务器设置和系统、品牌、语言、静态端点<br>`/System`、品牌、日志、静态资源 | 设置键和资源文件<br>`server_settings` | 设置读自同一快照。密码掩码精确匹配。保留期不合法时拒绝清理。 | [集成](../../tests/persisted_settings_test.rs#L61 "check_server_partial_settings") |
| 33. 增强和编码配置<br>增强选项、编码设置 | 全局设置与单库覆盖<br>`server_settings` `libraries` | 创建、更新、导入和读取媒体库时校验同一组增强选项。增强设置只更新有变化的库。编码设置保留省略字段，已有坏配置不会被覆盖。 | [集成 1](../../tests/persisted_settings_test/media_options.rs#L81 "check_encoding_patches") · [集成 2](../../tests/library_test.rs#L488 "enhancements_endpoint_persists_global_and_library_toggles") · [用例 3](../../crates/emby-app/src/emby_migration/mapping/mod.rs#L630 "invalid_imported_enhancements_are_rejected_before_target_lookup") |
| 34. 备份<br>归档、下载、恢复和回滚 | 数据库、数据目录和独立恢复点<br>数据库与归档目录 | 恢复时检查任务计划，失败可回滚数据库和文件。托管字幕、自定义字体随备份恢复，旧备份省略的这两类目录保留原样。 | [PG19 1](../../crates/emby-app/src/backup/tests.rs#L1227 "postgres_dump_restore_and_automatic_rollback") · [用例 2](../../crates/emby-app/src/backup/tests.rs#L640 "managed_subtitles_and_fonts_round_trip_and_restore_previous_contents_on_rollback") |
| 35. 云盘<br>挂载、变更通知和预读 | 挂载路径、会话和读取任务<br>`server_settings` `libraries` | 按最长目录边界映射挂载。预读、直连和停播共同管理读取任务。认证失败停止重试。 | [集成](../../tests/clouddrive_test.rs#L403 "test_clouddrive_config_all_endpoints_and_playback_prefetch_end_to_end") |
| 36. 直链<br>解析、重定向和下载 | 配置、设备、网络和文件修订<br>`server_settings` `media_versions` | 配置保存后发布，缓存区分设备、网络和文件修订。相同请求合并，失败结果也受有效期限制。 | [用例 1](../../crates/emby-playback/src/direct_link/client.rs#L603 "signed_urls_are_scoped_to_device_and_content_even_during_concurrent_lookups") · [集成 2](../../tests/direct_link_test.rs#L454 "wan_direct_play_redirects_ranges_and_suppresses_session_prefetch") |
| 37. 封面生成<br>封面渲染、人工覆盖和字体 | 目标、封面版本、字体文件<br>`server_settings` `images` | 渲染在事务之外。发布时核对人工覆盖并同时保存图片与生成标记。字体上传失败保留旧文件。 | [集成](../../tests/persisted_settings_test/cover_generator.rs#L7 "check_publication") |
| 38. Posterizarr<br>海报派发、WebSocket 更新 | 配置来源、条目与图片槽位<br>`server_settings` `images` | 同名目标优先按 ID 区分，缺 ID 时只接受唯一匹配。WebSocket 断线和白名单内的瞬态错误可以重连，认证失败后等待重新配置。 | [集成 1](../../tests/posterizarr_test.rs#L694 "posterizarr_asset_updated_respects_scope_and_lock") · [用例 2](../../crates/emby-app/src/posterizarr/dispatcher.rs#L816 "retryable_dispatch_failure_preserves_earlier_success_without_suppressing_failed_batch") · [用例 3](../../crates/emby-app/src/posterizarr/ws_sync.rs#L736 "websocket_auth_failure_waits_for_reconfiguration_then_connects") |
| 39. 环境浏览与文件操作<br>`/Environment` 目录浏览和校验 | 请求路径及文件系统对象<br>文件系统 | 目录 GET 默认包含目录和文件，POST 默认均关闭，显式查询参数优先于正文。链接按目标分类，写入探测负责清理自己的临时文件。 | [用例 1](../../crates/emby-api/src/routes/environment.rs#L533 "writable_probe_leaves_media_and_directory_intact") · [用例 2](../../crates/emby-api/src/routes/environment.rs#L481 "directory_listing_follows_mount_links_without_lossy_filename_aliases") |

## 2026-12-29 全分支终审

复核范围从本地 `main` 的 `3fcc359` 到 `perf-pg19-catalog` 的 `2caf04f`，包括工作区改动和新增文件。按实际调用链交叉检查 HTTP、后台任务、数据库约束与缓存失效，重点看普通请求、状态变更和失败后的数据。下面列出本轮复核后调整的行为，回归入口见上表对应编号。

- **目录和文件（6、7、29）**。移除共享剧集的一个目录时，原来仍会读到旧海报和 NFO。现在随目录变更解除旧引用，保留另一边的文件和进度，下一次扫描重新确定父目录。普通 `Video` 不支持成组展示和拆分，合并请求返回 400，两条记录均保持原样。导入多个 STRM 来源时，缺少 `ItemId` 且包装文件路径唯一匹配的，只采用该文件的参数。
- **列表、播放和通知（4、23、30）**。榜单共用排名规则，普通分页只补全当页资料。按观看状态或其他元数据筛选排序时，先算出符合条件的完整集合。起播复用已授权的同一版本，通知先匹配订阅再查条目。未提供库 ID 时仍依据条目实际所属库筛选。
- **配置和恢复（28、33、34、38）**。创建、更新、导入媒体库时拒绝增强页无法读取的选项。恢复数据库后先只读校验任务计划，通过后才替换文件。备份包含缓存、托管字幕与自定义字体，旧备份没携带的字幕和字体目录原样保留。Posterizarr 认证失败后等待更新配置，瞬态错误保留退避重连。

### 已知边界

- 显式移除目录和重新扫描均有覆盖。外部导入直接缩减根目录列表的路径仍依赖后续扫描对账，未扩展到移除时旧扫描仍在补图的并发组合。
- 任务触发器的 `MaxRuntimeTicks` 会校验和保存，执行器尚未据此中止任务。

## 验证边界

- 2026-12-29 终审通过 1,656 个工作区单测。按测试名核对默认跳过的 99 项，另跑通过数据库 21、任务 49、服务端 24、备份 1 和 Redis 3 项。唯一未运行的是连接真实 CloudDrive2 的探测。
- HTTP 集成测试在 3 个独立临时库中分别通过 150、151 和 150 项。合并结果与编译后列出的 451 个测试名逐项一致，无遗漏或重复。
- 媒体模块关闭默认特性时通过 99 项，开启 `native-probe` 时通过 109 项，服务端真实视频探测通过。管理端 126 项及构建、Python 173 项及基准脚本单测 6 项、格式检查和严格 Clippy 均通过。架构与运行时守卫均为 0 违规。
- 在独立 PG19 空库执行[建库 SQL](../../migrations/pg19/001_initial_schema.sql)后，[约束验收](verify.sql)通过。与整理前的开发库相比，`pg_dump --schema-only` 导出的结构逐字节相同。重新生成的 46 个 SeaORM 文件均无差异。
- [启动测试](../../crates/emby-db/src/orm/schema_tests.rs)检查陌生表与原数据得到保留、空库初始化后再次启动只登记一条成功记录、表列与主外键符合 ORM 定义。
- 重挂目录用例读取 HTTP 请求产生的扫描事件，显式等待扫描入口完成，使用本地 NFO。备份用例使用 PG19 的 `pg_dump` 和 `pg_restore`，单独运行。
- 外部服务使用测试替身，另有上述本地 Emby 对照。未连接生产服务，未运行压力测试。这里的结果不代表吞吐量或延迟的变化。
