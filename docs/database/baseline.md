# 42 张基线表逐表审阅

基线为 c3684d7 的 001–012。下面的键、外键和约束来自独立空库的系统目录，字段变化按列名比对。改名会同时列入去掉和新增两栏。各表的一行含义与依赖按现有业务判断，不把应用约定当作数据库已经强制的约束。

对照[目标数据字典](fields.md)和[核心设计](README.md)。删除动作未注明时为 NO ACTION。快照列描述事件当时的值，不能用今天的名称推导过去的快照。

## 目录与素材

### 1. libraries · 保留

物理库承载条目。虚拟库只选取可见条目。kind 与 id 组成外键目标，options 中不再另存榜单所有者。paths 作为有序扫描配置整体读写。

- 原字段包括 `id`、`name`、`type`、`paths`、`options`、`created_at`、`last_scan_at`
- `PRIMARY KEY (id)`
- 新增或改名后 `kind`
- [查看目标字段、主外键和检查条件](fields.md#libraries)

### 2. media_entities · 重构

库内条目以 id 决定展示属性。分离内容、演职、平台 ID 和图像。上级类型、主版本与检索列属于有意保留的冗余。父季号只保存发现时的观察值。

- 原字段包括 `id`、`guid`、`etag`、`library_id`、`name`、`original_title`、`sort_name`、`type`、`parent_id`、`series_id`、`season_id`、`index_number`、`parent_index_number`、`production_year`、`community_rating`、`official_rating`、`date_created`、`date_modified`、`premiere_date`、`end_date`、`is_folder`、`overview`、`tagline`、`provider_ids`、`image_tags`、`backdrop_image_tags`、`people`、`genres`、`studios`、`tags`、`external_urls`、`remote_trailers`、`locked_fields`、`extra_data`、`primary_version_id`、`search_text`、`pinyin_sort_name`、`is_locked`、`tmdb_collection_id`、`tmdb_collection_name`、`user_data_key`、`scrape_status`、`scrape_error`、`scrape_attempted_at`、`scrape_next_retry_at`
- `UNIQUE (guid)`
- `UNIQUE (id, library_id)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`
- `FOREIGN KEY (parent_id) REFERENCES media_versions(id) ON DELETE SET NULL`
- `FOREIGN KEY (id, primary_version_id) REFERENCES media_versions(entity_id, id) DEFERRABLE INITIALLY DEFERRED`
- `FOREIGN KEY (season_id) REFERENCES media_versions(id) ON DELETE SET NULL`
- `FOREIGN KEY (series_id) REFERENCES media_versions(id) ON DELETE SET NULL`
- 去掉或更名 `backdrop_image_tags`、`image_tags`、`parent_id`、`parent_index_number`、`people`、`provider_ids`、`season_id`、`series_id`、`user_data_key`
- 新增或改名后 `browse_parent_id`、`content_id`、`library_kind`、`observed_season_number`、`tv_parent_id`、`tv_parent_type`
- [查看目标字段、主外键和检查条件](fields.md#media_entities)

### 3. media_presentations · 调整

entity_id 决定 library_id，存在传递依赖。保留库号用于验证版本组和路径范围，复合外键保证同库。

- 原字段包括 `id`、`entity_id`、`library_id`、`source_group`、`date_created`、`date_modified`
- `UNIQUE (id, entity_id, library_id)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (entity_id, library_id) REFERENCES media_entities(id, library_id) ON DELETE CASCADE`
- 新增或改名后 `grouping_mode`
- [查看目标字段、主外键和检查条件](fields.md#media_presentations)

### 4. media_versions · 重构

presentation_id 决定 entity_id、library_id。保留受约束副本，去掉分组文本、类型副本。字幕标记由媒体 JSON 生成。版本时长在写入时按实测优先确定，查询统一取同一列。

- 原字段包括 `id`、`entity_id`、`library_id`、`path`、`is_synthetic`、`date_created`、`date_modified`、`run_time_ticks`、`video_codec`、`audio_codec`、`width`、`height`、`average_frame_rate`、`container`、`size`、`media_sources`、`media_streams`、`chapters`、`extra_data`、`source_group`、`presentation_id`、`entity_type`、`strm_target`、`intro_start_ticks`、`intro_end_ticks`、`credits_start_ticks`、`has_subtitles`、`media_source_run_time_ticks`
- `UNIQUE (entity_id, id)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (entity_id) REFERENCES media_entities(id) ON DELETE CASCADE`
- `FOREIGN KEY (entity_id, library_id) REFERENCES media_entities(id, library_id) ON DELETE CASCADE`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`
- `FOREIGN KEY (presentation_id, entity_id, library_id) REFERENCES media_presentations(id, entity_id, library_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED`
- `CREATE UNIQUE INDEX media_versions_library_path_unique ON public.media_versions USING btree (library_id, path) WHERE (path IS NOT NULL)`
- `CREATE UNIQUE INDEX media_versions_singleton_presentation_unique ON public.media_versions USING btree (presentation_id) WHERE (source_group IS NULL)`
- `CREATE UNIQUE INDEX media_versions_synthetic_entity_unique ON public.media_versions USING btree (entity_id) WHERE is_synthetic`
- 去掉或更名 `entity_type`、`source_group`、`media_source_run_time_ticks`
- 同名列定义变化 `has_subtitles`
- [查看目标字段、主外键和检查条件](fields.md#media_versions)

### 5. media_entity_provider_ids · 调整

键缩短至条目和平台。另一候选键为库、类型、平台和外部 ID。条目决定库与类型，保留这两列便于库内唯一，属于 BCNF 例外。

- 原字段包括 `entity_id`、`library_id`、`media_type`、`provider`、`external_id`
- `UNIQUE (entity_id, provider)`
- `UNIQUE (library_id, media_type, provider, external_id)`
- `PRIMARY KEY (entity_id, provider, external_id)`
- `FOREIGN KEY (entity_id) REFERENCES media_entities(id) ON DELETE CASCADE`
- `FOREIGN KEY (entity_id, library_id) REFERENCES media_entities(id, library_id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#media_entity_provider_ids)

### 6. remote_episode_catalog · 调整

剧条目与季集坐标决定一条远端记录。仅保留一套目录，provider 说明来源。剧类型常量参与外键。

- 原字段包括 `series_id`、`provider`、`season_number`、`episode_number`、`name`、`overview`、`premiere_date`、`production_year`、`updated_at`
- `PRIMARY KEY (series_id, season_number, episode_number)`
- `FOREIGN KEY (series_id) REFERENCES media_versions(id) ON DELETE CASCADE`
- 去掉或更名 `series_id`
- 新增或改名后 `series_entity_id`、`series_type`
- [查看目标字段、主外键和检查条件](fields.md#remote_episode_catalog)

### 7. taxonomy_items · 保留

id 与类型加折叠名称都是定位方式。Genre 字典为图片与公开 ID 服务，条目 genres 是原始标签数组，词典缺项不能删除条目。

- 原字段包括 `id`、`item_type`、`name`、`created_at`、`date_modified`
- `PRIMARY KEY (id)`
- `CREATE UNIQUE INDEX idx_taxonomy_items_kind_name ON public.taxonomy_items USING btree (item_type, lower(name))`
- [查看目标字段、主外键和检查条件](fields.md#taxonomy_items)

### 8. images · 重构

槽位由唯一一种归属、图片类型和序号决定。四个可空外键配恰选一个的检查，按归属建四个条件唯一索引。

- 原字段包括 `id`、`owner_id`、`image_type`、`image_index`、`path`、`tag`、`width`、`height`、`size`、`format`、`owner_type`
- `UNIQUE (owner_type, owner_id, image_type, image_index)`
- `PRIMARY KEY (id)`
- 去掉或更名 `owner_id`、`owner_type`
- 新增或改名后 `collection_id`、`entity_id`、`genre_id`、`library_id`
- [查看目标字段、主外键和检查条件](fields.md#images)

### 9. user_images · 收紧

每个用户、图片类型与非负序号决定图片内容，随用户删除。与媒体图片有不同的所有权和权限。

- 原字段包括 `id`、`user_id`、`image_type`、`image_index`、`path`、`tag`、`width`、`height`、`size`、`format`
- `UNIQUE (user_id, image_type, image_index)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#user_images)

## 人物与统计

### 10. people · 调整

全局人物，id 与非空 identity_key 是候选键。姓名不是键。平台标识拆表。检索词为派生值。

- 原字段包括 `id`、`identity_key`、`name`、`overview`、`provider_ids`、`external_urls`、`image_url`、`image_path`、`primary_image_tag`、`metadata_refreshed_at`、`metadata_refresh_attempted_at`、`date_created`、`date_modified`、`premiere_date`、`production_locations`、`search_text`
- `UNIQUE (identity_key)`
- `PRIMARY KEY (id)`
- 去掉或更名 `provider_ids`
- 同名列定义变化 `identity_key`
- [查看目标字段、主外键和检查条件](fields.md#people)

### 11. person_credits · 重构

旧复合键中的 entity_id 单独决定 library_id，违反 2NF。改为条目和行序决定一次署名，允许顺序并列、多角色及兼任。

- 原字段包括 `entity_id`、`library_id`、`identity_key`、`name`、`role`、`person_type`、`sort_order`
- `PRIMARY KEY (entity_id, identity_key, person_type, sort_order)`
- `FOREIGN KEY (entity_id) REFERENCES media_entities(id) ON DELETE CASCADE`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`
- 去掉或更名 `identity_key`、`library_id`、`name`
- 新增或改名后 `credited_name`、`extra_data`、`ordinal`、`person_id`
- 同名列定义变化 `person_type`
- [查看目标字段、主外键和检查条件](fields.md#person_credits)

### 12. person_library_credits · 移除

键是库和人物，可由演职及条目还原。旧计数按署名行累计，不能用作电影部数。

- 原字段包括 `library_id`、`identity_key`、`credit_count`
- `PRIMARY KEY (library_id, identity_key)`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`

### 13. person_library_set_counts · 移除

库集合决定两种汇总。库集合的排列与去重需要规范化，人物改名还会影响多组结果。改为在本次可见集内去重。

- 原字段包括 `library_ids`、`identity_count`、`name_count`
- `PRIMARY KEY (library_ids)`

### 14. person_count_dirty · 移除

事务号标记汇总失效，属于维护状态。没有持久汇总便无需脏标记。

- 原字段包括 `xid`
- `PRIMARY KEY (xid)`

### 15. library_item_counts · 移除

按库和类型的快照可以符合 3NF，仍会过期。目标对电影和单集直接数有代表版本的条目。

- 原字段包括 `library_id`、`item_type`、`item_count`、`refreshed_at`
- `PRIMARY KEY (library_id, item_type)`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`

## 用户状态与策展

### 16. user_item_data · 调整

完整键是用户和内容。进度、时间戳、评分、收藏依赖两者。删除文件不级联，播放次数与进度非负。

- 原字段包括 `user_id`、`data_key`、`playback_position_ticks`、`play_count`、`is_favorite`、`played`、`last_played_date`、`rating`、`hide_from_resume`、`playback_position_updated_at`
- `PRIMARY KEY (user_id, data_key)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- 去掉或更名 `data_key`
- 新增或改名后 `content_id`、`resume_version_id`
- [查看目标字段、主外键和检查条件](fields.md#user_item_data)

### 17. user_person_data · 保留

用户和人物共同决定收藏。反向索引支持人物引用检查，人物仍有演职记录时不能删除。

- 原字段包括 `user_id`、`person_id`、`is_favorite`
- `PRIMARY KEY (user_id, person_id)`
- `FOREIGN KEY (person_id) REFERENCES people(id) ON DELETE CASCADE`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#user_person_data)

### 18. user_collection_data · 保留

用户和合集共同决定收藏。合集本身消失时级联。按合集删除有反查索引。

- 原字段包括 `user_id`、`collection_id`、`is_favorite`
- `PRIMARY KEY (user_id, collection_id)`
- `FOREIGN KEY (collection_id) REFERENCES collections(id) ON DELETE CASCADE`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#user_collection_data)

### 19. user_track_selections · 拆分

原 scope_id 具有多种含义。文件偏好按用户、版本、轨道类型唯一。整剧偏好单列关系，杜绝两个 ID 空间串用。

- 原字段包括 `user_id`、`scope_type`、`scope_id`、`track_type`、`selection`、`updated_at`
- `PRIMARY KEY (user_id, scope_type, scope_id, track_type)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- 去掉或更名 `scope_id`、`scope_type`
- 新增或改名后 `version_id`
- [查看目标字段、主外键和检查条件](fields.md#user_track_selections)

### 20. collections · 调整

合集决定管理方式。来源服务器与条目号须成对，存在时构成条件候选键。个人所有者删除会删除其合集。

- 原字段包括 `id`、`name`、`user_id`、`created_at`、`overview`、`provider_ids`、`is_locked`、`date_modified`、`source_server_id`、`source_item_id`、`search_text`、`pinyin_sort_name`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CREATE UNIQUE INDEX collections_source_identity_unique ON public.collections USING btree (source_server_id, source_item_id) WHERE ((source_server_id IS NOT NULL) AND (source_item_id IS NOT NULL))`
- 新增或改名后 `management`
- [查看目标字段、主外键和检查条件](fields.md#collections)

### 21. collection_items · 调整

合集与内容决定成员位置和加入时间。复合主键禁止同一个内容重复入集。

- 原字段包括 `collection_id`、`data_key`、`sort_order`、`added_at`
- `PRIMARY KEY (collection_id, data_key)`
- `FOREIGN KEY (collection_id) REFERENCES collections(id) ON DELETE CASCADE`
- 去掉或更名 `data_key`
- 新增或改名后 `content_id`
- [查看目标字段、主外键和检查条件](fields.md#collection_items)

### 22. playlists · 收紧

列表属于一个用户。来源字段成对给出，来源身份在单用户内唯一。与合集的共享范围不同。

- 原字段包括 `id`、`name`、`user_id`、`media_type`、`created_at`、`source_server_id`、`source_item_id`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CREATE UNIQUE INDEX playlists_source_identity_unique ON public.playlists USING btree (user_id, source_server_id, source_item_id) WHERE ((source_server_id IS NOT NULL) AND (source_item_id IS NOT NULL))`
- [查看目标字段、主外键和检查条件](fields.md#playlists)

### 23. playlist_items · 调整

列表和出现 ID 决定内容及位置。相同内容可出现多次，排序并列按 entry_id 决胜。

- 原字段包括 `playlist_id`、`data_key`、`sort_order`、`entry_id`
- `PRIMARY KEY (playlist_id, entry_id)`
- `FOREIGN KEY (playlist_id) REFERENCES playlists(id) ON DELETE CASCADE`
- 去掉或更名 `data_key`
- 新增或改名后 `content_id`
- [查看目标字段、主外键和检查条件](fields.md#playlist_items)

### 24. smart_collections · 调整

合集 ID 决定唯一规则文档。固定 smart 类型的复合外键验证管理权。matched_count 是上一次执行的快照。

- 原字段包括 `collection_id`、`collection_type`、`config`、`matched_count`、`last_synced_at`、`created_at`、`updated_at`
- `PRIMARY KEY (collection_id)`
- `FOREIGN KEY (collection_id) REFERENCES collections(id) ON DELETE CASCADE`
- 新增或改名后 `management`
- [查看目标字段、主外键和检查条件](fields.md#smart_collections)

### 25. external_lists · 重构

榜单决定平台、输出模式和刷新状态。来源和置顶是两个独立多值事实，拆开避免交叉重复。目标解绑后允许为空。

- 原字段包括 `id`、`name`、`provider`、`source_url`、`source_list_id`、`output_mode`、`target_library_id`、`target_collection_id`、`show_missing_items`、`collection_type`、`source_library_ids`、`pinned_item_ids`、`max_items`、`auto_refresh_hours`、`enabled`、`last_synced_at`、`last_sync_status`、`last_error`、`total_entries`、`matched_entries`、`created_at`、`updated_at`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (target_collection_id) REFERENCES collections(id) ON DELETE SET NULL`
- `FOREIGN KEY (target_library_id) REFERENCES libraries(id) ON DELETE SET NULL`
- `CREATE UNIQUE INDEX idx_external_lists_target_collection_unique ON public.external_lists USING btree (target_collection_id) WHERE (target_collection_id IS NOT NULL)`
- 去掉或更名 `pinned_item_ids`、`source_library_ids`
- 新增或改名后 `management`、`source_scope`
- [查看目标字段、主外键和检查条件](fields.md#external_lists)

### 26. external_list_items · 保留

id 或榜单和位置均可定位一行。未匹配的远端记录仍应保留，不能强制引用本地影片。远端标题属于当次快照。

- 原字段包括 `id`、`list_id`、`position`、`media_type`、`title`、`original_title`、`production_year`、`overview`、`community_rating`、`tmdb_id`、`imdb_id`、`poster_url`、`backdrop_url`、`genres`、`updated_at`
- `UNIQUE (list_id, "position")`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (list_id) REFERENCES external_lists(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#external_list_items)

## 账号与会话

### 27. users · 收紧

UUID 决定账号与策略。保留小写名称唯一约束。来源二元组要么全空、要么完整且唯一。配置按整份文档校验。

- 原字段包括 `id`、`name`、`password_hash`、`policy`、`configuration`、`is_disabled`、`created_at`、`last_login_at`、`last_activity_at`、`source_server_id`、`source_user_id`
- `UNIQUE (name)`
- `PRIMARY KEY (id)`
- `CREATE UNIQUE INDEX idx_users_name_lower_unique ON public.users USING btree (lower(name))`
- `CREATE UNIQUE INDEX users_source_identity_unique ON public.users USING btree (source_server_id, source_user_id) WHERE ((source_server_id IS NOT NULL) AND (source_user_id IS NOT NULL))`
- [查看目标字段、主外键和检查条件](fields.md#users)

### 28. devices · 保留

设备字符串和内部数字 ID 均唯一。last_user_name 为末次观察快照，用户改名或被删除也不追写历史。

- 原字段包括 `id`、`name`、`custom_name`、`app_name`、`app_version`、`last_user_id`、`last_user_name`、`date_last_activity`、`is_disabled`、`options`、`internal_id`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (last_user_id) REFERENCES users(id) ON DELETE SET NULL`
- `CREATE UNIQUE INDEX devices_internal_id_unique ON public.devices USING btree (internal_id)`
- [查看目标字段、主外键和检查条件](fields.md#devices)

### 29. api_keys · 保留

key 和数字 id 均可定位记录。用户归属可空，设备名与地址为观察值。签发与撤销按同一条记录处理。

- 原字段包括 `key`、`name`、`user_id`、`created_at`、`last_used_at`、`id`、`app_version`、`reported_device_id`、`device_id`、`device_name`、`ip_address`
- `PRIMARY KEY (key)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CREATE UNIQUE INDEX idx_api_keys_id ON public.api_keys USING btree (id)`
- [查看目标字段、主外键和检查条件](fields.md#api_keys)

### 30. sessions · 调整

会话决定当前设备、客户端和播放观察值。断开或目标下架不抹掉会话。使用播放 ID 时重查目标与权限。

- 原字段包括 `id`、`user_id`、`device_id`、`device_name`、`client_name`、`client_version`、`app_version`、`remote_end_point`、`last_activity_date`、`now_playing_item_id`、`now_playing_position_ticks`、`is_active`、`capabilities`、`created_at`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- 新增 `api_key_id`。密钥撤销只清除对应会话。
- [查看目标字段、主外键和检查条件](fields.md#sessions)

### 31. session_access_tokens · 保留

每个令牌指向一个会话。允许同会话多令牌，删除会话同时撤销全部令牌。

- 原字段包括 `token`、`session_id`、`created_at`
- `PRIMARY KEY (token)`
- `FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#session_access_tokens)

### 32. user_notifications · 收紧

通知配置决定所有者及过滤条件。数组是整体替换的匹配规则，非收件人关系表。拒绝 NULL 元素，失效过滤值不应放宽订阅。

- 原字段包括 `id`、`notifier_key`、`friendly_name`、`enabled`、`user_id`、`user_ids`、`device_ids`、`library_ids`、`event_ids`、`is_self_notification`、`group_items`、`options`、`custom_headers`、`created_at`、`updated_at`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#user_notifications)

### 33. user_scrobble_accounts · 拆分

用户和平台决定一份绑定，binding_version 区分重绑。排除库是独立集合，移到带复合外键的关系中。

- 原字段包括 `user_id`、`provider`、`enabled`、`remote_username`、`access_token`、`refresh_token`、`token_expires_at`、`scrobble_enabled`、`sync_manual_playstate`、`sync_favorites`、`sync_collection`、`import_watched_enabled`、`import_playback_progress`、`skip_unwatched_import`、`excluded_library_ids`、`binding_version`、`last_activities`、`last_etags`、`last_sync_at`、`last_error`、`created_at`、`updated_at`
- `PRIMARY KEY (user_id, provider)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- 去掉或更名 `excluded_library_ids`
- [查看目标字段、主外键和检查条件](fields.md#user_scrobble_accounts)

### 34. server_settings · 保留

key 决定一份设置文档。数据库无法从 JSON 类型推导各插件的语义，严格解码和版本检查由设置所有者完成。

- 原字段包括 `key`、`value`、`updated_at`
- `PRIMARY KEY (key)`
- [查看目标字段、主外键和检查条件](fields.md#server_settings)

## 任务、导入和历史

### 35. metadata_scrape_queue · 调整

版本是任务键，库由版本决定。名称、路径、类型是发现时的快照。当前库通过版本读取，重试次数非负。

- 原字段包括 `item_id`、`library_id`、`item_type`、`name`、`production_year`、`media_path`、`nfo_path`、`image_paths`、`force_title_search`、`is_new`、`attempts`、`next_retry_at`、`last_error`、`created_at`、`updated_at`
- `PRIMARY KEY (item_id)`
- `FOREIGN KEY (item_id) REFERENCES media_versions(id) ON DELETE CASCADE`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`
- 去掉或更名 `item_id`、`item_type`、`library_id`
- 新增或改名后 `observed_type`、`version_id`
- [查看目标字段、主外键和检查条件](fields.md#metadata_scrape_queue)

### 36. scheduled_tasks · 收紧

任务 ID 决定当前状态。运行及取消中必须有 started_at，空闲时必须清空。进度限定 0 到 100，未知允许空。

- 原字段包括 `id`、`name`、`description`、`category`、`state`、`current_progress`、`last_execution_result`、`triggers`、`key`、`is_hidden`、`started_at`、`next_run_at`
- `PRIMARY KEY (id)`
- [查看目标字段、主外键和检查条件](fields.md#scheduled_tasks)

### 37. emby_import_jobs · 收紧

作业 UUID 决定来源和运行状态。计数非负。不同阶段可能使用不同分母，不强制各项相加等于总数。

- 原字段包括 `id`、`scope`、`source_url`、`state`、`phase`、`current_name`、`current_type`、`processed`、`total`、`imported`、`skipped`、`failed`、`message`、`error`、`created_at`、`started_at`、`completed_at`、`summary_json`
- `PRIMARY KEY (id)`
- [查看目标字段、主外键和检查条件](fields.md#emby_import_jobs)

### 38. emby_import_job_libraries · 保留

作业和来源库 ID 决定这次导入的范围、状态和错误。相同外部 ID 在不同导入中可以重复。

- 原字段包括 `job_id`、`source_library_id`、`name`、`collection_type`、`state`、`error`
- `PRIMARY KEY (job_id, source_library_id)`
- `FOREIGN KEY (job_id) REFERENCES emby_import_jobs(id) ON DELETE CASCADE`
- [查看目标字段、主外键和检查条件](fields.md#emby_import_job_libraries)

### 39. activity_log · 保留

事件 ID 决定历史描述。当前用户引用删除时置空，历史展示 ID 和媒体 ID 作为观察值留存。

- 原字段包括 `id`、`name`、`type`、`user_id`、`item_id`、`date`、`severity`、`short_overview`、`overview`、`activity_user_id`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL`
- [查看目标字段、主外键和检查条件](fields.md#activity_log)

### 40. activity_log_user_ids · 保留

UUID 和历史展示 ID 一一对应。映射可跨用户删除继续存在，避免历史中的数字 ID 被重新解释。

- 原字段包括 `user_id`、`activity_user_id`
- `UNIQUE (activity_user_id)`
- `PRIMARY KEY (user_id)`
- [查看目标字段、主外键和检查条件](fields.md#activity_log_user_ids)

### 41. playback_activity · 保留

播放事件决定当时的用户、媒体、播放方式和耗时，名称与版本均为快照。外部导入键非空时唯一，暂停时长不超过播放时长。

- 原字段包括 `id`、`started_at`、`updated_at`、`user_id`、`user_id_raw`、`user_name_snapshot`、`item_id`、`entity_id`、`series_id`、`series_name`、`item_type`、`item_name`、`playback_method`、`transcode_reasons`、`client_name`、`device_id`、`device_name`、`remote_address`、`play_duration_secs`、`pause_duration_secs`、`source_import_key`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL`
- `CREATE UNIQUE INDEX playback_activity_source_import_key_unique ON public.playback_activity USING btree (source_import_key) WHERE (source_import_key IS NOT NULL)`
- [查看目标字段、主外键和检查条件](fields.md#playback_activity)

### 42. playback_reporting_ignored_users · 保留

原始用户标识决定排除记录。报表仍要匹配已删除或外部用户，不能要求有本地账号。

- 原字段包括 `user_id_raw`、`created_at`
- `PRIMARY KEY (user_id_raw)`
- [查看目标字段、主外键和检查条件](fields.md#playback_reporting_ignored_users)

## 新增的七张关系

- [content_identities](fields.md#content_identities)
- [content_keys](fields.md#content_keys)
- [external_list_pins](fields.md#external_list_pins)
- [external_list_sources](fields.md#external_list_sources)
- [person_provider_ids](fields.md#person_provider_ids)
- [scrobble_excluded_libraries](fields.md#scrobble_excluded_libraries)
- [user_series_track_selections](fields.md#user_series_track_selections)
