# 目标数据字典

[PG19 建库 SQL](../../migrations/pg19/001_initial_schema.sql) 定义 45 张业务表、441 列和 3 个普通视图。参见[设计说明](README.md)了解每张表的取舍。

“必填”指数据库列声明 NOT NULL。有默认值或由数据库生成的列可省略。破折号表示没有默认表达式。外键未写删除动作时为 NO ACTION，未写延迟属性时不可延迟。表达式和条件唯一索引另列，普通索引、序列和触发器见 SQL。

## activity_log

- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('activity_log_id_seq'::regclass)` |
| `name` | `text` | 是 | — |
| `type` | `text` | 是 | — |
| `user_id` | `uuid` | 否 | — |
| `item_id` | `bigint` | 否 | — |
| `date` | `timestamp with time zone` | 是 | `now()` |
| `severity` | `text` | 是 | `'Info'::text` |
| `short_overview` | `text` | 否 | — |
| `overview` | `text` | 否 | — |
| `activity_user_id` | `bigint` | 否 | — |

## activity_log_user_ids

- `UNIQUE (activity_user_id)`
- `PRIMARY KEY (user_id)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `activity_user_id` | `bigint` | 是 | `nextval('activity_log_user_id_seq'::regclass)` |

## api_keys

- `PRIMARY KEY (key)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CREATE UNIQUE INDEX idx_api_keys_id ON public.api_keys USING btree (id)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `key` | `text` | 是 | — |
| `name` | `text` | 是 | — |
| `user_id` | `uuid` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `last_used_at` | `timestamp with time zone` | 否 | — |
| `id` | `bigint` | 是 | `nextval('api_keys_id_seq'::regclass)` |
| `app_version` | `text` | 是 | `'4.9.5.0'::text` |
| `reported_device_id` | `text` | 否 | — |
| `device_id` | `bigint` | 否 | — |
| `device_name` | `text` | 否 | — |
| `ip_address` | `text` | 是 | `''::text` |

## collection_items

- `PRIMARY KEY (collection_id, content_id)`
- `FOREIGN KEY (collection_id) REFERENCES collections(id) ON DELETE CASCADE`
- `FOREIGN KEY (content_id) REFERENCES content_identities(id) ON DELETE RESTRICT`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `collection_id` | `bigint` | 是 | — |
| `content_id` | `bigint` | 是 | — |
| `sort_order` | `integer` | 是 | `0` |
| `added_at` | `timestamp with time zone` | 是 | `now()` |

## collections

- `UNIQUE (id, management)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK ((source_server_id IS NULL) = (source_item_id IS NULL))`
- `CHECK (management = ANY (ARRAY['manual'::text, 'smart'::text, 'external'::text]))`
- `CREATE UNIQUE INDEX collections_source_identity_unique ON public.collections USING btree (source_server_id, source_item_id) WHERE ((source_server_id IS NOT NULL) AND (source_item_id IS NOT NULL))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `name` | `text` | 是 | — |
| `user_id` | `uuid` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `overview` | `text` | 否 | — |
| `provider_ids` | `jsonb` | 是 | `'{}'::jsonb` |
| `is_locked` | `boolean` | 是 | `false` |
| `date_modified` | `timestamp with time zone` | 是 | `now()` |
| `source_server_id` | `text` | 否 | — |
| `source_item_id` | `text` | 否 | — |
| `search_text` | `text` | 是 | `''::text` |
| `pinyin_sort_name` | `text` | 是 | `''::text` |
| `management` | `text` | 是 | `'manual'::text` |

## content_identities

- `UNIQUE (id, type)`
- `PRIMARY KEY (id)`
- `CHECK (btrim(type) <> ''::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `IDENTITY ALWAYS` |
| `type` | `text` | 是 | — |

## content_keys

- `PRIMARY KEY (data_key)`
- `FOREIGN KEY (content_id) REFERENCES content_identities(id) ON DELETE RESTRICT`
- `CHECK (btrim(data_key) <> ''::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `data_key` | `text` | 是 | — |
| `content_id` | `bigint` | 是 | — |

## devices

- `PRIMARY KEY (id)`
- `FOREIGN KEY (last_user_id) REFERENCES users(id) ON DELETE SET NULL`
- `CREATE UNIQUE INDEX devices_internal_id_unique ON public.devices USING btree (internal_id)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `text` | 是 | — |
| `name` | `text` | 否 | — |
| `custom_name` | `text` | 否 | — |
| `app_name` | `text` | 否 | — |
| `app_version` | `text` | 否 | — |
| `last_user_id` | `uuid` | 否 | — |
| `last_user_name` | `text` | 否 | — |
| `date_last_activity` | `timestamp with time zone` | 否 | — |
| `is_disabled` | `boolean` | 是 | `false` |
| `options` | `jsonb` | 是 | `'{}'::jsonb` |
| `internal_id` | `bigint` | 是 | `nextval('devices_internal_id_seq'::regclass)` |

## emby_import_job_libraries

- `PRIMARY KEY (job_id, source_library_id)`
- `FOREIGN KEY (job_id) REFERENCES emby_import_jobs(id) ON DELETE CASCADE`
- `CHECK (state IN ('Pending', 'Running', 'Completed', 'Failed', 'Cancelled'))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `job_id` | `uuid` | 是 | — |
| `source_library_id` | `text` | 是 | — |
| `name` | `text` | 是 | — |
| `collection_type` | `text` | 是 | — |
| `state` | `text` | 是 | `'Pending'::text` |
| `error` | `text` | 否 | — |

## emby_import_jobs

- `PRIMARY KEY (id)`
- `CHECK (scope IN ('Full', 'LibrariesAndUsers', 'Libraries', 'UsersAndData', 'Users'))`
- `CHECK (state IN ('Queued', 'Running', 'Completed', 'Failed', 'Cancelled'))`
- `CHECK (CASE WHEN state = 'Queued' THEN started_at IS NULL WHEN state IN ('Running', 'Completed') THEN started_at IS NOT NULL ELSE true END)`
- `CHECK ((state IN ('Completed', 'Failed', 'Cancelled')) = (completed_at IS NOT NULL))`
- `CHECK (jsonb_typeof(summary_json) = 'object')`
- `CHECK (processed >= 0 AND total >= 0 AND imported >= 0 AND skipped >= 0 AND failed >= 0)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `uuid` | 是 | `gen_random_uuid()` |
| `scope` | `text` | 是 | — |
| `source_url` | `text` | 是 | — |
| `state` | `text` | 是 | `'Queued'::text` |
| `phase` | `text` | 是 | `'queued'::text` |
| `current_name` | `text` | 否 | — |
| `current_type` | `text` | 否 | — |
| `processed` | `bigint` | 是 | `0` |
| `total` | `bigint` | 是 | `0` |
| `imported` | `bigint` | 是 | `0` |
| `skipped` | `bigint` | 是 | `0` |
| `failed` | `bigint` | 是 | `0` |
| `message` | `text` | 是 | `''::text` |
| `error` | `text` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `started_at` | `timestamp with time zone` | 否 | — |
| `completed_at` | `timestamp with time zone` | 否 | — |
| `summary_json` | `jsonb` | 是 | `'{}'::jsonb` |

## external_list_items

- `UNIQUE (list_id, "position")`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (list_id) REFERENCES external_lists(id) ON DELETE CASCADE`
- `CHECK (media_type = ANY (ARRAY['Movie'::text, 'Series'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `list_id` | `bigint` | 是 | — |
| `position` | `integer` | 是 | — |
| `media_type` | `text` | 是 | — |
| `title` | `text` | 是 | — |
| `original_title` | `text` | 否 | — |
| `production_year` | `integer` | 否 | — |
| `overview` | `text` | 否 | — |
| `community_rating` | `real` | 否 | — |
| `tmdb_id` | `text` | 否 | — |
| `imdb_id` | `text` | 否 | — |
| `poster_url` | `text` | 否 | — |
| `backdrop_url` | `text` | 否 | — |
| `genres` | `jsonb` | 是 | `'[]'::jsonb` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## external_list_pins

- `UNIQUE (list_id, "position") DEFERRABLE`
- `PRIMARY KEY (list_id, entity_id)`
- `FOREIGN KEY (entity_id) REFERENCES media_entities(id) ON DELETE CASCADE`
- `FOREIGN KEY (list_id) REFERENCES external_lists(id) ON DELETE CASCADE`
- `CHECK ("position" >= 0)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `list_id` | `bigint` | 是 | — |
| `entity_id` | `bigint` | 是 | — |
| `position` | `integer` | 是 | — |

## external_list_sources

- `PRIMARY KEY (list_id, library_id)`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE RESTRICT`
- `FOREIGN KEY (list_id) REFERENCES external_lists(id) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `list_id` | `bigint` | 是 | — |
| `library_id` | `bigint` | 是 | — |

## external_lists

- `PRIMARY KEY (id)`
- `FOREIGN KEY (target_collection_id, management) REFERENCES collections(id, management) ON DELETE SET NULL (target_collection_id)`
- `FOREIGN KEY (target_library_id, management) REFERENCES libraries(id, kind) ON DELETE SET NULL (target_library_id)`
- `CHECK (output_mode = 'collection'::text AND target_library_id IS NULL OR output_mode = 'virtual_library'::text AND target_collection_id IS NULL)`
- `CHECK (collection_type = ANY (ARRAY['movies'::text, 'tvshows'::text, 'mixed'::text]))`
- `CHECK (management = 'external'::text)`
- `CHECK (output_mode = ANY (ARRAY['virtual_library'::text, 'collection'::text]))`
- `CHECK (provider = ANY (ARRAY['mdblist'::text, 'tmdb_list'::text, 'trakt_list'::text]))`
- `CHECK (source_scope = ANY (ARRAY['all_visible'::text, 'selected'::text]))`
- `CREATE UNIQUE INDEX external_lists_library_one_owner ON public.external_lists USING btree (target_library_id) WHERE (target_library_id IS NOT NULL)`
- `CREATE UNIQUE INDEX idx_external_lists_target_collection_unique ON public.external_lists USING btree (target_collection_id) WHERE (target_collection_id IS NOT NULL)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `IDENTITY BY DEFAULT` |
| `name` | `text` | 是 | — |
| `provider` | `text` | 是 | — |
| `source_url` | `text` | 是 | `''::text` |
| `source_list_id` | `text` | 是 | `''::text` |
| `output_mode` | `text` | 是 | — |
| `target_library_id` | `bigint` | 否 | — |
| `target_collection_id` | `bigint` | 否 | — |
| `show_missing_items` | `boolean` | 是 | `false` |
| `collection_type` | `text` | 是 | `'mixed'::text` |
| `max_items` | `integer` | 否 | — |
| `auto_refresh_hours` | `integer` | 是 | `24` |
| `enabled` | `boolean` | 是 | `true` |
| `last_synced_at` | `timestamp with time zone` | 否 | — |
| `last_sync_status` | `text` | 是 | `'idle'::text` |
| `last_error` | `text` | 否 | — |
| `total_entries` | `integer` | 是 | `0` |
| `matched_entries` | `integer` | 是 | `0` |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |
| `management` | `text` | 是 | `'external'::text` |
| `source_scope` | `text` | 是 | `'selected'::text` |

## images

- `PRIMARY KEY (id)`
- `FOREIGN KEY (collection_id) REFERENCES collections(id) ON DELETE CASCADE`
- `FOREIGN KEY (entity_id) REFERENCES media_entities(id) ON DELETE CASCADE`
- `FOREIGN KEY (genre_id) REFERENCES taxonomy_items(id) ON DELETE CASCADE`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`
- `CHECK (num_nonnulls(entity_id, library_id, collection_id, genre_id) = 1)`
- `CHECK (image_index >= 0)`
- `CREATE UNIQUE INDEX images_collection_slot ON public.images USING btree (collection_id, image_type, image_index) WHERE (collection_id IS NOT NULL)`
- `CREATE UNIQUE INDEX images_entity_slot ON public.images USING btree (entity_id, image_type, image_index) WHERE (entity_id IS NOT NULL)`
- `CREATE UNIQUE INDEX images_genre_slot ON public.images USING btree (genre_id, image_type, image_index) WHERE (genre_id IS NOT NULL)`
- `CREATE UNIQUE INDEX images_library_slot ON public.images USING btree (library_id, image_type, image_index) WHERE (library_id IS NOT NULL)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `IDENTITY BY DEFAULT` |
| `image_type` | `text` | 是 | — |
| `image_index` | `integer` | 是 | `0` |
| `path` | `text` | 是 | — |
| `tag` | `text` | 是 | — |
| `width` | `integer` | 否 | — |
| `height` | `integer` | 否 | — |
| `size` | `bigint` | 否 | — |
| `format` | `text` | 否 | — |
| `entity_id` | `bigint` | 否 | — |
| `library_id` | `bigint` | 否 | — |
| `collection_id` | `bigint` | 否 | — |
| `genre_id` | `bigint` | 否 | — |

## libraries

- `UNIQUE (id, kind)`
- `PRIMARY KEY (id)`
- `CHECK (kind = ANY (ARRAY['physical'::text, 'virtual'::text, 'external'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `name` | `text` | 是 | — |
| `type` | `text` | 是 | — |
| `paths` | `jsonb` | 是 | `'[]'::jsonb` |
| `options` | `jsonb` | 是 | `'{}'::jsonb` |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `last_scan_at` | `timestamp with time zone` | 否 | — |
| `kind` | `text` | 是 | `'physical'::text` |

## media_entities

- `locked_fields` 仅允许 JSON 字符串数组。
- `CREATE INDEX media_entities_tv_folder_idx ON public.media_entities USING btree (primary_version_id) WHERE ((type = ANY (ARRAY['Series'::text, 'Season'::text])) AND (primary_version_id IS NOT NULL))`
- `CREATE INDEX media_entities_root_idx ON public.media_entities USING btree (library_id, type) INCLUDE (browse_parent_id) WHERE ((tv_parent_id IS NULL) AND (primary_version_id IS NOT NULL))`

- `UNIQUE (guid)`
- `UNIQUE (id, library_id, type)`
- `UNIQUE (id, library_id)`
- `UNIQUE (id, type)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (browse_parent_id, library_id) REFERENCES media_entities(id, library_id) ON DELETE SET NULL (browse_parent_id)`
- `FOREIGN KEY (content_id, type) REFERENCES content_identities(id, type) ON DELETE RESTRICT`
- `FOREIGN KEY (library_id, library_kind) REFERENCES libraries(id, kind) ON DELETE CASCADE`
- `FOREIGN KEY (id, primary_version_id) REFERENCES media_versions(entity_id, id) DEFERRABLE INITIALLY DEFERRED`
- `FOREIGN KEY (tv_parent_id, library_id, tv_parent_type) REFERENCES media_entities(id, library_id, type) DEFERRABLE INITIALLY DEFERRED`
- `CHECK (browse_parent_id <> id)`
- `CHECK (community_rating IS NULL OR community_rating::text <> 'NaN'::text AND community_rating >= 0::double precision AND community_rating <= 10::double precision)`
- `CHECK (library_kind = 'physical'::text)`
- `CHECK (scrape_status IN ('ok', 'no_match', 'failed', 'needs_confirmation'))`，见[待确认状态迁移](../../migrations/pg19/005_scrape_needs_confirmation.sql)。
- `CHECK (tv_parent_id IS NULL AND tv_parent_type IS NULL OR tv_parent_id IS NOT NULL AND tv_parent_type IS NOT NULL AND (type = 'Season'::text AND tv_parent_type = 'Series'::text OR type = 'Episode'::text AND (tv_parent_type = ANY (ARRAY['Series'::text, 'Season'::text]))))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `IDENTITY BY DEFAULT` |
| `guid` | `text` | 否 | — |
| `etag` | `text` | 否 | — |
| `library_id` | `bigint` | 是 | — |
| `name` | `text` | 是 | — |
| `original_title` | `text` | 否 | — |
| `sort_name` | `text` | 否 | — |
| `type` | `text` | 是 | — |
| `index_number` | `integer` | 否 | — |
| `observed_season_number` | `integer` | 否 | — |
| `production_year` | `integer` | 否 | — |
| `community_rating` | `real` | 否 | — |
| `official_rating` | `text` | 否 | — |
| `date_created` | `timestamp with time zone` | 是 | `now()` |
| `date_modified` | `timestamp with time zone` | 否 | — |
| `premiere_date` | `timestamp with time zone` | 否 | — |
| `end_date` | `timestamp with time zone` | 否 | — |
| `is_folder` | `boolean` | 是 | `false` |
| `overview` | `text` | 否 | — |
| `tagline` | `text` | 否 | — |
| `genres` | `jsonb` | 是 | `'[]'::jsonb` |
| `studios` | `jsonb` | 是 | `'[]'::jsonb` |
| `tags` | `jsonb` | 是 | `'[]'::jsonb` |
| `external_urls` | `jsonb` | 是 | `'[]'::jsonb` |
| `remote_trailers` | `jsonb` | 是 | `'[]'::jsonb` |
| `locked_fields` | `jsonb` | 是 | `'[]'::jsonb` |
| `extra_data` | `jsonb` | 是 | `'{}'::jsonb` |
| `primary_version_id` | `bigint` | 否 | — |
| `search_text` | `text` | 是 | `''::text` |
| `pinyin_sort_name` | `text` | 是 | `''::text` |
| `is_locked` | `boolean` | 是 | `false` |
| `tmdb_collection_id` | `text` | 否 | — |
| `tmdb_collection_name` | `text` | 否 | — |
| `scrape_status` | `text` | 否 | — |
| `scrape_error` | `text` | 否 | — |
| `scrape_attempted_at` | `timestamp with time zone` | 否 | — |
| `scrape_next_retry_at` | `timestamp with time zone` | 否 | — |
| `content_id` | `bigint` | 是 | — |
| `tv_parent_id` | `bigint` | 否 | — |
| `tv_parent_type` | `text` | 否 | — |
| `browse_parent_id` | `bigint` | 否 | — |
| `library_kind` | `text` | 是 | `'physical'::text` |

## media_entity_provider_ids

- `UNIQUE (library_id, media_type, provider, external_id)`
- `PRIMARY KEY (entity_id, provider)`
- `FOREIGN KEY (entity_id, library_id, media_type) REFERENCES media_entities(id, library_id, type) ON DELETE CASCADE`
- `CHECK (provider = lower(btrim(provider)) AND provider <> ''::text AND external_id = btrim(external_id) AND external_id <> ''::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `entity_id` | `bigint` | 是 | — |
| `library_id` | `bigint` | 是 | — |
| `media_type` | `text` | 是 | — |
| `provider` | `text` | 是 | — |
| `external_id` | `text` | 是 | — |

## media_presentations

- `UNIQUE (id, entity_id, library_id)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (entity_id, library_id) REFERENCES media_entities(id, library_id) ON DELETE CASCADE`
- `CHECK (grouping_mode = ANY (ARRAY['auto'::text, 'manual'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `IDENTITY BY DEFAULT` |
| `entity_id` | `bigint` | 是 | — |
| `library_id` | `bigint` | 是 | — |
| `source_group` | `text` | 否 | — |
| `date_created` | `timestamp with time zone` | 是 | `now()` |
| `date_modified` | `timestamp with time zone` | 否 | — |
| `grouping_mode` | `text` | 是 | `'auto'::text` |

## media_versions

写入播放源或更新时长时，`run_time_ticks` 保留实际媒体的有效时长。原地替换媒体内容或切换 STRM 资源时，事务递增 `content_revision`，旧探测结果不得回写。字幕编辑和同一资源刷新签名不改变内容代际。

- `UNIQUE (entity_id, id)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (entity_id, library_id) REFERENCES media_entities(id, library_id) ON DELETE CASCADE`
- `FOREIGN KEY (presentation_id, entity_id, library_id) REFERENCES media_presentations(id, entity_id, library_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED`
- `CHECK (jsonb_typeof(media_streams) = 'array'::text AND jsonb_typeof(media_sources) = 'array'::text)`
- `CHECK (path IS NULL OR btrim(path) <> ''::text)`
- `CHECK (is_synthetic OR path IS NOT NULL)`
- `CREATE UNIQUE INDEX media_versions_library_path_unique ON public.media_versions USING btree (library_id, path) WHERE (path IS NOT NULL)`
- `CREATE UNIQUE INDEX media_versions_synthetic_entity_unique ON public.media_versions USING btree (entity_id) WHERE is_synthetic`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `entity_id` | `bigint` | 是 | — |
| `library_id` | `bigint` | 是 | — |
| `path` | `text` | 否 | — |
| `is_synthetic` | `boolean` | 是 | `false` |
| `date_created` | `timestamp with time zone` | 是 | `now()` |
| `date_modified` | `timestamp with time zone` | 否 | — |
| `run_time_ticks` | `bigint` | 否 | — |
| `video_codec` | `text` | 否 | — |
| `audio_codec` | `text` | 否 | — |
| `width` | `integer` | 否 | — |
| `height` | `integer` | 否 | — |
| `average_frame_rate` | `real` | 否 | — |
| `container` | `text` | 否 | — |
| `size` | `bigint` | 否 | — |
| `media_sources` | `jsonb` | 是 | `'[]'::jsonb` |
| `media_streams` | `jsonb` | 是 | `'[]'::jsonb` |
| `chapters` | `jsonb` | 是 | `'[]'::jsonb` |
| `extra_data` | `jsonb` | 是 | `'{}'::jsonb` |
| `presentation_id` | `bigint` | 是 | — |
| `strm_target` | `text` | 否 | — |
| `intro_start_ticks` | `bigint` | 否 | — |
| `intro_end_ticks` | `bigint` | 否 | — |
| `credits_start_ticks` | `bigint` | 否 | — |
| `has_subtitles` | `boolean` | 是 | `GENERATED (media_streams @> '[{"Type": "Subtitle"}]'::jsonb)` |
| `content_revision` | `bigint` | 是 | `0` |

## metadata_scrape_queue

- `image_paths` 仅允许 JSON 字符串数组。

- `PRIMARY KEY (version_id)`
- `FOREIGN KEY (version_id) REFERENCES media_versions(id) ON DELETE CASCADE`
- `CHECK (attempts >= 0)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `version_id` | `bigint` | 是 | — |
| `observed_type` | `text` | 是 | — |
| `name` | `text` | 是 | — |
| `production_year` | `integer` | 否 | — |
| `media_path` | `text` | 否 | — |
| `nfo_path` | `text` | 否 | — |
| `image_paths` | `jsonb` | 是 | `'[]'::jsonb` |
| `force_title_search` | `boolean` | 是 | `false` |
| `is_new` | `boolean` | 是 | `false` |
| `attempts` | `integer` | 是 | `0` |
| `next_retry_at` | `timestamp with time zone` | 是 | `now()` |
| `last_error` | `text` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## people

- `UNIQUE (identity_key)`
- `PRIMARY KEY (id)`
- `CHECK (btrim(name) <> ''::text AND btrim(identity_key) <> ''::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `identity_key` | `text` | 是 | `(gen_random_uuid())::text` |
| `name` | `text` | 是 | — |
| `overview` | `text` | 否 | — |
| `external_urls` | `jsonb` | 是 | `'[]'::jsonb` |
| `image_url` | `text` | 否 | — |
| `image_path` | `text` | 否 | — |
| `primary_image_tag` | `text` | 否 | — |
| `metadata_refreshed_at` | `timestamp with time zone` | 否 | — |
| `metadata_refresh_attempted_at` | `timestamp with time zone` | 否 | — |
| `date_created` | `timestamp with time zone` | 是 | `now()` |
| `date_modified` | `timestamp with time zone` | 是 | `now()` |
| `premiere_date` | `timestamp with time zone` | 否 | — |
| `production_locations` | `jsonb` | 是 | `'[]'::jsonb` |
| `search_text` | `text` | 是 | `''::text` |

## person_credits

- `PRIMARY KEY (entity_id, ordinal)`
- `FOREIGN KEY (entity_id) REFERENCES media_entities(id) ON DELETE CASCADE`
- `FOREIGN KEY (person_id) REFERENCES people(id) ON DELETE RESTRICT`
- `CHECK (btrim(credited_name) <> ''::text)`
- `CHECK (jsonb_typeof(extra_data) = 'object'::text)`
- `CHECK (ordinal >= 0)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `entity_id` | `bigint` | 是 | — |
| `ordinal` | `integer` | 是 | — |
| `person_id` | `bigint` | 是 | — |
| `credited_name` | `text` | 是 | — |
| `person_type` | `text` | 是 | — |
| `role` | `text` | 是 | `''::text` |
| `sort_order` | `integer` | 是 | `0` |
| `extra_data` | `jsonb` | 是 | `'{}'::jsonb` |

## person_provider_ids

- `UNIQUE (person_id, provider)`
- `PRIMARY KEY (provider, external_id)`
- `FOREIGN KEY (person_id) REFERENCES people(id) ON DELETE CASCADE`
- `CHECK (external_id = btrim(external_id) AND external_id <> ''::text)`
- `CHECK (provider = lower(btrim(provider)) AND provider <> ''::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `person_id` | `bigint` | 是 | — |
| `provider` | `text` | 是 | — |
| `external_id` | `text` | 是 | — |

## playback_activity

- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL`
- `CHECK (pause_duration_secs >= 0 AND pause_duration_secs <= play_duration_secs)`
- `CHECK (play_duration_secs >= 0)`
- `CREATE UNIQUE INDEX playback_activity_source_import_key_unique ON public.playback_activity USING btree (source_import_key) WHERE (source_import_key IS NOT NULL)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('playback_activity_id_seq'::regclass)` |
| `started_at` | `timestamp with time zone` | 是 | `now()` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |
| `user_id` | `uuid` | 否 | — |
| `user_id_raw` | `text` | 是 | — |
| `user_name_snapshot` | `text` | 是 | `''::text` |
| `item_id` | `bigint` | 否 | — |
| `entity_id` | `bigint` | 否 | — |
| `series_id` | `bigint` | 否 | — |
| `series_name` | `text` | 否 | — |
| `item_type` | `text` | 是 | — |
| `item_name` | `text` | 是 | — |
| `playback_method` | `text` | 是 | `'DirectPlay'::text` |
| `transcode_reasons` | `text` | 是 | `''::text` |
| `client_name` | `text` | 是 | `''::text` |
| `device_id` | `text` | 是 | `''::text` |
| `device_name` | `text` | 是 | `''::text` |
| `remote_address` | `text` | 是 | `''::text` |
| `play_duration_secs` | `integer` | 是 | `0` |
| `pause_duration_secs` | `integer` | 是 | `0` |
| `source_import_key` | `text` | 否 | — |

## playback_reporting_ignored_users

- `PRIMARY KEY (user_id_raw)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id_raw` | `text` | 是 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |

## playlist_items

- `PRIMARY KEY (playlist_id, entry_id)`
- `FOREIGN KEY (content_id) REFERENCES content_identities(id) ON DELETE RESTRICT`
- `FOREIGN KEY (playlist_id) REFERENCES playlists(id) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `playlist_id` | `bigint` | 是 | — |
| `content_id` | `bigint` | 是 | — |
| `sort_order` | `integer` | 是 | `0` |
| `entry_id` | `bigint` | 是 | `IDENTITY BY DEFAULT` |

## playlists

- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK ((source_server_id IS NULL) = (source_item_id IS NULL))`
- `CREATE UNIQUE INDEX playlists_source_identity_unique ON public.playlists USING btree (user_id, source_server_id, source_item_id) WHERE ((source_server_id IS NOT NULL) AND (source_item_id IS NOT NULL))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `name` | `text` | 是 | — |
| `user_id` | `uuid` | 是 | — |
| `media_type` | `text` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `source_server_id` | `text` | 否 | — |
| `source_item_id` | `text` | 否 | — |
| `date_modified` | `timestamp with time zone` | 是 | `now()` |

## remote_episode_catalog

- `PRIMARY KEY (series_entity_id, season_number, episode_number)`
- `FOREIGN KEY (series_entity_id, series_type) REFERENCES media_entities(id, type) ON DELETE CASCADE`
- `CHECK (series_type = 'Series'::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `series_entity_id` | `bigint` | 是 | — |
| `provider` | `text` | 是 | — |
| `season_number` | `integer` | 是 | — |
| `episode_number` | `integer` | 是 | — |
| `name` | `text` | 否 | — |
| `overview` | `text` | 否 | — |
| `premiere_date` | `timestamp with time zone` | 否 | — |
| `production_year` | `integer` | 否 | — |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |
| `series_type` | `text` | 是 | `'Series'::text` |

## scheduled_tasks

- `UNIQUE (key)`
- `CHECK (btrim(key) <> '')`
- `CHECK (jsonb_typeof(triggers) = 'array')`

- `PRIMARY KEY (id)`
- `CHECK ((state = 'Idle'::text) = (started_at IS NULL))`
- `CHECK (current_progress >= 0::double precision AND current_progress <= 100::double precision)`
- `CHECK (state = ANY (ARRAY['Idle'::text, 'Running'::text, 'Cancelling'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `text` | 是 | — |
| `name` | `text` | 是 | — |
| `description` | `text` | 否 | — |
| `category` | `text` | 否 | — |
| `state` | `text` | 是 | `'Idle'::text` |
| `current_progress` | `real` | 否 | — |
| `last_execution_result` | `jsonb` | 否 | — |
| `triggers` | `jsonb` | 是 | `'[]'::jsonb` |
| `key` | `text` | 是 | — |
| `is_hidden` | `boolean` | 是 | `false` |
| `started_at` | `timestamp with time zone` | 否 | — |
| `next_run_at` | `timestamp with time zone` | 否 | — |

## scrobble_excluded_libraries

- `PRIMARY KEY (user_id, provider, library_id)`
- `FOREIGN KEY (library_id) REFERENCES libraries(id) ON DELETE CASCADE`
- `FOREIGN KEY (user_id, provider) REFERENCES user_scrobble_accounts(user_id, provider) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `provider` | `text` | 是 | — |
| `library_id` | `bigint` | 是 | — |

## server_settings

- `PRIMARY KEY (key)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `key` | `text` | 是 | — |
| `value` | `text` | 是 | — |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## session_access_tokens

- `PRIMARY KEY (token)`
- `FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `token` | `text` | 是 | — |
| `session_id` | `text` | 是 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |

## sessions

- `PRIMARY KEY (id)`
- `FOREIGN KEY (api_key_id) REFERENCES api_keys(id) ON DELETE CASCADE`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `text` | 是 | — |
| `user_id` | `uuid` | 否 | — |
| `device_id` | `text` | 是 | — |
| `device_name` | `text` | 否 | — |
| `client_name` | `text` | 否 | — |
| `client_version` | `text` | 否 | — |
| `app_version` | `text` | 否 | — |
| `remote_end_point` | `text` | 否 | — |
| `last_activity_date` | `timestamp with time zone` | 是 | `now()` |
| `now_playing_item_id` | `bigint` | 否 | — |
| `now_playing_position_ticks` | `bigint` | 否 | — |
| `is_active` | `boolean` | 是 | `true` |
| `capabilities` | `jsonb` | 是 | `'{}'::jsonb` |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `api_key_id` | `bigint` | 否 | — |

## smart_collections

- `PRIMARY KEY (collection_id)`
- `FOREIGN KEY (collection_id, management) REFERENCES collections(id, management) ON DELETE CASCADE`
- `CHECK (collection_type = ANY (ARRAY['movies'::text, 'tvshows'::text, 'mixed'::text]))`
- `CHECK (management = 'smart'::text)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `collection_id` | `bigint` | 是 | — |
| `collection_type` | `text` | 是 | `'mixed'::text` |
| `config` | `jsonb` | 是 | `'{}'::jsonb` |
| `matched_count` | `integer` | 是 | `0` |
| `last_synced_at` | `timestamp with time zone` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |
| `management` | `text` | 是 | `'smart'::text` |

## taxonomy_items

- `PRIMARY KEY (id)`
- `CHECK (item_type = 'Genre'::text)`
- `CREATE UNIQUE INDEX idx_taxonomy_items_kind_name ON public.taxonomy_items USING btree (item_type, lower(name))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `nextval('emby_public_media_id_seq'::regclass)` |
| `item_type` | `text` | 是 | — |
| `name` | `text` | 是 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `date_modified` | `timestamp with time zone` | 是 | `now()` |

## user_collection_data

- `PRIMARY KEY (user_id, collection_id)`
- `FOREIGN KEY (collection_id) REFERENCES collections(id) ON DELETE CASCADE`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `collection_id` | `bigint` | 是 | — |
| `is_favorite` | `boolean` | 是 | `false` |

## user_images

- `UNIQUE (user_id, image_type, image_index)`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK (image_index >= 0)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `bigint` | 是 | `IDENTITY BY DEFAULT` |
| `user_id` | `uuid` | 是 | — |
| `image_type` | `text` | 是 | — |
| `image_index` | `integer` | 是 | `0` |
| `path` | `text` | 是 | — |
| `tag` | `text` | 是 | — |
| `width` | `integer` | 否 | — |
| `height` | `integer` | 否 | — |
| `size` | `bigint` | 否 | — |
| `format` | `text` | 否 | — |

## user_item_data

- `PRIMARY KEY (user_id, content_id)`
- `FOREIGN KEY (content_id) REFERENCES content_identities(id) ON DELETE RESTRICT`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK (play_count >= 0 AND playback_position_ticks >= 0)`
- `FOREIGN KEY (resume_version_id) REFERENCES media_versions(id) ON DELETE SET NULL`
- `CHECK (resume_version_id IS NULL OR (playback_position_ticks > 0 AND NOT played))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `content_id` | `bigint` | 是 | — |
| `playback_position_ticks` | `bigint` | 是 | `0` |
| `play_count` | `integer` | 是 | `0` |
| `is_favorite` | `boolean` | 是 | `false` |
| `played` | `boolean` | 是 | `false` |
| `last_played_date` | `timestamp with time zone` | 否 | — |
| `rating` | `real` | 否 | — |
| `hide_from_resume` | `boolean` | 是 | `false` |
| `playback_position_updated_at` | `timestamp with time zone` | 否 | — |
| `resume_version_id` | `bigint` | 否 | — |

## user_notifications

- `PRIMARY KEY (id)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK (NOT is_self_notification OR user_id IS NOT NULL)`
- `CHECK (array_position(user_ids, NULL::uuid) IS NULL AND array_position(library_ids, NULL::bigint) IS NULL AND array_position(device_ids, NULL::text) IS NULL AND array_position(event_ids, NULL::text) IS NULL)`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `uuid` | 是 | `gen_random_uuid()` |
| `notifier_key` | `text` | 是 | `'webhooks'::text` |
| `friendly_name` | `text` | 是 | — |
| `enabled` | `boolean` | 是 | `true` |
| `user_id` | `uuid` | 否 | — |
| `user_ids` | `uuid[]` | 是 | `'{}'::uuid[]` |
| `device_ids` | `text[]` | 是 | `'{}'::text[]` |
| `library_ids` | `bigint[]` | 是 | `'{}'::bigint[]` |
| `event_ids` | `text[]` | 是 | `'{}'::text[]` |
| `is_self_notification` | `boolean` | 是 | `false` |
| `group_items` | `boolean` | 是 | `true` |
| `options` | `jsonb` | 是 | `'{}'::jsonb` |
| `custom_headers` | `jsonb` | 是 | `'{}'::jsonb` |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## user_person_data

- `PRIMARY KEY (user_id, person_id)`
- `FOREIGN KEY (person_id) REFERENCES people(id) ON DELETE CASCADE`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `person_id` | `bigint` | 是 | — |
| `is_favorite` | `boolean` | 是 | `false` |

## user_scrobble_accounts

- `PRIMARY KEY (user_id, provider)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK (provider = ANY (ARRAY['trakt'::text, 'ducklog'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `provider` | `text` | 是 | — |
| `enabled` | `boolean` | 是 | `true` |
| `remote_username` | `text` | 否 | — |
| `access_token` | `text` | 是 | — |
| `refresh_token` | `text` | 是 | — |
| `token_expires_at` | `timestamp with time zone` | 是 | — |
| `scrobble_enabled` | `boolean` | 是 | `true` |
| `sync_manual_playstate` | `boolean` | 是 | `true` |
| `sync_favorites` | `boolean` | 是 | `false` |
| `sync_collection` | `boolean` | 是 | `false` |
| `import_watched_enabled` | `boolean` | 是 | `true` |
| `import_playback_progress` | `boolean` | 是 | `true` |
| `skip_unwatched_import` | `boolean` | 是 | `true` |
| `binding_version` | `bigint` | 是 | `nextval('user_scrobble_accounts_binding_version_seq'::regclass)` |
| `last_activities` | `jsonb` | 是 | `'{}'::jsonb` |
| `last_etags` | `jsonb` | 是 | `'{}'::jsonb` |
| `last_sync_at` | `timestamp with time zone` | 否 | — |
| `last_error` | `text` | 否 | — |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## user_series_track_selections

- `PRIMARY KEY (user_id, series_entity_id, track_type)`
- `FOREIGN KEY (series_entity_id, series_type) REFERENCES media_entities(id, type) ON DELETE CASCADE`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `CHECK (series_type = 'Series'::text)`
- `CHECK (track_type = ANY (ARRAY['audio'::text, 'subtitle'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `series_entity_id` | `bigint` | 是 | — |
| `series_type` | `text` | 是 | `'Series'::text` |
| `track_type` | `text` | 是 | — |
| `selection` | `jsonb` | 是 | — |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## user_track_selections

- `PRIMARY KEY (user_id, version_id, track_type)`
- `FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE`
- `FOREIGN KEY (version_id) REFERENCES media_versions(id) ON DELETE CASCADE`
- `CHECK (track_type = ANY (ARRAY['audio'::text, 'subtitle'::text]))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `user_id` | `uuid` | 是 | — |
| `version_id` | `bigint` | 是 | — |
| `track_type` | `text` | 是 | — |
| `selection` | `jsonb` | 是 | — |
| `updated_at` | `timestamp with time zone` | 是 | `now()` |

## users

- `configuration` 必须是对象。可选的 `TypedSettings` 和 `DisplayPreferences` 分别由对应的专用接口维护，存在时也必须是对象。

- `policy` 必须是对象。管理员、禁用、隐藏、全设备和全库开关只接受布尔值，`EnabledDevices` 只接受字符串数组。

- `UNIQUE (name)`
- `PRIMARY KEY (id)`
- `CHECK ((source_server_id IS NULL) = (source_user_id IS NULL))`
- `CREATE UNIQUE INDEX idx_users_name_lower_unique ON public.users USING btree (lower(name))`
- `CREATE UNIQUE INDEX users_source_identity_unique ON public.users USING btree (source_server_id, source_user_id) WHERE ((source_server_id IS NOT NULL) AND (source_user_id IS NOT NULL))`

| 字段 | 类型 | 必填 | 默认值或生成规则 |
|---|---|---|---|
| `id` | `uuid` | 是 | `gen_random_uuid()` |
| `name` | `text` | 是 | — |
| `password_hash` | `text` | 是 | — |
| `policy` | `jsonb` | 是 | `'{}'::jsonb` |
| `configuration` | `jsonb` | 是 | `'{}'::jsonb` |
| `created_at` | `timestamp with time zone` | 是 | `now()` |
| `last_login_at` | `timestamp with time zone` | 否 | — |
| `last_activity_at` | `timestamp with time zone` | 否 | — |
| `source_server_id` | `text` | 否 | — |
| `source_user_id` | `text` | 否 | — |
| `is_disabled` | `boolean` | 是 | `GENERATED ALWAYS AS (COALESCE(policy->'IsDisabled' = 'true'::jsonb, false)) STORED` |
