-- 仅在用 PG19 建库脚本初始化的隔离空库中执行。任何断言失败均停止。
BEGIN;
SET LOCAL search_path = public, pg_catalog;
DO $$
BEGIN
    IF current_database() !~ '_test$' OR EXISTS (SELECT FROM libraries)
       OR (SELECT count(*) FROM pg_tables WHERE schemaname='public' AND tablename <> '_sqlx_migrations') <> 45
       OR EXISTS (SELECT FROM pg_constraint WHERE connamespace='public'::regnamespace AND NOT convalidated)
    THEN RAISE EXCEPTION 'Unexpected database or unvalidated schema'; END IF;
END $$;

CREATE FUNCTION pg_temp.require(ok boolean, label text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF ok IS DISTINCT FROM TRUE THEN RAISE EXCEPTION 'Failed: %',label; END IF;
END $$;

CREATE FUNCTION pg_temp.reject(stmt text, expected text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        EXECUTE stmt;
        SET CONSTRAINTS ALL IMMEDIATE;
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE = expected THEN RETURN; END IF;
        RAISE;
    END;
    RAISE EXCEPTION 'Expected SQLSTATE % for %', expected, stmt;
END $$;

INSERT INTO libraries(id,name,type,kind) VALUES
    (10,'A','movies','physical'),(11,'B','movies','physical'),(12,'榜单','movies','external');
INSERT INTO content_identities(id,type) OVERRIDING SYSTEM VALUE VALUES
    (1,'Movie'),(2,'Movie'),(3,'Series'),(4,'Season'),(5,'Episode'),(6,'Episode'),(7,'Movie');
INSERT INTO content_keys VALUES ('movie:tmdb:100',1),('movie:imdb:tt100',1);
INSERT INTO media_entities(id,library_id,content_id,name,type,tv_parent_id,tv_parent_type) VALUES
    (1,10,1,'甲','Movie',NULL,NULL),(2,10,2,'乙','Movie',NULL,NULL),
    (3,11,1,'甲·库B','Movie',NULL,NULL),(4,10,3,'剧','Series',NULL,NULL),
    (5,10,4,'第一季','Season',4,'Series'),(6,10,5,'第一集','Episode',5,'Season');
INSERT INTO media_entities(id,library_id,content_id,name,type,tv_parent_id,tv_parent_type,extra_data)
    VALUES (7,10,6,'第二集','Episode',5,'Season','{"SeriesName":"剧","SeasonName":"第一季","ParsedName":"又名"}');
SELECT pg_temp.require((SELECT search_text = E'第二集\n又名' FROM media_entities WHERE id=7),
    'insert search keys are local to the episode');
INSERT INTO media_presentations(id,entity_id,library_id,source_group)
    SELECT id,id,library_id,'/same' FROM media_entities;
INSERT INTO media_versions(id,presentation_id,entity_id,library_id,path) VALUES
    (101,1,1,10,'/same/甲.1080p.mkv'),(102,1,1,10,'/same/甲.2160p.mkv'),
    (103,2,2,10,'/same/乙.mkv'),(104,3,3,11,'/same/甲.1080p.mkv'),
    (105,6,6,10,'/same/S01E01.a.mkv'),(106,6,6,10,'/same/S01E01.b.mkv'),
    (107,7,7,10,'/same/S01E02.mkv');
INSERT INTO media_versions(id,presentation_id,entity_id,library_id,is_synthetic)
    VALUES (108,4,4,10,true),(109,5,5,10,true);
INSERT INTO media_entity_provider_ids(entity_id,library_id,media_type,provider,external_id)
    VALUES (1,10,'Movie','tmdb','100'), (3,11,'Movie','tmdb','100');
INSERT INTO remote_episode_catalog(series_entity_id,provider,season_number,episode_number)
    VALUES (4,'tmdb',1,1);
INSERT INTO people(id,name) VALUES (110,'张三'),(111,'张三');
INSERT INTO person_provider_ids VALUES(110,'tmdb','1'),(111,'tmdb','2');
INSERT INTO person_credits(entity_id,ordinal,person_id,credited_name,person_type,role) VALUES
    (1,0,110,'张三','Actor','甲'),(1,1,110,'张三','Actor','乙'),
    (1,2,110,'张三','Director',''),(2,0,111,'张三','Actor','丙'),(3,0,110,'别名','Actor','甲');
INSERT INTO users(id,name,password_hash) VALUES ('00000000-0000-0000-0000-000000000001','demo','fixture');
UPDATE users SET policy='{"IsDisabled":true}';
SELECT pg_temp.require((SELECT is_disabled FROM users),'disable account by policy');
SELECT pg_temp.reject($q$UPDATE users SET is_disabled=false$q$,'428C9');
SELECT pg_temp.reject($q$UPDATE users SET policy='{"IsDisabled":"false"}'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE users SET policy='{"EnabledDevices":["phone",null]}'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE users SET policy='[]'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE users SET configuration='[]'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE users SET configuration='{"TypedSettings":false}'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE users SET configuration='{"DisplayPreferences":null}'$q$,'23514');
UPDATE users SET policy='{}';
SELECT pg_temp.require((SELECT NOT is_disabled FROM users),'omitted disable flag uses Emby default');
INSERT INTO api_keys(key,name) VALUES ('sample','sample');
INSERT INTO sessions(id,device_id,api_key_id) SELECT 'client','phone',id FROM api_keys WHERE key='sample';
INSERT INTO sessions(id,device_id,user_id) SELECT 'login','phone',id FROM users;
DELETE FROM api_keys WHERE key='sample';
SELECT pg_temp.require(NOT EXISTS(SELECT FROM sessions WHERE id='client')
    AND EXISTS(SELECT FROM sessions WHERE id='login'),'key revocation preserves login');
INSERT INTO user_item_data(user_id,content_id,playback_position_ticks) SELECT id,1,12345 FROM users;
INSERT INTO user_track_selections(user_id,version_id,track_type,selection) SELECT id,101,'audio','{}' FROM users;
INSERT INTO user_series_track_selections(user_id,series_entity_id,track_type,selection)
    SELECT id,4,'subtitle','{}' FROM users;
INSERT INTO playlists(id,user_id,name) SELECT 112,id,'片单' FROM users;
INSERT INTO playlist_items(playlist_id,content_id,sort_order) VALUES (112,1,0),(112,1,1);
DELETE FROM playlist_items WHERE playlist_id=112 AND entry_id=2;
INSERT INTO playlist_items(playlist_id,content_id,sort_order) VALUES (112,1,1);
DELETE FROM playlist_items WHERE playlist_id=112 AND entry_id=2;
INSERT INTO collections(id,name,management) VALUES (113,'手动','manual'),(114,'智能','smart'),(115,'外部','external');
INSERT INTO collection_items(collection_id,content_id) VALUES (113,1);
INSERT INTO smart_collections(collection_id) VALUES (114);
INSERT INTO external_lists(id,name,provider,output_mode,target_collection_id,target_library_id)
    VALUES (1,'一','tmdb_list','collection',115,NULL),(2,'二','tmdb_list','virtual_library',NULL,12);
INSERT INTO external_list_sources VALUES(1,10);
INSERT INTO external_list_pins VALUES(1,1,0);
INSERT INTO images(entity_id,image_type,path,tag) VALUES (1,'Primary','/cover','t');
INSERT INTO metadata_scrape_queue(version_id,name,observed_type) VALUES (101,'甲','Movie');
UPDATE media_entities SET locked_fields = '["Name","CustomExtension"]' WHERE id=1;
SELECT pg_temp.reject($q$UPDATE media_entities SET locked_fields='{}' WHERE id=1$q$,'23514');
SELECT pg_temp.reject($q$UPDATE media_entities SET locked_fields='["Name",["Cast"]]' WHERE id=1$q$,'23514');
SELECT pg_temp.reject($q$UPDATE metadata_scrape_queue SET image_paths='null' WHERE version_id=101$q$,'23514');
SELECT pg_temp.reject($q$UPDATE metadata_scrape_queue SET image_paths='["/a.jpg",1]' WHERE version_id=101$q$,'23514');
SELECT pg_temp.reject($q$UPDATE metadata_scrape_queue SET replace_image_paths='null' WHERE version_id=101$q$,'23514');
SELECT pg_temp.reject($q$UPDATE metadata_scrape_queue SET replace_image_paths='["/a.jpg",1]' WHERE version_id=101$q$,'23514');
SELECT pg_temp.require((SELECT locked_fields='["Name","CustomExtension"]' FROM media_entities WHERE id=1),'field locks survive bad writes');
SET CONSTRAINTS ALL IMMEDIATE;

UPDATE media_entities SET name='新剧名' WHERE id=4;
UPDATE media_entities SET name='新季名' WHERE id=5;
SELECT pg_temp.require((SELECT count(*)=2 FROM catalog_entries
    WHERE id IN (6,7) AND series_name='新剧名' AND season_name='新季名')
    AND (SELECT extra_data->>'SeriesName'='剧' AND extra_data->>'SeasonName'='第一季'
         FROM media_entities WHERE id=7),'current TV names without writing child labels');
SELECT pg_temp.require((SELECT array_agg(parent_entity_id ORDER BY parent_entity_id) = ARRAY[4,5]::bigint[]
    FROM tv_folder_scope WHERE folder_id=108 AND folder_type='Series'),'series scope');
SELECT pg_temp.require((SELECT array_agg(parent_entity_id) = ARRAY[5]::bigint[]
    FROM tv_folder_scope WHERE folder_id=109 AND folder_type='Season'),'season scope');
SELECT pg_temp.require((SELECT count(*)=2 FROM media_entities
    WHERE library_id=10 AND type='Movie' AND primary_version_id IS NOT NULL),'movies');
SELECT pg_temp.require((SELECT count(DISTINCT e.id)=2 AND count(*)=3 FROM media_entities e
    JOIN media_versions v ON v.entity_id=e.id WHERE e.type='Episode' AND e.tv_parent_id=5),'episodes');
SELECT pg_temp.require((SELECT count(*)=3 AND count(DISTINCT p.id)=2 AND count(DISTINCT lower(p.name))=1
    FROM person_credits c JOIN people p ON p.id=c.person_id JOIN media_entities e ON e.id=c.entity_id
    WHERE e.library_id=10 AND c.person_type='Actor'),'person vs name vs credit');
SELECT pg_temp.require((SELECT count(DISTINCT e.id)=1 FROM person_credits c JOIN media_entities e ON e.id=c.entity_id
    WHERE c.person_id=110 AND c.person_type='Actor' AND e.library_id=10 AND e.type='Movie'),'one movie');
SELECT pg_temp.require((SELECT count(*)=2 AND bool_and(d.playback_position_ticks=12345)
    FROM user_item_data d JOIN media_entities e USING(content_id) JOIN media_versions v ON v.entity_id=e.id
    WHERE e.library_id=10),'visible library only');

-- 除预期错误外，语法、字段、触发器等其他错误一律向外抛出。
SELECT pg_temp.reject($q$UPDATE media_entities SET official_rating = '   ' WHERE id=1$q$,'23514');
SELECT pg_temp.reject($q$UPDATE media_entities SET official_rating = U&'\0009\000A\00A0\3000' WHERE id=1$q$,'23514');
SELECT pg_temp.require(
    public.linlang_trim_ws(U&'\00A0\3000\0009TV-MA\202F\000D\000A') = 'TV-MA'
    AND public.linlang_normalized_text_array(
        jsonb_build_array(U&'\3000NSFW\00A0', U&'\0009\00A0\3000')
    ) = '["nsfw"]'::jsonb,
    'linlang_trim_ws and linlang_normalized_text_array normalize all Unicode White_Space'
);
SELECT pg_temp.reject($q$UPDATE media_entities SET tags = '{}'::jsonb WHERE id=1$q$,'23514');
SELECT pg_temp.reject($q$UPDATE media_entities SET tags = '["ok", 1]'::jsonb WHERE id=1$q$,'23514');
SELECT pg_temp.reject($q$UPDATE media_entities SET index_number_end = 2 WHERE id=1$q$,'23514');
SELECT pg_temp.reject($q$UPDATE media_entities SET index_number = 2, index_number_end = 2 WHERE id=6$q$,'23514');
SELECT pg_temp.reject($q$UPDATE media_versions SET media_sources = '{}'::jsonb WHERE id=101$q$,'23514');
SELECT pg_temp.reject($q$INSERT INTO libraries(id,name,type) VALUES (9,'bad','movies')$q$,'23514');
SELECT pg_temp.reject($q$INSERT INTO people(id,name) VALUES (9,'bad')$q$,'23514');
SELECT pg_temp.reject($q$INSERT INTO external_list_items(id,list_id,"position",media_type,title) VALUES (9,1,0,'Movie','bad')$q$,'23514');
INSERT INTO external_list_items(list_id,"position",media_type,title,enriched_language) VALUES (1,1,'Movie','示例','zh-CN');
SELECT pg_temp.reject($q$UPDATE external_list_items SET enriched_language = '   ' WHERE list_id=1 AND "position"=1$q$,'23514');
UPDATE external_list_items SET enriched_language = NULL WHERE list_id=1 AND "position"=1;
SELECT pg_temp.require((SELECT enriched_language IS NULL FROM external_list_items WHERE list_id=1 AND "position"=1),'external_list_items.enriched_language accepts non-empty language or NULL');
DELETE FROM external_list_items WHERE list_id=1 AND "position"=1;
SELECT pg_temp.require(
    public.emby_provider_name('tmdbeg') = 'TmdbEg'
    AND public.emby_provider_name('zap2it') = 'Zap2It',
    'canonical provider casing preserves TmdbEg and Zap2It'
);
SELECT pg_temp.reject('UPDATE media_versions SET content_revision = -1 WHERE id=101','23514');
SELECT pg_temp.reject($q$UPDATE media_versions SET path='/same/乙.mkv' WHERE id=101$q$,'23505');
SELECT pg_temp.reject('UPDATE media_versions SET library_id=11 WHERE id=103','23503');
SELECT pg_temp.reject('UPDATE media_versions SET presentation_id=2 WHERE id=101','23503');
SELECT pg_temp.reject('UPDATE media_entities SET primary_version_id=103 WHERE id=1','23503');
SELECT pg_temp.reject('UPDATE media_entities SET primary_version_id=NULL WHERE id=1','23514');
SELECT pg_temp.reject('UPDATE media_entities SET content_id=3 WHERE id=1','23503');
SELECT pg_temp.reject($q$INSERT INTO media_entities(id,library_id,content_id,name,type)
    VALUES(99,12,1,'虚拟库副本','Movie')$q$,'23503');
SELECT pg_temp.reject('UPDATE media_entities SET tv_parent_id=1 WHERE id=6','23503');
SELECT pg_temp.reject('UPDATE media_entities SET tv_parent_id=NULL WHERE id=6','23514');
SELECT pg_temp.reject($q$UPDATE media_entities SET tv_parent_id=6,tv_parent_type='Episode' WHERE id=5$q$,'23514');
SELECT pg_temp.reject($q$INSERT INTO media_entities(id,library_id,name,type,content_id,tv_parent_id,tv_parent_type)
    VALUES (99,11,'跨库','Season',4,4,'Series')$q$,'23503');
SELECT pg_temp.reject('UPDATE remote_episode_catalog SET series_entity_id=1','23503');
SELECT pg_temp.reject($q$UPDATE media_entity_provider_ids SET media_type='Episode' WHERE entity_id=1$q$,'23503');
SELECT pg_temp.reject($q$INSERT INTO media_entity_provider_ids VALUES(2,10,'Movie','tmdb','100')$q$,'23505');
SELECT pg_temp.reject('UPDATE person_credits SET person_id=999 WHERE entity_id=2','23503');
SELECT pg_temp.reject('DELETE FROM people WHERE id=110','23001');
SELECT pg_temp.reject('UPDATE user_series_track_selections SET series_entity_id=1','23503');
SELECT pg_temp.reject('UPDATE images SET library_id=10','23514');
SELECT pg_temp.reject('UPDATE images SET entity_id=999','23503');
SELECT pg_temp.reject('UPDATE external_lists SET target_library_id=10 WHERE id=2','23503');
SELECT pg_temp.reject('UPDATE external_lists SET target_collection_id=114 WHERE id=1','23503');
SELECT pg_temp.reject('UPDATE external_lists SET target_collection_id=115 WHERE id=2','23514');
SELECT pg_temp.reject('INSERT INTO smart_collections(collection_id) VALUES(115)','23503');
SELECT pg_temp.reject('INSERT INTO collection_items(collection_id,content_id) VALUES(113,1)','23505');
SELECT pg_temp.reject('DELETE FROM content_identities WHERE id=1','23001');
SELECT pg_temp.reject($q$INSERT INTO scheduled_tasks(id,key,name,state) VALUES('t','work','T','Running')$q$,'23514');
INSERT INTO scheduled_tasks(id,key,name) VALUES ('t','work','T');
SELECT pg_temp.reject($q$INSERT INTO scheduled_tasks(id,key,name) VALUES('t2','work','Other')$q$,'23505');
SELECT pg_temp.reject($q$INSERT INTO scheduled_tasks(id,key,name) VALUES('t3',' ','Other')$q$,'23514');
SELECT pg_temp.reject($q$INSERT INTO scheduled_tasks(id,name) VALUES('t4','Other')$q$,'23502');
SELECT pg_temp.reject($q$UPDATE scheduled_tasks SET triggers='{}' WHERE key='work'$q$,'23514');
SELECT pg_temp.reject($q$INSERT INTO content_keys VALUES ('movie:tmdb:100',2)$q$,'23505');
SELECT pg_temp.reject('INSERT INTO external_list_sources VALUES (1,999)','23503');
SELECT pg_temp.reject('INSERT INTO external_list_pins VALUES (1,2,0)','23505');
SELECT pg_temp.reject($q$INSERT INTO person_provider_ids VALUES (111,'tmdb','1')$q$,'23505');
SELECT pg_temp.reject($q$INSERT INTO scrobble_excluded_libraries SELECT id,'trakt',10 FROM users$q$,'23503');
INSERT INTO user_scrobble_accounts(user_id,provider,access_token,refresh_token,token_expires_at)
    SELECT id,'trakt','fixture','fixture',now() FROM users;
INSERT INTO scrobble_excluded_libraries SELECT id,'trakt',10 FROM users;
DELETE FROM user_scrobble_accounts WHERE provider='trakt';
SELECT pg_temp.require(NOT EXISTS(SELECT FROM scrobble_excluded_libraries),'exclusions follow account');
UPDATE media_versions SET media_streams='[{"Type":"Subtitle"}]',media_sources='[{"RunTimeTicks":4321}]'
 WHERE id=102;
SELECT pg_temp.require((SELECT has_subtitles AND run_time_ticks=4321
    FROM media_versions WHERE id=102),'probe fields');

-- 事务中移动版本和解除误识别。业务重扫是否尊重 manual 由调用方另外验证。
SET CONSTRAINTS ALL DEFERRED;
INSERT INTO media_presentations(id,entity_id,library_id,grouping_mode) VALUES(8,1,10,'manual');
UPDATE media_versions SET presentation_id=8,path='/other/甲.mkv',run_time_ticks=3000 WHERE id=102;
SET CONSTRAINTS ALL IMMEDIATE;
SELECT pg_temp.require((SELECT primary_version_id=102 FROM media_entities WHERE id=1)
    AND (SELECT run_time_ticks=4321 FROM media_versions WHERE id=102),'promote and retain measured duration');
UPDATE user_item_data SET resume_version_id=102 WHERE content_id=1;
SELECT pg_temp.reject('UPDATE user_item_data SET played=true WHERE content_id=1','23514');
SELECT pg_temp.reject('UPDATE user_item_data SET resume_version_id=999 WHERE content_id=1','23503');
UPDATE media_entities SET content_id=7 WHERE id=3;
SELECT pg_temp.require(NOT EXISTS(SELECT FROM user_item_data WHERE content_id=7),'no stolen progress');
UPDATE media_entities SET content_id=1 WHERE id=3;
DELETE FROM media_versions WHERE id=108;
SELECT pg_temp.require((SELECT tv_parent_id=4 FROM media_entities WHERE id=5)
    AND EXISTS(SELECT FROM remote_episode_catalog),'series independent of synthetic version');
DELETE FROM media_versions WHERE id=102;
SELECT pg_temp.require((SELECT primary_version_id=101 FROM media_entities WHERE id=1)
    AND (SELECT resume_version_id IS NULL AND playback_position_ticks=12345
           FROM user_item_data WHERE content_id=1),'promote sibling and retain resume point');
DELETE FROM media_versions WHERE id=101;
SELECT pg_temp.require((SELECT primary_version_id IS NULL FROM media_entities WHERE id=1)
    AND NOT EXISTS(SELECT FROM metadata_scrape_queue) AND NOT EXISTS(SELECT FROM user_track_selections)
    AND EXISTS(SELECT FROM user_series_track_selections),'last version');
DELETE FROM collections WHERE id=115;
SELECT pg_temp.require((SELECT target_collection_id IS NULL FROM external_lists WHERE id=1),'unbind only');
DELETE FROM media_entities WHERE id IN (1,3);
SELECT pg_temp.require((SELECT array_agg(entry_id ORDER BY sort_order)=ARRAY[1,3]::bigint[] FROM playlist_items)
    AND EXISTS(SELECT FROM collection_items WHERE content_id=1)
    AND EXISTS(SELECT FROM user_item_data WHERE content_id=1 AND playback_position_ticks=12345)
    AND NOT EXISTS(SELECT FROM images) AND NOT EXISTS(SELECT FROM external_list_pins),'retain shared state');
INSERT INTO emby_import_jobs(scope,source_url) VALUES ('Libraries','https://source.invalid/');
INSERT INTO emby_import_job_libraries(job_id,source_library_id,name,collection_type)
    SELECT id,'lib','Movies','movies' FROM emby_import_jobs;
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET scope='Unknown'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET state='Unknown'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET started_at=now()$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET state='Running'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET state='Completed',completed_at=now()$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET state='Cancelled'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET completed_at=now()$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_jobs SET summary_json='[]'$q$,'23514');
SELECT pg_temp.reject($q$UPDATE emby_import_job_libraries SET state='Queued'$q$,'23514');
UPDATE emby_import_jobs SET state='Running',started_at=now();
UPDATE emby_import_job_libraries SET state='Completed';
UPDATE emby_import_jobs SET state='Completed',completed_at=now();
INSERT INTO emby_import_jobs(scope,source_url,state,completed_at) VALUES
    ('Users','https://source.invalid/','Failed',now()),
    ('Full','https://source.invalid/','Cancelled',now());
SELECT pg_temp.require((SELECT count(*)=2 FROM emby_import_jobs WHERE started_at IS NULL AND completed_at IS NOT NULL),
    'import may fail or be cancelled before the worker starts');
DELETE FROM emby_import_jobs WHERE state='Completed';
SELECT pg_temp.require(NOT EXISTS(SELECT FROM emby_import_job_libraries),'deleting import history removes tracked libraries');
SELECT pg_temp.require(
    (SELECT count(*) = 3
       FROM pg_index i
       JOIN pg_class c ON c.oid = i.indexrelid
      WHERE c.relnamespace = 'public'::regnamespace
        AND i.indisvalid
        AND i.indisready
        AND c.relname IN (
            'media_versions_library_path_pattern_idx',
            'media_presentations_library_source_group_pattern_idx',
            'images_path_pattern_idx'
        )
        AND pg_get_indexdef(c.oid) LIKE '%text_pattern_ops%'),
    'text_pattern_ops prefix indexes exist and are valid'
);
SELECT pg_temp.require(
    (SELECT pg_get_indexdef('public.media_versions_library_path_pattern_idx'::regclass) LIKE '%WHERE (path IS NOT NULL)%')
    AND (SELECT pg_get_indexdef('public.media_presentations_library_source_group_pattern_idx'::regclass) LIKE '%WHERE (source_group IS NOT NULL)%')
    AND (SELECT pg_get_indexdef('public.images_path_pattern_idx'::regclass) LIKE '%INCLUDE (entity_id)%'),
    'text_pattern_ops prefix indexes match expected predicates and cover columns'
);
ROLLBACK;
SELECT 'schema checks passed';
