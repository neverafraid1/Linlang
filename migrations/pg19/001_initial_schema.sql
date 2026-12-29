-- Linlang PG19 空库基线。由 SQLx 在单个事务中执行，不升级旧版数据。
SET LOCAL search_path = pg_catalog, public;
DO $guard$
BEGIN
    IF EXISTS (SELECT FROM pg_tables WHERE schemaname='public' AND tablename <> '_sqlx_migrations') THEN
        RAISE EXCEPTION 'Linlang PG19 requires a new empty database. Existing tables will not be converted.';
    END IF;
END
$guard$;

-- 条目与媒体投影
CREATE FUNCTION public.check_representative() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF EXISTS (SELECT FROM public.media_entities e
                WHERE e.id=NEW.id AND e.primary_version_id IS NULL
                  AND EXISTS (SELECT FROM public.media_versions v WHERE v.entity_id=e.id))
    THEN RAISE EXCEPTION 'missing representative for entity %', NEW.id USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.default_collection_search_text() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.search_text = '' THEN
        NEW.search_text := LOWER(BTRIM(NEW.name));
    END IF;
    RETURN NEW;
END;
$$;

-- TV labels are searched on their visible owner through tv_folder_scope.
CREATE FUNCTION public.default_media_entity_search_text() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.search_text = '' THEN
        NEW.search_text := LOWER(CONCAT_WS(
            E'\n',
            NULLIF(BTRIM(NEW.name), ''),
            NULLIF(BTRIM(NEW.original_title), ''),
            NULLIF(BTRIM(NEW.sort_name), ''),
            NULLIF(BTRIM(NEW.extra_data ->> 'ParsedName'), '')
        ));
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.default_person_search_text() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.search_text = '' THEN
        NEW.search_text := LOWER(BTRIM(NEW.name));
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.linlang_extract_media_source_run_time_ticks(sources jsonb)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT ticks FROM (
        SELECT CASE WHEN pg_input_is_valid(source->>'RunTimeTicks', 'bigint')
                    THEN (source->>'RunTimeTicks')::bigint END AS ticks
          FROM jsonb_array_elements(sources) AS source
    ) durations WHERE ticks > 0 LIMIT 1
$$;

CREATE FUNCTION public.set_version_runtime() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.run_time_ticks := COALESCE(
        public.linlang_extract_media_source_run_time_ticks(NEW.media_sources),
        CASE WHEN NEW.run_time_ticks > 0 THEN NEW.run_time_ticks END
    );
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.linlang_normalized_text_array(value jsonb) RETURNS jsonb
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
    SELECT COALESCE(
        (
            SELECT jsonb_agg(DISTINCT LOWER(BTRIM(element)))
            FROM jsonb_array_elements_text(
                CASE
                    WHEN jsonb_typeof(value) = 'array' THEN value
                    ELSE '[]'::jsonb
                END
            ) AS element
            WHERE BTRIM(element) <> ''
        ),
        '[]'::jsonb
    )
$$;

CREATE FUNCTION public.linlang_search_bigrams(input text) RETURNS text[]
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
    SELECT ARRAY(
        SELECT DISTINCT SUBSTRING(LOWER(input) FROM position FOR 2)
        FROM generate_series(1, GREATEST(char_length(input) - 1, 0)) AS position
    )
$$;

CREATE FUNCTION public.linlang_search_cjk_unigrams(input text) RETURNS text[]
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
    SELECT ARRAY(
        SELECT DISTINCT ch
        FROM string_to_table(input, NULL) AS t(ch)
        WHERE ascii(ch) BETWEEN 19968 AND 40959      -- U+4E00..U+9FFF CJK Unified Ideographs
           OR ascii(ch) BETWEEN 13312 AND 19903      -- U+3400..U+4DBF CJK Unified Ideographs Extension A
           OR ascii(ch) BETWEEN 63744 AND 64255      -- U+F900..U+FAFF CJK Compatibility Ideographs
           OR ascii(ch) BETWEEN 131072 AND 173791    -- U+20000..U+2A6DF CJK Unified Ideographs Extension B
    )
$$;

CREATE FUNCTION public.refresh_media_entity_primary_version(target_entity_id bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    winner bigint;
BEGIN
    PERFORM 1 FROM public.media_entities WHERE id = target_entity_id FOR NO KEY UPDATE;

    SELECT v.id INTO winner
      FROM public.media_versions v WHERE v.entity_id = target_entity_id
     ORDER BY (v.run_time_ticks IS NULL), v.id
     LIMIT 1;
    UPDATE public.media_entities SET primary_version_id = winner
     WHERE id = target_entity_id AND primary_version_id IS DISTINCT FROM winner;
END;
$$;

CREATE FUNCTION public.sync_media_entity_primary_version() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM public.refresh_media_entity_primary_version(OLD.entity_id);
        RETURN OLD;
    ELSIF TG_OP = 'UPDATE' AND OLD.entity_id IS DISTINCT FROM NEW.entity_id THEN
        PERFORM public.refresh_media_entity_primary_version(LEAST(OLD.entity_id, NEW.entity_id));
        PERFORM public.refresh_media_entity_primary_version(GREATEST(OLD.entity_id, NEW.entity_id));
    ELSE
        PERFORM public.refresh_media_entity_primary_version(NEW.entity_id);
    END IF;
    RETURN NEW;
END;
$$;

-- 表、序列与行内约束
CREATE TABLE public.activity_log (
    id bigint NOT NULL,
    name text NOT NULL,
    type text NOT NULL,
    user_id uuid,
    item_id bigint,
    date timestamp with time zone DEFAULT now() NOT NULL,
    severity text DEFAULT 'Info'::text NOT NULL,
    short_overview text,
    overview text,
    activity_user_id bigint
);

CREATE SEQUENCE public.activity_log_id_seq
    CACHE 1;

ALTER SEQUENCE public.activity_log_id_seq OWNED BY public.activity_log.id;

CREATE SEQUENCE public.activity_log_user_id_seq
    CACHE 1;

CREATE TABLE public.activity_log_user_ids (
    user_id uuid NOT NULL,
    activity_user_id bigint DEFAULT nextval('public.activity_log_user_id_seq'::regclass) NOT NULL
);

CREATE TABLE public.api_keys (
    key text NOT NULL,
    name text NOT NULL,
    user_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone,
    id bigint NOT NULL,
    app_version text DEFAULT '4.9.5.0'::text NOT NULL,
    reported_device_id text,
    device_id bigint,
    device_name text,
    ip_address text DEFAULT ''::text NOT NULL
);

CREATE SEQUENCE public.api_keys_id_seq
    CACHE 1;

ALTER SEQUENCE public.api_keys_id_seq OWNED BY public.api_keys.id;

CREATE TABLE public.collection_items (
    collection_id bigint NOT NULL,
    content_id bigint NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    added_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE SEQUENCE public.emby_public_media_id_seq
    START WITH 10
    CACHE 1;

CREATE TABLE public.collections (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    name text NOT NULL,
    user_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    overview text,
    provider_ids jsonb DEFAULT '{}'::jsonb NOT NULL,
    is_locked boolean DEFAULT false NOT NULL,
    date_modified timestamp with time zone DEFAULT now() NOT NULL,
    source_server_id text,
    source_item_id text,
    search_text text DEFAULT ''::text NOT NULL,
    pinyin_sort_name text DEFAULT ''::text NOT NULL,
    management text DEFAULT 'manual'::text NOT NULL,
    CONSTRAINT collections_check CHECK (((source_server_id IS NULL) = (source_item_id IS NULL))),
    CONSTRAINT collections_management_check CHECK ((management = ANY (ARRAY['manual'::text, 'smart'::text, 'external'::text])))
);

CREATE TABLE public.content_identities (
    id bigint NOT NULL,
    type text NOT NULL,
    CONSTRAINT content_identities_type_check CHECK ((btrim(type) <> ''::text))
);

ALTER TABLE public.content_identities ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.content_identities_id_seq
    CACHE 1
);

CREATE TABLE public.content_keys (
    data_key text NOT NULL,
    content_id bigint NOT NULL,
    CONSTRAINT content_keys_data_key_check CHECK ((btrim(data_key) <> ''::text))
);

CREATE SEQUENCE public.devices_internal_id_seq
    CACHE 1;

CREATE TABLE public.devices (
    id text NOT NULL,
    name text,
    custom_name text,
    app_name text,
    app_version text,
    last_user_id uuid,
    last_user_name text,
    date_last_activity timestamp with time zone,
    is_disabled boolean DEFAULT false NOT NULL,
    options jsonb DEFAULT '{}'::jsonb NOT NULL,
    internal_id bigint DEFAULT nextval('public.devices_internal_id_seq'::regclass) NOT NULL
);

CREATE TABLE public.emby_import_job_libraries (
    job_id uuid NOT NULL,
    source_library_id text NOT NULL,
    name text NOT NULL,
    collection_type text NOT NULL,
    state text DEFAULT 'Pending'::text NOT NULL,
    error text,
    CONSTRAINT emby_import_job_libraries_state_check CHECK (
        state IN ('Pending', 'Running', 'Completed', 'Failed', 'Cancelled')
    )
);

CREATE TABLE public.emby_import_jobs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    scope text NOT NULL,
    source_url text NOT NULL,
    state text DEFAULT 'Queued'::text NOT NULL,
    phase text DEFAULT 'queued'::text NOT NULL,
    current_name text,
    current_type text,
    processed bigint DEFAULT 0 NOT NULL,
    total bigint DEFAULT 0 NOT NULL,
    imported bigint DEFAULT 0 NOT NULL,
    skipped bigint DEFAULT 0 NOT NULL,
    failed bigint DEFAULT 0 NOT NULL,
    message text DEFAULT ''::text NOT NULL,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    summary_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT emby_import_jobs_check CHECK (((processed >= 0) AND (total >= 0) AND (imported >= 0) AND (skipped >= 0) AND (failed >= 0))),
    CONSTRAINT emby_import_jobs_scope_check CHECK (
        scope IN ('Full', 'LibrariesAndUsers', 'Libraries', 'UsersAndData', 'Users')
    ),
    CONSTRAINT emby_import_jobs_state_check CHECK (
        state IN ('Queued', 'Running', 'Completed', 'Failed', 'Cancelled')
    ),
    CONSTRAINT emby_import_jobs_started_at_check CHECK (
        CASE
            WHEN state = 'Queued' THEN started_at IS NULL
            WHEN state IN ('Running', 'Completed') THEN started_at IS NOT NULL
            ELSE true
        END
    ),
    CONSTRAINT emby_import_jobs_completed_at_check CHECK (
        (state IN ('Completed', 'Failed', 'Cancelled')) = (completed_at IS NOT NULL)
    ),
    CONSTRAINT emby_import_jobs_summary_check CHECK (jsonb_typeof(summary_json) = 'object')
);

CREATE TABLE public.external_list_items (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    list_id bigint NOT NULL,
    "position" integer NOT NULL,
    media_type text NOT NULL,
    title text NOT NULL,
    original_title text,
    production_year integer,
    overview text,
    community_rating real,
    tmdb_id text,
    imdb_id text,
    poster_url text,
    backdrop_url text,
    genres jsonb DEFAULT '[]'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT external_list_items_media_type_check CHECK ((media_type = ANY (ARRAY['Movie'::text, 'Series'::text])))
);

CREATE TABLE public.external_list_pins (
    list_id bigint NOT NULL,
    entity_id bigint NOT NULL,
    "position" integer NOT NULL,
    CONSTRAINT external_list_pins_position_check CHECK (("position" >= 0))
);

CREATE TABLE public.external_list_sources (
    list_id bigint NOT NULL,
    library_id bigint NOT NULL
);

CREATE TABLE public.external_lists (
    id bigint NOT NULL,
    name text NOT NULL,
    provider text NOT NULL,
    source_url text DEFAULT ''::text NOT NULL,
    source_list_id text DEFAULT ''::text NOT NULL,
    output_mode text NOT NULL,
    target_library_id bigint,
    target_collection_id bigint,
    show_missing_items boolean DEFAULT false NOT NULL,
    collection_type text DEFAULT 'mixed'::text NOT NULL,
    max_items integer,
    auto_refresh_hours integer DEFAULT 24 NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    last_synced_at timestamp with time zone,
    last_sync_status text DEFAULT 'idle'::text NOT NULL,
    last_error text,
    total_entries integer DEFAULT 0 NOT NULL,
    matched_entries integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    management text DEFAULT 'external'::text NOT NULL,
    source_scope text DEFAULT 'selected'::text NOT NULL,
    CONSTRAINT external_lists_check CHECK ((((output_mode = 'collection'::text) AND (target_library_id IS NULL)) OR ((output_mode = 'virtual_library'::text) AND (target_collection_id IS NULL)))),
    CONSTRAINT external_lists_collection_type_check CHECK ((collection_type = ANY (ARRAY['movies'::text, 'tvshows'::text, 'mixed'::text]))),
    CONSTRAINT external_lists_management_check CHECK ((management = 'external'::text)),
    CONSTRAINT external_lists_output_mode_check CHECK ((output_mode = ANY (ARRAY['virtual_library'::text, 'collection'::text]))),
    CONSTRAINT external_lists_provider_check CHECK ((provider = ANY (ARRAY['mdblist'::text, 'tmdb_list'::text, 'trakt_list'::text]))),
    CONSTRAINT external_lists_source_scope_check CHECK ((source_scope = ANY (ARRAY['all_visible'::text, 'selected'::text])))
);

ALTER TABLE public.external_lists ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.external_lists_id_seq
    CACHE 1
);

CREATE TABLE public.images (
    id bigint NOT NULL,
    image_type text NOT NULL,
    image_index integer DEFAULT 0 NOT NULL,
    path text NOT NULL,
    tag text NOT NULL,
    width integer,
    height integer,
    size bigint,
    format text,
    entity_id bigint,
    library_id bigint,
    collection_id bigint,
    genre_id bigint,
    CONSTRAINT images_check CHECK ((num_nonnulls(entity_id, library_id, collection_id, genre_id) = 1)),
    CONSTRAINT images_image_index_check CHECK ((image_index >= 0))
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='100', autovacuum_analyze_scale_factor='0.01', autovacuum_analyze_threshold='100');

ALTER TABLE public.images ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.images_id_seq
    CACHE 1
);

CREATE TABLE public.libraries (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    name text NOT NULL,
    type text NOT NULL,
    paths jsonb DEFAULT '[]'::jsonb NOT NULL,
    options jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_scan_at timestamp with time zone,
    kind text DEFAULT 'physical'::text NOT NULL,
    CONSTRAINT libraries_kind_check CHECK ((kind = ANY (ARRAY['physical'::text, 'virtual'::text, 'external'::text])))
);

CREATE TABLE public.media_entities (
    id bigint NOT NULL,
    guid text,
    etag text,
    library_id bigint NOT NULL,
    name text NOT NULL,
    original_title text,
    sort_name text,
    type text NOT NULL,
    index_number integer,
    observed_season_number integer,
    production_year integer,
    community_rating real,
    official_rating text,
    date_created timestamp with time zone DEFAULT now() NOT NULL,
    date_modified timestamp with time zone,
    premiere_date timestamp with time zone,
    end_date timestamp with time zone,
    is_folder boolean DEFAULT false NOT NULL,
    overview text,
    tagline text,
    genres jsonb DEFAULT '[]'::jsonb NOT NULL,
    studios jsonb DEFAULT '[]'::jsonb NOT NULL,
    tags jsonb DEFAULT '[]'::jsonb NOT NULL,
    external_urls jsonb DEFAULT '[]'::jsonb NOT NULL,
    remote_trailers jsonb DEFAULT '[]'::jsonb NOT NULL,
    locked_fields jsonb DEFAULT '[]'::jsonb NOT NULL,
    extra_data jsonb DEFAULT '{}'::jsonb NOT NULL,
    primary_version_id bigint,
    search_text text DEFAULT ''::text NOT NULL,
    pinyin_sort_name text DEFAULT ''::text NOT NULL,
    is_locked boolean DEFAULT false NOT NULL,
    tmdb_collection_id text,
    tmdb_collection_name text,
    scrape_status text,
    scrape_error text,
    scrape_attempted_at timestamp with time zone,
    scrape_next_retry_at timestamp with time zone,
    content_id bigint NOT NULL,
    tv_parent_id bigint,
    tv_parent_type text,
    browse_parent_id bigint,
    library_kind text DEFAULT 'physical' NOT NULL CHECK (library_kind = 'physical'),
    CONSTRAINT media_entities_check CHECK ((browse_parent_id <> id)),
    CONSTRAINT media_entities_community_rating_bounds CHECK (((community_rating IS NULL) OR (((community_rating)::text <> 'NaN'::text) AND (community_rating >= (0)::double precision) AND (community_rating <= (10)::double precision)))),
    CONSTRAINT media_entities_scrape_status_check CHECK ((scrape_status = ANY (ARRAY['ok'::text, 'no_match'::text, 'failed'::text]))),
    CONSTRAINT tv_direction CHECK ((((tv_parent_id IS NULL) AND (tv_parent_type IS NULL)) OR ((tv_parent_id IS NOT NULL) AND (tv_parent_type IS NOT NULL) AND (((type = 'Season'::text) AND (tv_parent_type = 'Series'::text)) OR ((type = 'Episode'::text) AND (tv_parent_type = ANY (ARRAY['Series'::text, 'Season'::text]))))))),
    CONSTRAINT media_entities_locked_fields_strings CHECK (
        jsonb_typeof(locked_fields) = 'array'
        AND NOT (locked_fields @? 'strict $[*] ? (@.type() != "string")')
    )
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='100', autovacuum_analyze_scale_factor='0.01', autovacuum_analyze_threshold='100');

ALTER TABLE public.media_entities ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.media_entities_id_seq
    CACHE 1
);

CREATE TABLE public.media_entity_provider_ids (
    entity_id bigint NOT NULL,
    library_id bigint NOT NULL,
    media_type text NOT NULL,
    provider text NOT NULL,
    external_id text NOT NULL,
    CONSTRAINT media_entity_provider_ids_check CHECK (((provider = lower(btrim(provider))) AND (provider <> ''::text) AND (external_id = btrim(external_id)) AND (external_id <> ''::text)))
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='100', autovacuum_analyze_scale_factor='0.01', autovacuum_analyze_threshold='100');

CREATE TABLE public.media_presentations (
    id bigint NOT NULL,
    entity_id bigint NOT NULL,
    library_id bigint NOT NULL,
    source_group text,
    date_created timestamp with time zone DEFAULT now() NOT NULL,
    date_modified timestamp with time zone,
    grouping_mode text DEFAULT 'auto'::text NOT NULL,
    CONSTRAINT media_presentations_grouping_mode_check CHECK ((grouping_mode = ANY (ARRAY['auto'::text, 'manual'::text])))
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='100', autovacuum_analyze_scale_factor='0.01', autovacuum_analyze_threshold='100');

ALTER TABLE public.media_presentations ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.media_presentations_id_seq
    CACHE 1
);

CREATE TABLE public.media_versions (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    entity_id bigint NOT NULL,
    library_id bigint NOT NULL,
    path text,
    is_synthetic boolean DEFAULT false NOT NULL,
    date_created timestamp with time zone DEFAULT now() NOT NULL,
    date_modified timestamp with time zone,
    run_time_ticks bigint,
    video_codec text,
    audio_codec text,
    width integer,
    height integer,
    average_frame_rate real,
    container text,
    size bigint,
    media_sources jsonb DEFAULT '[]'::jsonb NOT NULL,
    media_streams jsonb DEFAULT '[]'::jsonb NOT NULL,
    chapters jsonb DEFAULT '[]'::jsonb NOT NULL,
    extra_data jsonb DEFAULT '{}'::jsonb NOT NULL,
    presentation_id bigint NOT NULL,
    strm_target text,
    intro_start_ticks bigint,
    intro_end_ticks bigint,
    credits_start_ticks bigint,
    has_subtitles boolean GENERATED ALWAYS AS ((media_streams @> '[{"Type": "Subtitle"}]'::jsonb)) STORED NOT NULL,
    content_revision bigint NOT NULL DEFAULT 0,
    CONSTRAINT media_versions_content_revision_check CHECK (content_revision >= 0),
    CONSTRAINT media_versions_check CHECK (((jsonb_typeof(media_streams) = 'array'::text) AND (jsonb_typeof(media_sources) = 'array'::text))),
    CONSTRAINT media_versions_path_check CHECK (((path IS NULL) OR (btrim(path) <> ''::text))),
    CONSTRAINT media_versions_path_or_synthetic_check CHECK ((is_synthetic OR (path IS NOT NULL)))
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='100', autovacuum_analyze_scale_factor='0.01', autovacuum_analyze_threshold='100');

CREATE TABLE public.metadata_scrape_queue (
    version_id bigint NOT NULL,
    observed_type text NOT NULL,
    name text NOT NULL,
    production_year integer,
    media_path text,
    nfo_path text,
    image_paths jsonb DEFAULT '[]'::jsonb NOT NULL,
    force_title_search boolean DEFAULT false NOT NULL,
    is_new boolean DEFAULT false NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    next_retry_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT metadata_scrape_queue_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT metadata_scrape_queue_image_paths_strings CHECK (
        jsonb_typeof(image_paths) = 'array'
        AND NOT (image_paths @? 'strict $[*] ? (@.type() != "string")')
    )
);

CREATE TABLE public.people (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    identity_key text DEFAULT (gen_random_uuid())::text NOT NULL,
    name text NOT NULL,
    overview text,
    external_urls jsonb DEFAULT '[]'::jsonb NOT NULL,
    image_url text,
    image_path text,
    primary_image_tag text,
    metadata_refreshed_at timestamp with time zone,
    metadata_refresh_attempted_at timestamp with time zone,
    date_created timestamp with time zone DEFAULT now() NOT NULL,
    date_modified timestamp with time zone DEFAULT now() NOT NULL,
    premiere_date timestamp with time zone,
    production_locations jsonb DEFAULT '[]'::jsonb NOT NULL,
    search_text text DEFAULT ''::text NOT NULL,
    CONSTRAINT people_check CHECK (((btrim(name) <> ''::text) AND (btrim(identity_key) <> ''::text)))
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='100', autovacuum_analyze_scale_factor='0.01', autovacuum_analyze_threshold='100');

CREATE TABLE public.person_credits (
    entity_id bigint NOT NULL,
    ordinal integer NOT NULL,
    person_id bigint NOT NULL,
    credited_name text NOT NULL,
    person_type text NOT NULL,
    role text DEFAULT ''::text NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    extra_data jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT person_credits_credited_name_check CHECK ((btrim(credited_name) <> ''::text)),
    CONSTRAINT person_credits_extra_data_check CHECK ((jsonb_typeof(extra_data) = 'object'::text)),
    CONSTRAINT person_credits_ordinal_check CHECK ((ordinal >= 0))
);

CREATE TABLE public.person_provider_ids (
    person_id bigint NOT NULL,
    provider text NOT NULL,
    external_id text NOT NULL,
    CONSTRAINT person_provider_ids_external_id_check CHECK (((external_id = btrim(external_id)) AND (external_id <> ''::text))),
    CONSTRAINT person_provider_ids_provider_check CHECK (((provider = lower(btrim(provider))) AND (provider <> ''::text)))
);

CREATE TABLE public.playback_activity (
    id bigint NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    user_id uuid,
    user_id_raw text NOT NULL,
    user_name_snapshot text DEFAULT ''::text NOT NULL,
    item_id bigint,
    entity_id bigint,
    series_id bigint,
    series_name text,
    item_type text NOT NULL,
    item_name text NOT NULL,
    playback_method text DEFAULT 'DirectPlay'::text NOT NULL,
    transcode_reasons text DEFAULT ''::text NOT NULL,
    client_name text DEFAULT ''::text NOT NULL,
    device_id text DEFAULT ''::text NOT NULL,
    device_name text DEFAULT ''::text NOT NULL,
    remote_address text DEFAULT ''::text NOT NULL,
    play_duration_secs integer DEFAULT 0 NOT NULL,
    pause_duration_secs integer DEFAULT 0 NOT NULL,
    source_import_key text,
    CONSTRAINT playback_activity_check CHECK (((pause_duration_secs >= 0) AND (pause_duration_secs <= play_duration_secs))),
    CONSTRAINT playback_activity_play_duration_secs_check CHECK ((play_duration_secs >= 0))
);

CREATE SEQUENCE public.playback_activity_id_seq
    CACHE 1;

ALTER SEQUENCE public.playback_activity_id_seq OWNED BY public.playback_activity.id;

CREATE TABLE public.playback_reporting_ignored_users (
    user_id_raw text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.playlist_items (
    playlist_id bigint NOT NULL,
    content_id bigint NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    entry_id bigint GENERATED BY DEFAULT AS IDENTITY NOT NULL
);

CREATE TABLE public.playlists (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    name text NOT NULL,
    user_id uuid NOT NULL,
    media_type text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    source_server_id text,
    source_item_id text,
    date_modified timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT playlists_check CHECK (((source_server_id IS NULL) = (source_item_id IS NULL)))
);

CREATE TABLE public.remote_episode_catalog (
    series_entity_id bigint NOT NULL,
    provider text NOT NULL,
    season_number integer NOT NULL,
    episode_number integer NOT NULL,
    name text,
    overview text,
    premiere_date timestamp with time zone,
    production_year integer,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    series_type text DEFAULT 'Series' NOT NULL CHECK (series_type = 'Series')
);

CREATE TABLE public.scheduled_tasks (
    id text NOT NULL,
    name text NOT NULL,
    description text,
    category text,
    state text DEFAULT 'Idle'::text NOT NULL,
    current_progress real,
    last_execution_result jsonb,
    triggers jsonb DEFAULT '[]'::jsonb NOT NULL,
    key text NOT NULL,
    is_hidden boolean DEFAULT false NOT NULL,
    started_at timestamp with time zone,
    next_run_at timestamp with time zone,
    CONSTRAINT scheduled_tasks_check CHECK (((state = 'Idle'::text) = (started_at IS NULL))),
    CONSTRAINT scheduled_tasks_current_progress_check CHECK (((current_progress >= (0)::double precision) AND (current_progress <= (100)::double precision))),
    CONSTRAINT scheduled_tasks_state_check CHECK ((state = ANY (ARRAY['Idle'::text, 'Running'::text, 'Cancelling'::text]))),
    CONSTRAINT scheduled_tasks_key_unique UNIQUE (key),
    CONSTRAINT scheduled_tasks_key_not_blank CHECK (btrim(key) <> ''),
    CONSTRAINT scheduled_tasks_triggers_array CHECK (jsonb_typeof(triggers) = 'array')
);

CREATE TABLE public.scrobble_excluded_libraries (
    user_id uuid NOT NULL,
    provider text NOT NULL,
    library_id bigint NOT NULL
);

CREATE TABLE public.server_settings (
    key text NOT NULL,
    value text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.session_access_tokens (
    token text NOT NULL,
    session_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.sessions (
    id text NOT NULL,
    user_id uuid,
    device_id text NOT NULL,
    device_name text,
    client_name text,
    client_version text,
    app_version text,
    remote_end_point text,
    last_activity_date timestamp with time zone DEFAULT now() NOT NULL,
    now_playing_item_id bigint,
    now_playing_position_ticks bigint,
    is_active boolean DEFAULT true NOT NULL,
    capabilities jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    api_key_id bigint
);

CREATE TABLE public.smart_collections (
    collection_id bigint NOT NULL,
    collection_type text DEFAULT 'mixed'::text NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    matched_count integer DEFAULT 0 NOT NULL,
    last_synced_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    management text DEFAULT 'smart' NOT NULL CHECK (management = 'smart'),
    CONSTRAINT smart_collections_collection_type_check CHECK ((collection_type = ANY (ARRAY['movies'::text, 'tvshows'::text, 'mixed'::text])))
);

CREATE TABLE public.taxonomy_items (
    id bigint DEFAULT nextval('public.emby_public_media_id_seq'::regclass) NOT NULL,
    item_type text NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    date_modified timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT taxonomy_items_item_type_check CHECK ((item_type = 'Genre'::text))
);

CREATE TABLE public.user_collection_data (
    user_id uuid NOT NULL,
    collection_id bigint NOT NULL,
    is_favorite boolean DEFAULT false NOT NULL
);

CREATE TABLE public.user_images (
    id bigint NOT NULL,
    user_id uuid NOT NULL,
    image_type text NOT NULL,
    image_index integer DEFAULT 0 NOT NULL,
    path text NOT NULL,
    tag text NOT NULL,
    width integer,
    height integer,
    size bigint,
    format text,
    CONSTRAINT user_images_image_index_check CHECK ((image_index >= 0))
);

ALTER TABLE public.user_images ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.user_images_id_seq
    CACHE 1
);

CREATE TABLE public.user_item_data (
    user_id uuid NOT NULL,
    content_id bigint NOT NULL,
    playback_position_ticks bigint DEFAULT 0 NOT NULL,
    play_count integer DEFAULT 0 NOT NULL,
    is_favorite boolean DEFAULT false NOT NULL,
    played boolean DEFAULT false NOT NULL,
    last_played_date timestamp with time zone,
    rating real,
    hide_from_resume boolean DEFAULT false NOT NULL,
    playback_position_updated_at timestamp with time zone,
    resume_version_id bigint,
    CONSTRAINT resume_version_has_position CHECK (resume_version_id IS NULL OR (playback_position_ticks > 0 AND NOT played)),
    CONSTRAINT user_item_data_check CHECK (((play_count >= 0) AND (playback_position_ticks >= 0)))
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='500', autovacuum_analyze_scale_factor='0.005', autovacuum_analyze_threshold='500');

CREATE TABLE public.user_notifications (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    notifier_key text DEFAULT 'webhooks'::text NOT NULL,
    friendly_name text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    user_id uuid,
    user_ids uuid[] DEFAULT '{}'::uuid[] NOT NULL,
    device_ids text[] DEFAULT '{}'::text[] NOT NULL,
    library_ids bigint[] DEFAULT '{}'::bigint[] NOT NULL,
    event_ids text[] DEFAULT '{}'::text[] NOT NULL,
    is_self_notification boolean DEFAULT false NOT NULL,
    group_items boolean DEFAULT true NOT NULL,
    options jsonb DEFAULT '{}'::jsonb NOT NULL,
    custom_headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_user_notifications_self_owner CHECK (((NOT is_self_notification) OR (user_id IS NOT NULL))),
    CONSTRAINT user_notifications_check CHECK (((array_position(user_ids, NULL::uuid) IS NULL) AND (array_position(library_ids, NULL::bigint) IS NULL) AND (array_position(device_ids, NULL::text) IS NULL) AND (array_position(event_ids, NULL::text) IS NULL)))
);

CREATE TABLE public.user_person_data (
    user_id uuid NOT NULL,
    person_id bigint NOT NULL,
    is_favorite boolean DEFAULT false NOT NULL
);

CREATE TABLE public.user_scrobble_accounts (
    user_id uuid NOT NULL,
    provider text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    remote_username text,
    access_token text NOT NULL,
    refresh_token text NOT NULL,
    token_expires_at timestamp with time zone NOT NULL,
    scrobble_enabled boolean DEFAULT true NOT NULL,
    sync_manual_playstate boolean DEFAULT true NOT NULL,
    sync_favorites boolean DEFAULT false NOT NULL,
    sync_collection boolean DEFAULT false NOT NULL,
    import_watched_enabled boolean DEFAULT true NOT NULL,
    import_playback_progress boolean DEFAULT true NOT NULL,
    skip_unwatched_import boolean DEFAULT true NOT NULL,
    binding_version bigint NOT NULL,
    last_activities jsonb DEFAULT '{}'::jsonb NOT NULL,
    last_etags jsonb DEFAULT '{}'::jsonb NOT NULL,
    last_sync_at timestamp with time zone,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT user_scrobble_accounts_provider_check CHECK ((provider = ANY (ARRAY['trakt'::text, 'ducklog'::text])))
);

CREATE SEQUENCE public.user_scrobble_accounts_binding_version_seq
    CACHE 1;

ALTER SEQUENCE public.user_scrobble_accounts_binding_version_seq OWNED BY public.user_scrobble_accounts.binding_version;

CREATE TABLE public.user_series_track_selections (
    user_id uuid NOT NULL,
    series_entity_id bigint NOT NULL,
    series_type text DEFAULT 'Series' NOT NULL CHECK (series_type = 'Series'),
    track_type text NOT NULL,
    selection jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT user_series_track_selections_track_type_check CHECK ((track_type = ANY (ARRAY['audio'::text, 'subtitle'::text])))
);

CREATE TABLE public.user_track_selections (
    user_id uuid NOT NULL,
    version_id bigint NOT NULL,
    track_type text NOT NULL,
    selection jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT user_track_selections_track_type_check CHECK ((track_type = ANY (ARRAY['audio'::text, 'subtitle'::text])))
);

CREATE TABLE public.users (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name text NOT NULL,
    password_hash text NOT NULL,
    policy jsonb DEFAULT '{}'::jsonb NOT NULL,
    configuration jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_login_at timestamp with time zone,
    last_activity_at timestamp with time zone,
    source_server_id text,
    source_user_id text,
    is_disabled boolean GENERATED ALWAYS AS (COALESCE(policy->'IsDisabled' = 'true'::jsonb, false)) STORED NOT NULL,
    CONSTRAINT users_check CHECK (((source_server_id IS NULL) = (source_user_id IS NULL))),
    CONSTRAINT users_configuration_shape CHECK (
        jsonb_typeof(configuration) = 'object'
        AND jsonb_typeof(configuration->'TypedSettings') = 'object'
        AND jsonb_typeof(configuration->'DisplayPreferences') = 'object'
    ),
    CONSTRAINT users_policy_shape CHECK (
        jsonb_typeof(policy) = 'object'
        AND jsonb_typeof(policy->'IsAdministrator') = 'boolean'
        AND jsonb_typeof(policy->'IsDisabled') = 'boolean'
        AND jsonb_typeof(policy->'IsHidden') = 'boolean'
        AND jsonb_typeof(policy->'EnableAllDevices') = 'boolean'
        AND jsonb_typeof(policy->'EnableAllFolders') = 'boolean'
        AND jsonb_typeof(policy->'EnabledDevices') = 'array'
        AND NOT ((policy->'EnabledDevices') @? 'strict $[*] ? (@.type() != "string")')
    )
);

ALTER TABLE public.activity_log ALTER COLUMN id SET DEFAULT nextval('public.activity_log_id_seq'::regclass);

ALTER TABLE public.api_keys ALTER COLUMN id SET DEFAULT nextval('public.api_keys_id_seq'::regclass);

ALTER TABLE public.playback_activity ALTER COLUMN id SET DEFAULT nextval('public.playback_activity_id_seq'::regclass);

ALTER TABLE public.user_scrobble_accounts ALTER COLUMN binding_version SET DEFAULT nextval('public.user_scrobble_accounts_binding_version_seq'::regclass);

-- 主键和唯一约束
ALTER TABLE public.activity_log
    ADD CONSTRAINT activity_log_pkey PRIMARY KEY (id);

ALTER TABLE public.activity_log_user_ids
    ADD CONSTRAINT activity_log_user_ids_activity_user_id_key UNIQUE (activity_user_id);

ALTER TABLE public.activity_log_user_ids
    ADD CONSTRAINT activity_log_user_ids_pkey PRIMARY KEY (user_id);

ALTER TABLE public.api_keys
    ADD CONSTRAINT api_keys_pkey PRIMARY KEY (key);

ALTER TABLE public.collection_items
    ADD CONSTRAINT collection_items_pkey PRIMARY KEY (collection_id, content_id);

ALTER TABLE public.collections
    ADD CONSTRAINT collections_id_management_key UNIQUE (id, management);

ALTER TABLE public.collections
    ADD CONSTRAINT collections_pkey PRIMARY KEY (id);

ALTER TABLE public.content_identities
    ADD CONSTRAINT content_identities_id_type_key UNIQUE (id, type);

ALTER TABLE public.content_identities
    ADD CONSTRAINT content_identities_pkey PRIMARY KEY (id);

ALTER TABLE public.content_keys
    ADD CONSTRAINT content_keys_pkey PRIMARY KEY (data_key);

ALTER TABLE public.devices
    ADD CONSTRAINT devices_pkey PRIMARY KEY (id);

ALTER TABLE public.emby_import_job_libraries
    ADD CONSTRAINT emby_import_job_libraries_pkey PRIMARY KEY (job_id, source_library_id);

ALTER TABLE public.emby_import_jobs
    ADD CONSTRAINT emby_import_jobs_pkey PRIMARY KEY (id);

ALTER TABLE public.external_list_items
    ADD CONSTRAINT external_list_items_list_position_unique UNIQUE (list_id, "position");

ALTER TABLE public.external_list_items
    ADD CONSTRAINT external_list_items_pkey PRIMARY KEY (id);

ALTER TABLE public.external_list_pins
    ADD CONSTRAINT external_list_pins_list_id_position_key UNIQUE (list_id, "position") DEFERRABLE;

ALTER TABLE public.external_list_pins
    ADD CONSTRAINT external_list_pins_pkey PRIMARY KEY (list_id, entity_id);

ALTER TABLE public.external_list_sources
    ADD CONSTRAINT external_list_sources_pkey PRIMARY KEY (list_id, library_id);

ALTER TABLE public.external_lists
    ADD CONSTRAINT external_lists_pkey PRIMARY KEY (id);

ALTER TABLE public.images
    ADD CONSTRAINT images_pkey PRIMARY KEY (id);

ALTER TABLE public.libraries
    ADD CONSTRAINT libraries_id_kind_key UNIQUE (id, kind);

ALTER TABLE public.libraries
    ADD CONSTRAINT libraries_pkey PRIMARY KEY (id);

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_guid_key UNIQUE (guid);

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_id_library_id_type_key UNIQUE (id, library_id, type);

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_id_library_unique UNIQUE (id, library_id);

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_id_type_key UNIQUE (id, type);

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_pkey PRIMARY KEY (id);

ALTER TABLE public.media_entity_provider_ids
    ADD CONSTRAINT media_entity_provider_ids_identity_unique UNIQUE (library_id, media_type, provider, external_id);

ALTER TABLE public.media_entity_provider_ids
    ADD CONSTRAINT media_entity_provider_ids_pkey PRIMARY KEY (entity_id, provider);

ALTER TABLE public.media_presentations
    ADD CONSTRAINT media_presentations_id_entity_library_unique UNIQUE (id, entity_id, library_id);

ALTER TABLE public.media_presentations
    ADD CONSTRAINT media_presentations_pkey PRIMARY KEY (id);

ALTER TABLE public.media_versions
    ADD CONSTRAINT media_versions_entity_id_id_key UNIQUE (entity_id, id);

ALTER TABLE public.media_versions
    ADD CONSTRAINT media_versions_pkey PRIMARY KEY (id);

ALTER TABLE public.metadata_scrape_queue
    ADD CONSTRAINT metadata_scrape_queue_pkey PRIMARY KEY (version_id);

ALTER TABLE public.people
    ADD CONSTRAINT people_identity_key_key UNIQUE (identity_key);

ALTER TABLE public.people
    ADD CONSTRAINT people_pkey PRIMARY KEY (id);

ALTER TABLE public.person_credits
    ADD CONSTRAINT person_credits_pkey PRIMARY KEY (entity_id, ordinal);

ALTER TABLE public.person_provider_ids
    ADD CONSTRAINT person_provider_ids_person_id_provider_key UNIQUE (person_id, provider);

ALTER TABLE public.person_provider_ids
    ADD CONSTRAINT person_provider_ids_pkey PRIMARY KEY (provider, external_id);

ALTER TABLE public.playback_activity
    ADD CONSTRAINT playback_activity_pkey PRIMARY KEY (id);

ALTER TABLE public.playback_reporting_ignored_users
    ADD CONSTRAINT playback_reporting_ignored_users_pkey PRIMARY KEY (user_id_raw);

ALTER TABLE public.playlist_items
    ADD CONSTRAINT playlist_items_pkey PRIMARY KEY (playlist_id, entry_id);

ALTER TABLE public.playlists
    ADD CONSTRAINT playlists_pkey PRIMARY KEY (id);

ALTER TABLE public.remote_episode_catalog
    ADD CONSTRAINT remote_episode_catalog_pkey PRIMARY KEY (series_entity_id, season_number, episode_number);

ALTER TABLE public.scheduled_tasks
    ADD CONSTRAINT scheduled_tasks_pkey PRIMARY KEY (id);

ALTER TABLE public.scrobble_excluded_libraries
    ADD CONSTRAINT scrobble_excluded_libraries_pkey PRIMARY KEY (user_id, provider, library_id);

ALTER TABLE public.server_settings
    ADD CONSTRAINT server_settings_pkey PRIMARY KEY (key);

ALTER TABLE public.session_access_tokens
    ADD CONSTRAINT session_access_tokens_pkey PRIMARY KEY (token);

ALTER TABLE public.sessions
    ADD CONSTRAINT sessions_pkey PRIMARY KEY (id);

ALTER TABLE public.smart_collections
    ADD CONSTRAINT smart_collections_pkey PRIMARY KEY (collection_id);

ALTER TABLE public.taxonomy_items
    ADD CONSTRAINT taxonomy_items_pkey PRIMARY KEY (id);

ALTER TABLE public.user_collection_data
    ADD CONSTRAINT user_collection_data_pkey PRIMARY KEY (user_id, collection_id);

ALTER TABLE public.user_images
    ADD CONSTRAINT user_images_pkey PRIMARY KEY (id);

ALTER TABLE public.user_images
    ADD CONSTRAINT user_images_user_type_index_unique UNIQUE (user_id, image_type, image_index);

ALTER TABLE public.user_item_data
    ADD CONSTRAINT user_item_data_pkey PRIMARY KEY (user_id, content_id);

ALTER TABLE public.user_notifications
    ADD CONSTRAINT user_notifications_pkey PRIMARY KEY (id);

ALTER TABLE public.user_person_data
    ADD CONSTRAINT user_person_data_pkey PRIMARY KEY (user_id, person_id);

ALTER TABLE public.user_scrobble_accounts
    ADD CONSTRAINT user_scrobble_accounts_pkey PRIMARY KEY (user_id, provider);

ALTER TABLE public.user_series_track_selections
    ADD CONSTRAINT user_series_track_selections_pkey PRIMARY KEY (user_id, series_entity_id, track_type);

ALTER TABLE public.user_track_selections
    ADD CONSTRAINT user_track_selections_pkey PRIMARY KEY (user_id, version_id, track_type);

ALTER TABLE public.users
    ADD CONSTRAINT users_name_key UNIQUE (name);

ALTER TABLE public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);

-- 访问路径
CREATE INDEX collections_chinese_search_bigram_idx ON public.collections USING gin (public.linlang_search_bigrams(search_text)) WHERE (search_text <> ''::text);

CREATE UNIQUE INDEX collections_source_identity_unique ON public.collections USING btree (source_server_id, source_item_id) WHERE ((source_server_id IS NOT NULL) AND (source_item_id IS NOT NULL));

CREATE INDEX collections_tmdb_id_idx ON public.collections USING btree (((provider_ids ->> 'Tmdb'::text))) WHERE ((provider_ids ->> 'Tmdb'::text) IS NOT NULL);

CREATE INDEX content_keys_content_idx ON public.content_keys USING btree (content_id);

CREATE INDEX credits_by_name ON public.person_credits USING btree (lower(credited_name), entity_id);

CREATE INDEX credits_by_person ON public.person_credits USING btree (person_id, person_type, entity_id);

CREATE UNIQUE INDEX devices_internal_id_unique ON public.devices USING btree (internal_id);

CREATE INDEX emby_import_jobs_created_at_idx ON public.emby_import_jobs USING btree (created_at DESC);

CREATE INDEX exclusions_library_idx ON public.scrobble_excluded_libraries USING btree (library_id);

CREATE UNIQUE INDEX external_lists_library_one_owner ON public.external_lists USING btree (target_library_id) WHERE (target_library_id IS NOT NULL);

CREATE INDEX idx_activity_log_date_id ON public.activity_log USING btree (date DESC, id DESC);

CREATE INDEX idx_activity_log_item_id ON public.activity_log USING btree (item_id) WHERE (item_id IS NOT NULL);

CREATE INDEX idx_activity_log_legacy_user_id ON public.activity_log USING btree (activity_user_id) WHERE (activity_user_id IS NOT NULL);

CREATE INDEX idx_activity_log_type ON public.activity_log USING btree (type);

CREATE INDEX idx_activity_log_user ON public.activity_log USING btree (user_id) WHERE (user_id IS NOT NULL);

CREATE UNIQUE INDEX idx_api_keys_id ON public.api_keys USING btree (id);

CREATE INDEX idx_collection_items_collection_sort ON public.collection_items USING btree (collection_id, sort_order, added_at, content_id);

CREATE INDEX idx_collection_items_content ON public.collection_items USING btree (content_id);

CREATE INDEX idx_collections_user ON public.collections USING btree (user_id);

CREATE INDEX idx_external_list_items_imdb ON public.external_list_items USING btree (imdb_id) WHERE (imdb_id IS NOT NULL);

CREATE INDEX idx_external_list_items_tmdb ON public.external_list_items USING btree (tmdb_id) WHERE (tmdb_id IS NOT NULL);

CREATE UNIQUE INDEX idx_external_lists_target_collection_unique ON public.external_lists USING btree (target_collection_id) WHERE (target_collection_id IS NOT NULL);

CREATE INDEX idx_playback_activity_started_at ON public.playback_activity USING btree (started_at DESC, id DESC);

CREATE INDEX idx_playback_activity_type_started ON public.playback_activity USING btree (item_type, started_at DESC);

CREATE INDEX idx_playback_activity_user_id ON public.playback_activity USING btree (user_id) WHERE (user_id IS NOT NULL);

CREATE INDEX idx_playback_activity_user_raw_started ON public.playback_activity USING btree (user_id_raw, started_at DESC);

CREATE INDEX idx_playlist_items_content ON public.playlist_items USING btree (content_id);

CREATE INDEX idx_playlist_items_playlist_sort ON public.playlist_items USING btree (playlist_id, sort_order, entry_id);

CREATE INDEX idx_playlists_user ON public.playlists USING btree (user_id);

CREATE INDEX idx_scheduled_tasks_due ON public.scheduled_tasks USING btree (next_run_at) WHERE ((state = 'Idle'::text) AND (next_run_at IS NOT NULL));

CREATE INDEX idx_sessions_active ON public.sessions USING btree (last_activity_date DESC) WHERE (is_active = true);

CREATE INDEX idx_sessions_active_user_device_activity ON public.sessions USING btree (user_id, device_id, last_activity_date DESC) WHERE (is_active = true);

CREATE INDEX idx_sessions_api_key ON public.sessions (api_key_id) WHERE api_key_id IS NOT NULL;

CREATE INDEX idx_sessions_device ON public.sessions USING btree (device_id);

CREATE INDEX idx_sessions_user ON public.sessions USING btree (user_id);

CREATE INDEX idx_smart_collections_created_at ON public.smart_collections USING btree (created_at, collection_id);

CREATE UNIQUE INDEX idx_taxonomy_items_kind_name ON public.taxonomy_items USING btree (item_type, lower(name));

CREATE INDEX idx_user_item_data_content ON public.user_item_data USING btree (content_id);

CREATE INDEX idx_user_item_data_favorite ON public.user_item_data USING btree (user_id, content_id) WHERE (is_favorite = true);

CREATE INDEX idx_user_item_data_last_played ON public.user_item_data USING btree (user_id, last_played_date DESC) WHERE (last_played_date IS NOT NULL);

CREATE INDEX idx_user_item_data_played ON public.user_item_data USING btree (user_id, content_id) WHERE (played = true);

CREATE INDEX idx_user_item_data_resume_version ON public.user_item_data (resume_version_id) WHERE resume_version_id IS NOT NULL;

CREATE INDEX idx_user_item_data_resume_page ON public.user_item_data USING btree (user_id, last_played_date DESC, content_id) WHERE ((playback_position_ticks > 0) AND (played = false) AND (hide_from_resume = false) AND (last_played_date IS NOT NULL));

CREATE INDEX idx_user_notifications_notifier_enabled ON public.user_notifications USING btree (notifier_key, enabled);

CREATE INDEX idx_user_scrobble_accounts_provider_enabled ON public.user_scrobble_accounts USING btree (provider, enabled);

CREATE INDEX idx_user_track_selections_user_type ON public.user_track_selections USING btree (user_id, track_type);

CREATE UNIQUE INDEX idx_users_name_lower_unique ON public.users USING btree (lower(name));

CREATE UNIQUE INDEX images_collection_slot ON public.images USING btree (collection_id, image_type, image_index) WHERE (collection_id IS NOT NULL);

CREATE UNIQUE INDEX images_entity_slot ON public.images USING btree (entity_id, image_type, image_index) WHERE (entity_id IS NOT NULL);

CREATE UNIQUE INDEX images_genre_slot ON public.images USING btree (genre_id, image_type, image_index) WHERE (genre_id IS NOT NULL);

CREATE UNIQUE INDEX images_library_slot ON public.images USING btree (library_id, image_type, image_index) WHERE (library_id IS NOT NULL);

CREATE INDEX images_path_idx ON public.images USING btree (path);

CREATE INDEX list_sources_library_idx ON public.external_list_sources USING btree (library_id);

-- The owner FK already validates primary_version_id. Look up only TV folders.
CREATE INDEX media_entities_tv_folder_idx ON public.media_entities (primary_version_id)
    WHERE type IN ('Series', 'Season') AND primary_version_id IS NOT NULL;

-- tv_direction prevents movies and shows from having a TV parent.
CREATE INDEX media_entities_root_idx ON public.media_entities (library_id, type)
    INCLUDE (browse_parent_id) WHERE tv_parent_id IS NULL AND primary_version_id IS NOT NULL;

CREATE INDEX media_entities_browse_idx ON public.media_entities USING btree (browse_parent_id) WHERE (browse_parent_id IS NOT NULL);

CREATE INDEX media_entities_catalog_chinese_search_bigram_idx ON public.media_entities USING gin (public.linlang_search_bigrams(search_text)) WHERE ((type = ANY (ARRAY['Movie'::text, 'Series'::text])) AND (primary_version_id IS NOT NULL) AND (search_text <> ''::text));

CREATE INDEX media_entities_catalog_cjk_unigram_idx ON public.media_entities USING gin (public.linlang_search_cjk_unigrams(search_text)) WHERE ((type = ANY (ARRAY['Movie'::text, 'Series'::text])) AND (primary_version_id IS NOT NULL) AND (search_text <> ''::text));

CREATE INDEX media_entities_catalog_created_idx ON public.media_entities USING btree (date_created DESC, id DESC) INCLUDE (primary_version_id, library_id) WHERE ((type = ANY (ARRAY['Movie'::text, 'Series'::text])) AND (primary_version_id IS NOT NULL));

CREATE INDEX media_entities_catalog_type_created_idx ON public.media_entities USING btree (type, date_created DESC, id DESC) INCLUDE (primary_version_id, library_id) WHERE ((type = ANY (ARRAY['Movie'::text, 'Series'::text])) AND (primary_version_id IS NOT NULL));

CREATE INDEX media_entities_catalog_type_sort_name_idx ON public.media_entities USING btree (type, sort_name, id) INCLUDE (primary_version_id, library_id) WHERE ((type = ANY (ARRAY['Movie'::text, 'Series'::text])) AND (primary_version_id IS NOT NULL));

CREATE INDEX media_entities_chinese_search_bigram_idx ON public.media_entities USING gin (public.linlang_search_bigrams(search_text)) WHERE (search_text <> ''::text);

CREATE INDEX media_entities_content_idx ON public.media_entities USING btree (content_id, library_id);

CREATE INDEX media_entities_emby_import_idx ON public.media_entities USING btree ((((extra_data -> 'LinlangEmbyImport'::text) ->> 'ServerId'::text)), (((extra_data -> 'LinlangEmbyImport'::text) ->> 'ItemId'::text))) WHERE ((primary_version_id IS NOT NULL) AND (((extra_data -> 'LinlangEmbyImport'::text) ->> 'ServerId'::text) IS NOT NULL));

CREATE INDEX media_entities_genres_idx ON public.media_entities USING gin (genres) WHERE ((type = ANY (ARRAY['Movie'::text, 'Series'::text])) AND (jsonb_typeof(genres) = 'array'::text) AND (genres <> '[]'::jsonb));

CREATE INDEX media_entities_library_episode_order_idx ON public.media_entities USING btree (library_id, observed_season_number, index_number, sort_name, id) WHERE (type = 'Episode'::text);

CREATE INDEX media_entities_library_type_created_idx ON public.media_entities USING btree (library_id, type, date_created DESC, id DESC) INCLUDE (primary_version_id) WHERE (primary_version_id IS NOT NULL);

CREATE INDEX media_entities_library_type_premiere_idx ON public.media_entities USING btree (library_id, type, premiere_date DESC NULLS LAST, id DESC) INCLUDE (primary_version_id) WHERE (primary_version_id IS NOT NULL);

CREATE INDEX media_entities_library_type_sort_name_idx ON public.media_entities USING btree (library_id, type, sort_name, id) INCLUDE (primary_version_id) WHERE (primary_version_id IS NOT NULL);

CREATE INDEX media_entities_normalized_tags_idx ON public.media_entities USING gin (public.linlang_normalized_text_array(tags)) WHERE ((jsonb_typeof(tags) = 'array'::text) AND (tags <> '[]'::jsonb));

CREATE INDEX media_entities_pinyin_sort_idx ON public.media_entities USING btree (library_id, type, COALESCE(NULLIF(pinyin_sort_name, ''::text), lower(COALESCE(NULLIF(btrim(sort_name), ''::text), name)))) WHERE (primary_version_id IS NOT NULL);

CREATE INDEX media_entities_recent_episodes_idx ON public.media_entities USING btree (library_id, date_created DESC, primary_version_id DESC) WHERE ((type = 'Episode'::text) AND (primary_version_id IS NOT NULL));

CREATE INDEX media_entities_scrape_issues_idx ON public.media_entities USING btree (library_id, type, sort_name) WHERE (scrape_status = ANY (ARRAY['no_match'::text, 'failed'::text]));

CREATE INDEX media_entities_tmdb_collection_idx ON public.media_entities USING btree (library_id, tmdb_collection_id) WHERE ((type = 'Movie'::text) AND (tmdb_collection_id IS NOT NULL));

CREATE INDEX media_entities_tv_idx ON public.media_entities USING btree (tv_parent_id, index_number, id) WHERE (tv_parent_id IS NOT NULL);

CREATE INDEX media_entity_provider_ids_lookup_idx ON public.media_entity_provider_ids (provider, external_id, entity_id);

CREATE INDEX media_presentations_library_entity_idx ON public.media_presentations USING btree (library_id, entity_id);

CREATE INDEX media_presentations_library_source_group_idx ON public.media_presentations USING btree (library_id, source_group) WHERE (source_group IS NOT NULL);

CREATE INDEX media_versions_intro_idx ON public.media_versions USING btree (entity_id, id) WHERE (intro_end_ticks IS NOT NULL);

CREATE INDEX media_versions_library_id_idx ON public.media_versions USING btree (library_id, id);

CREATE UNIQUE INDEX media_versions_library_path_unique ON public.media_versions USING btree (library_id, path) WHERE (path IS NOT NULL);

CREATE INDEX media_versions_path_idx ON public.media_versions USING btree (path) WHERE (path IS NOT NULL);

CREATE INDEX media_versions_presentation_idx ON public.media_versions USING btree (presentation_id);

CREATE INDEX media_versions_subtitles_idx ON public.media_versions USING btree (entity_id, id) WHERE has_subtitles;

CREATE UNIQUE INDEX media_versions_synthetic_entity_unique ON public.media_versions USING btree (entity_id) WHERE is_synthetic;

CREATE INDEX metadata_scrape_queue_due_idx ON public.metadata_scrape_queue USING btree (next_retry_at, version_id);

CREATE INDEX people_ascii_sort_name_idx ON public.people USING btree (translate(name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'::text, 'abcdefghijklmnopqrstuvwxyz'::text) COLLATE "C", identity_key);

CREATE INDEX people_chinese_search_bigram_idx ON public.people USING gin (public.linlang_search_bigrams(search_text)) WHERE (search_text <> ''::text);

CREATE INDEX people_identity_name_cover_idx ON public.people USING btree (identity_key) INCLUDE (name) WHERE (btrim(name) <> ''::text);

CREATE INDEX people_image_path_idx ON public.people USING btree (image_path) WHERE ((image_path IS NOT NULL) AND (image_path <> ''::text));

CREATE INDEX people_name_ci_idx ON public.people USING btree (lower(name), identity_key);

CREATE INDEX pins_entity_idx ON public.external_list_pins USING btree (entity_id);

CREATE UNIQUE INDEX playback_activity_source_import_key_unique ON public.playback_activity USING btree (source_import_key) WHERE (source_import_key IS NOT NULL);

CREATE UNIQUE INDEX playlists_source_identity_unique ON public.playlists USING btree (user_id, source_server_id, source_item_id) WHERE ((source_server_id IS NOT NULL) AND (source_item_id IS NOT NULL));

CREATE INDEX remote_episode_catalog_series_premiere_idx ON public.remote_episode_catalog USING btree (series_entity_id, premiere_date, season_number, episode_number);

CREATE INDEX session_access_tokens_session_id_idx ON public.session_access_tokens USING btree (session_id);

CREATE INDEX track_series_idx ON public.user_series_track_selections USING btree (series_entity_id);

CREATE INDEX track_version_idx ON public.user_track_selections USING btree (version_id);

CREATE INDEX user_collection_collection_idx ON public.user_collection_data USING btree (collection_id);

CREATE INDEX user_collection_data_favorite_idx ON public.user_collection_data USING btree (user_id, collection_id) WHERE (is_favorite = true);

CREATE INDEX user_images_path_idx ON public.user_images USING btree (path);

CREATE INDEX user_person_data_favorite_idx ON public.user_person_data USING btree (user_id, person_id) WHERE (is_favorite = true);

CREATE INDEX user_person_person_idx ON public.user_person_data USING btree (person_id);

CREATE UNIQUE INDEX users_source_identity_unique ON public.users USING btree (source_server_id, source_user_id) WHERE ((source_server_id IS NOT NULL) AND (source_user_id IS NOT NULL));

CREATE STATISTICS public.media_entities_library_type_stats ON library_id, type FROM public.media_entities;

-- 触发器
CREATE TRIGGER media_versions_set_runtime
    BEFORE INSERT OR UPDATE OF media_sources, run_time_ticks ON public.media_versions
    FOR EACH ROW EXECUTE FUNCTION public.set_version_runtime();

-- A BEFORE trigger may supply the duration on a source-only write. Only a
-- change in eligibility or ownership needs to run the existing election.
CREATE TRIGGER "00_media_versions_sync_primary_version_trigger"
    AFTER INSERT OR DELETE ON public.media_versions
    FOR EACH ROW EXECUTE FUNCTION public.sync_media_entity_primary_version();
CREATE TRIGGER "00_media_versions_reselect_primary_version"
    AFTER UPDATE ON public.media_versions
    FOR EACH ROW WHEN (OLD.entity_id <> NEW.entity_id OR OLD.id <> NEW.id
                     OR (OLD.run_time_ticks IS NULL) <> (NEW.run_time_ticks IS NULL))
    EXECUTE FUNCTION public.sync_media_entity_primary_version();

CREATE TRIGGER collections_default_search_text_trigger BEFORE INSERT ON public.collections FOR EACH ROW EXECUTE FUNCTION public.default_collection_search_text();

CREATE TRIGGER media_entities_default_search_text_trigger BEFORE INSERT ON public.media_entities FOR EACH ROW EXECUTE FUNCTION public.default_media_entity_search_text();

CREATE TRIGGER people_default_search_text_trigger BEFORE INSERT ON public.people FOR EACH ROW EXECUTE FUNCTION public.default_person_search_text();

CREATE CONSTRAINT TRIGGER representative_required AFTER INSERT OR UPDATE OF primary_version_id ON public.media_entities DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN ((new.primary_version_id IS NULL)) EXECUTE FUNCTION public.check_representative();

-- 外键与删除语义
ALTER TABLE public.activity_log
    ADD CONSTRAINT activity_log_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE SET NULL;

ALTER TABLE public.api_keys
    ADD CONSTRAINT api_keys_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.collection_items
    ADD CONSTRAINT collection_items_collection_id_fkey FOREIGN KEY (collection_id) REFERENCES public.collections(id) ON DELETE CASCADE;

ALTER TABLE public.collection_items
    ADD CONSTRAINT collection_items_content_id_fkey FOREIGN KEY (content_id) REFERENCES public.content_identities(id) ON DELETE RESTRICT;

ALTER TABLE public.collections
    ADD CONSTRAINT collections_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.content_keys
    ADD CONSTRAINT content_keys_content_id_fkey FOREIGN KEY (content_id) REFERENCES public.content_identities(id) ON DELETE RESTRICT;

ALTER TABLE public.devices
    ADD CONSTRAINT devices_last_user_id_fkey FOREIGN KEY (last_user_id) REFERENCES public.users(id) ON DELETE SET NULL;

ALTER TABLE public.emby_import_job_libraries
    ADD CONSTRAINT emby_import_job_libraries_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.emby_import_jobs(id) ON DELETE CASCADE;

ALTER TABLE public.external_list_items
    ADD CONSTRAINT external_list_items_list_id_fkey FOREIGN KEY (list_id) REFERENCES public.external_lists(id) ON DELETE CASCADE;

ALTER TABLE public.external_list_pins
    ADD CONSTRAINT external_list_pins_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.media_entities(id) ON DELETE CASCADE;

ALTER TABLE public.external_list_pins
    ADD CONSTRAINT external_list_pins_list_id_fkey FOREIGN KEY (list_id) REFERENCES public.external_lists(id) ON DELETE CASCADE;

ALTER TABLE public.external_list_sources
    ADD CONSTRAINT external_list_sources_library_id_fkey FOREIGN KEY (library_id) REFERENCES public.libraries(id) ON DELETE RESTRICT;

ALTER TABLE public.external_list_sources
    ADD CONSTRAINT external_list_sources_list_id_fkey FOREIGN KEY (list_id) REFERENCES public.external_lists(id) ON DELETE CASCADE;

ALTER TABLE public.external_lists
    ADD CONSTRAINT external_lists_target_collection_id_management_fkey FOREIGN KEY (target_collection_id, management) REFERENCES public.collections(id, management) ON DELETE SET NULL (target_collection_id);

ALTER TABLE public.external_lists
    ADD CONSTRAINT external_lists_target_library_id_management_fkey FOREIGN KEY (target_library_id, management) REFERENCES public.libraries(id, kind) ON DELETE SET NULL (target_library_id);

ALTER TABLE public.images
    ADD CONSTRAINT images_collection_id_fkey FOREIGN KEY (collection_id) REFERENCES public.collections(id) ON DELETE CASCADE;

ALTER TABLE public.images
    ADD CONSTRAINT images_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.media_entities(id) ON DELETE CASCADE;

ALTER TABLE public.images
    ADD CONSTRAINT images_genre_id_fkey FOREIGN KEY (genre_id) REFERENCES public.taxonomy_items(id) ON DELETE CASCADE;

ALTER TABLE public.images
    ADD CONSTRAINT images_library_id_fkey FOREIGN KEY (library_id) REFERENCES public.libraries(id) ON DELETE CASCADE;

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_browse_parent_id_library_id_fkey FOREIGN KEY (browse_parent_id, library_id) REFERENCES public.media_entities(id, library_id) ON DELETE SET NULL (browse_parent_id);

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_content_id_type_fkey FOREIGN KEY (content_id, type) REFERENCES public.content_identities(id, type) ON DELETE RESTRICT;

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_library_id_library_kind_fkey FOREIGN KEY (library_id, library_kind) REFERENCES public.libraries(id, kind) ON DELETE CASCADE;

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_primary_version_owner_fkey FOREIGN KEY (id, primary_version_id) REFERENCES public.media_versions(entity_id, id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE public.media_entities
    ADD CONSTRAINT media_entities_tv_parent_id_library_id_tv_parent_type_fkey FOREIGN KEY (tv_parent_id, library_id, tv_parent_type) REFERENCES public.media_entities(id, library_id, type) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE public.media_entity_provider_ids
    ADD CONSTRAINT media_entity_provider_ids_entity_id_library_id_media_type_fkey FOREIGN KEY (entity_id, library_id, media_type) REFERENCES public.media_entities(id, library_id, type) ON DELETE CASCADE;

ALTER TABLE public.media_presentations
    ADD CONSTRAINT media_presentations_entity_library_fkey FOREIGN KEY (entity_id, library_id) REFERENCES public.media_entities(id, library_id) ON DELETE CASCADE;

ALTER TABLE public.media_versions
    ADD CONSTRAINT media_versions_entity_library_fkey FOREIGN KEY (entity_id, library_id) REFERENCES public.media_entities(id, library_id) ON DELETE CASCADE;

ALTER TABLE public.media_versions
    ADD CONSTRAINT media_versions_presentation_entity_library_fkey FOREIGN KEY (presentation_id, entity_id, library_id) REFERENCES public.media_presentations(id, entity_id, library_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE public.metadata_scrape_queue
    ADD CONSTRAINT metadata_scrape_queue_item_id_fkey FOREIGN KEY (version_id) REFERENCES public.media_versions(id) ON DELETE CASCADE;

ALTER TABLE public.person_credits
    ADD CONSTRAINT person_credits_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.media_entities(id) ON DELETE CASCADE;

ALTER TABLE public.person_credits
    ADD CONSTRAINT person_credits_person_id_fkey FOREIGN KEY (person_id) REFERENCES public.people(id) ON DELETE RESTRICT;

ALTER TABLE public.person_provider_ids
    ADD CONSTRAINT person_provider_ids_person_id_fkey FOREIGN KEY (person_id) REFERENCES public.people(id) ON DELETE CASCADE;

ALTER TABLE public.playback_activity
    ADD CONSTRAINT playback_activity_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE SET NULL;

ALTER TABLE public.playlist_items
    ADD CONSTRAINT playlist_items_content_id_fkey FOREIGN KEY (content_id) REFERENCES public.content_identities(id) ON DELETE RESTRICT;

ALTER TABLE public.playlist_items
    ADD CONSTRAINT playlist_items_playlist_id_fkey FOREIGN KEY (playlist_id) REFERENCES public.playlists(id) ON DELETE CASCADE;

ALTER TABLE public.playlists
    ADD CONSTRAINT playlists_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.remote_episode_catalog
    ADD CONSTRAINT remote_episode_catalog_series_entity_id_series_type_fkey FOREIGN KEY (series_entity_id, series_type) REFERENCES public.media_entities(id, type) ON DELETE CASCADE;

ALTER TABLE public.scrobble_excluded_libraries
    ADD CONSTRAINT scrobble_excluded_libraries_library_id_fkey FOREIGN KEY (library_id) REFERENCES public.libraries(id) ON DELETE CASCADE;

ALTER TABLE public.scrobble_excluded_libraries
    ADD CONSTRAINT scrobble_excluded_libraries_user_id_provider_fkey FOREIGN KEY (user_id, provider) REFERENCES public.user_scrobble_accounts(user_id, provider) ON DELETE CASCADE;

ALTER TABLE public.session_access_tokens
    ADD CONSTRAINT session_access_tokens_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.sessions(id) ON DELETE CASCADE;

ALTER TABLE public.sessions
    ADD CONSTRAINT sessions_api_key_id_fkey FOREIGN KEY (api_key_id) REFERENCES public.api_keys(id) ON DELETE CASCADE;

ALTER TABLE public.sessions
    ADD CONSTRAINT sessions_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.smart_collections
    ADD CONSTRAINT smart_collections_collection_id_management_fkey FOREIGN KEY (collection_id, management) REFERENCES public.collections(id, management) ON DELETE CASCADE;

ALTER TABLE public.user_collection_data
    ADD CONSTRAINT user_collection_data_collection_id_fkey FOREIGN KEY (collection_id) REFERENCES public.collections(id) ON DELETE CASCADE;

ALTER TABLE public.user_collection_data
    ADD CONSTRAINT user_collection_data_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_images
    ADD CONSTRAINT user_images_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_item_data
    ADD CONSTRAINT user_item_data_content_id_fkey FOREIGN KEY (content_id) REFERENCES public.content_identities(id) ON DELETE RESTRICT;

ALTER TABLE public.user_item_data
    ADD CONSTRAINT user_item_data_resume_version_id_fkey FOREIGN KEY (resume_version_id) REFERENCES public.media_versions(id) ON DELETE SET NULL;

ALTER TABLE public.user_item_data
    ADD CONSTRAINT user_item_data_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_notifications
    ADD CONSTRAINT user_notifications_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_person_data
    ADD CONSTRAINT user_person_data_person_id_fkey FOREIGN KEY (person_id) REFERENCES public.people(id) ON DELETE CASCADE;

ALTER TABLE public.user_person_data
    ADD CONSTRAINT user_person_data_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_scrobble_accounts
    ADD CONSTRAINT user_scrobble_accounts_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_series_track_selections
    ADD CONSTRAINT user_series_track_selections_series_entity_id_series_type_fkey FOREIGN KEY (series_entity_id, series_type) REFERENCES public.media_entities(id, type) ON DELETE CASCADE;

ALTER TABLE public.user_series_track_selections
    ADD CONSTRAINT user_series_track_selections_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_track_selections
    ADD CONSTRAINT user_track_selections_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE public.user_track_selections
    ADD CONSTRAINT user_track_selections_version_id_fkey FOREIGN KEY (version_id) REFERENCES public.media_versions(id) ON DELETE CASCADE;

-- Read-only protocol projections. Aggregates are correlated by item/person ID
-- so a narrow listing can fetch its page before decoding credits and artwork.
CREATE FUNCTION public.emby_provider_name(provider text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN CASE provider
        WHEN 'tmdbseries' THEN 'TmdbSeries'
        WHEN 'tmdbcollection' THEN 'TmdbCollection'
        WHEN 'tmdbseason' THEN 'TmdbSeason'
        WHEN 'tvdbseries' THEN 'TvdbSeries'
        WHEN 'musicbrainzartist' THEN 'MusicBrainzArtist'
        ELSE initcap(provider)
    END;

CREATE VIEW public.person_profiles AS
SELECT p.*,
    COALESCE((SELECT jsonb_object_agg(public.emby_provider_name(b.provider), b.external_id)
                FROM public.person_provider_ids b WHERE b.person_id = p.id), '{}'::jsonb) AS provider_ids
FROM public.people p;

-- The view already joins both TV parents for their IDs. Read their current
-- names from the same snapshot. Only unlinked files need imported labels.
CREATE VIEW public.catalog_entries AS
SELECT e.*,
    series.id AS series_entity_id,
    season.id AS season_entity_id,
    series.primary_version_id AS series_id,
    season.primary_version_id AS season_id,
    COALESCE(browse.primary_version_id, season.primary_version_id, series.primary_version_id) AS parent_id,
    COALESCE(season.index_number, e.observed_season_number) AS parent_index_number,
    COALESCE((SELECT jsonb_object_agg(public.emby_provider_name(b.provider), b.external_id)
                FROM public.media_entity_provider_ids b WHERE b.entity_id = e.id), '{}'::jsonb) AS provider_ids,
    COALESCE((SELECT jsonb_object_agg(i.image_type, i.tag)
                FROM public.images i WHERE i.entity_id = e.id
                  AND i.image_type <> 'Backdrop' AND i.image_index = 0), '{}'::jsonb) AS image_tags,
    COALESCE((SELECT jsonb_agg(i.tag ORDER BY i.image_index)
                FROM public.images i WHERE i.entity_id = e.id AND i.image_type = 'Backdrop'), '[]'::jsonb) AS backdrop_image_tags,
    COALESCE((SELECT jsonb_agg(c.extra_data || jsonb_strip_nulls(jsonb_build_object(
                      'Id', p.identity_key, 'PublicId', p.id::text, 'Name', c.credited_name,
                      'Type', c.person_type, 'Role', NULLIF(c.role, ''), 'SortOrder', c.sort_order,
                      'PrimaryImageTag', p.primary_image_tag, 'ImageUrl', p.image_url, 'ProviderIds', p.provider_ids)) ORDER BY c.ordinal)
                FROM public.person_credits c JOIN public.person_profiles p ON p.id = c.person_id
               WHERE c.entity_id = e.id), '[]'::jsonb) AS people,
    CASE WHEN e.type IN ('Episode', 'Season') THEN
        COALESCE(series.name, NULLIF(e.extra_data->>'SeriesName', '')) END AS series_name,
    CASE WHEN e.type = 'Episode' THEN
        COALESCE(season.name, NULLIF(e.extra_data->>'SeasonName', '')) END AS season_name
FROM public.media_entities e
LEFT JOIN public.media_entities season ON season.id = e.tv_parent_id AND e.tv_parent_type = 'Season'
LEFT JOIN public.media_entities series ON series.id = CASE e.tv_parent_type
    WHEN 'Season' THEN season.tv_parent_id WHEN 'Series' THEN e.tv_parent_id END
LEFT JOIN public.media_entities browse ON browse.id = e.browse_parent_id;

-- Map the public primary version of a show or season to the indexed parents
-- of its children. Episodes may belong directly to the show or to a season.
CREATE VIEW public.tv_folder_scope AS
SELECT folder.primary_version_id AS folder_id, folder.type AS folder_type,
       folder.library_id, folder.content_id, parent.id AS parent_entity_id
FROM public.media_entities folder
CROSS JOIN LATERAL (
    SELECT folder.id
    UNION ALL
    SELECT season.id FROM public.media_entities season
    WHERE folder.type = 'Series' AND season.tv_parent_id = folder.id AND season.type = 'Season'
) parent
WHERE folder.type IN ('Series', 'Season') AND folder.primary_version_id IS NOT NULL;
