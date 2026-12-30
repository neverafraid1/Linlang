-- Schema hardening, multi-episode range support, canonical provider names,
-- public ID lower bounds, JSONB Fail-Closed guards, and library deletion index.

-- 0. Locale-independent Unicode White_Space trimmer matching Rust
-- char::is_whitespace() (exact 25 Unicode White_Space code points).
CREATE OR REPLACE FUNCTION public.linlang_trim_ws(value text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT btrim(
        value,
        U&' \0009\000A\000B\000C\000D\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'
    )
$$;

-- 1. Normalize blank official_rating values to NULL and enforce non-blank check
-- so empty or Unicode-whitespace strings can never short-circuit series
-- parental-rating inheritance.
UPDATE public.media_entities
   SET official_rating = NULL
 WHERE official_rating IS NOT NULL AND public.linlang_trim_ws(official_rating) = '';

ALTER TABLE public.media_entities
    DROP CONSTRAINT IF EXISTS media_entities_official_rating_nonblank_check,
    ADD CONSTRAINT media_entities_official_rating_nonblank_check
        CHECK (official_rating IS NULL OR public.linlang_trim_ws(official_rating) <> '');

-- 1b. Align normalized tag array trimming with Rust char::is_whitespace() and
-- rebuild the GIN expression index so indexed keys match the updated function.
CREATE OR REPLACE FUNCTION public.linlang_normalized_text_array(value jsonb) RETURNS jsonb
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT COALESCE(
        (
            SELECT jsonb_agg(DISTINCT LOWER(public.linlang_trim_ws(element)))
            FROM jsonb_array_elements_text(
                CASE
                    WHEN jsonb_typeof(value) = 'array' THEN value
                    ELSE '[]'::jsonb
                END
            ) AS element
            WHERE public.linlang_trim_ws(element) <> ''
        ),
        '[]'::jsonb
    )
$$;

REINDEX INDEX public.media_entities_normalized_tags_idx;

-- 2. Fail-Closed JSONB array shape guards on media_entities visibility/facet columns.
ALTER TABLE public.media_entities
    DROP CONSTRAINT IF EXISTS media_entities_tags_strings_check,
    ADD CONSTRAINT media_entities_tags_strings_check
        CHECK (
            jsonb_typeof(tags) = 'array'
            AND NOT (tags @? 'strict $[*] ? (@.type() != "string")')
        ),
    DROP CONSTRAINT IF EXISTS media_entities_genres_array_check,
    ADD CONSTRAINT media_entities_genres_array_check
        CHECK (jsonb_typeof(genres) = 'array'),
    DROP CONSTRAINT IF EXISTS media_entities_studios_array_check,
    ADD CONSTRAINT media_entities_studios_array_check
        CHECK (jsonb_typeof(studios) = 'array');

-- 3. Multi-episode single-file end episode number (inclusive, strictly > index_number).
ALTER TABLE public.media_entities
    ADD COLUMN IF NOT EXISTS index_number_end integer;

ALTER TABLE public.media_entities
    DROP CONSTRAINT IF EXISTS media_entities_index_number_end_check,
    ADD CONSTRAINT media_entities_index_number_end_check
        CHECK (
            index_number_end IS NULL
            OR (type = 'Episode' AND index_number IS NOT NULL AND index_number_end > index_number)
        );

-- 4. Unified lower-bound check across all 7 tables sharing emby_public_media_id_seq
-- (IDs 1..9 are reserved for Emby virtual/system root identifiers).
ALTER TABLE public.libraries
    DROP CONSTRAINT IF EXISTS libraries_public_id_check,
    ADD CONSTRAINT libraries_public_id_check CHECK (id >= 10);

ALTER TABLE public.media_versions
    DROP CONSTRAINT IF EXISTS media_versions_public_id_check,
    ADD CONSTRAINT media_versions_public_id_check CHECK (id >= 10);

ALTER TABLE public.people
    DROP CONSTRAINT IF EXISTS people_public_id_check,
    ADD CONSTRAINT people_public_id_check CHECK (id >= 10);

ALTER TABLE public.taxonomy_items
    DROP CONSTRAINT IF EXISTS taxonomy_items_public_id_check,
    ADD CONSTRAINT taxonomy_items_public_id_check CHECK (id >= 10);

ALTER TABLE public.playlists
    DROP CONSTRAINT IF EXISTS playlists_public_id_check,
    ADD CONSTRAINT playlists_public_id_check CHECK (id >= 10);

ALTER TABLE public.collections
    DROP CONSTRAINT IF EXISTS collections_public_id_check,
    ADD CONSTRAINT collections_public_id_check CHECK (id >= 10);

ALTER TABLE public.external_list_items
    DROP CONSTRAINT IF EXISTS external_list_items_public_id_check,
    ADD CONSTRAINT external_list_items_public_id_check CHECK (id >= 10);

-- 5. Keep BEFORE trigger error classification consistent with CHECK (23514)
-- when media_sources is not a JSON array.
CREATE OR REPLACE FUNCTION public.linlang_extract_media_source_run_time_ticks(sources jsonb)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT ticks FROM (
        SELECT CASE WHEN jsonb_typeof(source) = 'object'
                     AND pg_input_is_valid(source->>'RunTimeTicks', 'bigint')
                    THEN (source->>'RunTimeTicks')::bigint END AS ticks
          FROM jsonb_array_elements(
              CASE WHEN jsonb_typeof(sources) = 'array' THEN sources ELSE '[]'::jsonb END
          ) AS source
    ) durations WHERE ticks > 0 LIMIT 1
$$;

-- 6. Preserve exact casing for canonical external provider identifiers instead
-- of corrupting mixed-case names like TmdbEg / Zap2It via initcap().
CREATE OR REPLACE FUNCTION public.emby_provider_name(provider text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN CASE lower(btrim(provider))
        WHEN 'tmdb' THEN 'Tmdb'
        WHEN 'imdb' THEN 'Imdb'
        WHEN 'tvdb' THEN 'Tvdb'
        WHEN 'bangumi' THEN 'Bangumi'
        WHEN 'douban' THEN 'Douban'
        WHEN 'tmdbeg' THEN 'TmdbEg'
        WHEN 'zap2it' THEN 'Zap2It'
        WHEN 'tmdbseries' THEN 'TmdbSeries'
        WHEN 'tmdbcollection' THEN 'TmdbCollection'
        WHEN 'tmdbseason' THEN 'TmdbSeason'
        WHEN 'tvdbseries' THEN 'TvdbSeries'
        WHEN 'musicbrainzartist' THEN 'MusicBrainzArtist'
        ELSE initcap(provider)
    END;

-- 7. Expose media_entities.index_number_end at the end of catalog_entries so
-- CREATE OR REPLACE VIEW stays compatible with incremental upgrades from 001..006.
CREATE OR REPLACE VIEW public.catalog_entries AS
SELECT e.id,
    e.guid,
    e.etag,
    e.library_id,
    e.name,
    e.original_title,
    e.sort_name,
    e.type,
    e.index_number,
    e.observed_season_number,
    e.production_year,
    e.community_rating,
    e.official_rating,
    e.date_created,
    e.date_modified,
    e.premiere_date,
    e.end_date,
    e.is_folder,
    e.overview,
    e.tagline,
    e.genres,
    e.studios,
    e.tags,
    e.external_urls,
    e.remote_trailers,
    e.locked_fields,
    e.extra_data,
    e.primary_version_id,
    e.search_text,
    e.pinyin_sort_name,
    e.is_locked,
    e.tmdb_collection_id,
    e.tmdb_collection_name,
    e.scrape_status,
    e.scrape_error,
    e.scrape_attempted_at,
    e.scrape_next_retry_at,
    e.content_id,
    e.tv_parent_id,
    e.tv_parent_type,
    e.browse_parent_id,
    e.library_kind,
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
        COALESCE(season.name, NULLIF(e.extra_data->>'SeasonName', '')) END AS season_name,
    e.index_number_end
FROM public.media_entities e
LEFT JOIN public.media_entities season ON season.id = e.tv_parent_id AND e.tv_parent_type = 'Season'
LEFT JOIN public.media_entities series ON series.id = CASE e.tv_parent_type
    WHEN 'Season' THEN season.tv_parent_id WHEN 'Series' THEN e.tv_parent_id END
LEFT JOIN public.media_entities browse ON browse.id = e.browse_parent_id;

-- 8. Unpredicated (library_id, id) index for ordered entity locking during
-- library deletion (including entities whose primary_version_id IS NULL).
CREATE INDEX IF NOT EXISTS media_entities_library_id_idx
    ON public.media_entities (library_id, id);
