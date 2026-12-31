-- Prefix-scan indexes (`LIKE '.../%' ESCAPE '\'`) for directory renames,
-- scoped incremental reconciliation, and prefix counts under non-C collations.

-- Covers both physical file versions and synthetic Series/Season directory rows.
CREATE INDEX IF NOT EXISTS media_versions_library_path_pattern_idx
    ON public.media_versions (library_id, path text_pattern_ops)
    WHERE path IS NOT NULL;

-- Accelerates directory-scoped presentation source_group renames.
CREATE INDEX IF NOT EXISTS media_presentations_library_source_group_pattern_idx
    ON public.media_presentations (library_id, source_group text_pattern_ops)
    WHERE source_group IS NOT NULL;

-- Accelerates directory-scoped image path owner locking (`entity_id`) and renames.
-- `public.images.path` is declared NOT NULL in 001_initial_schema.sql.
CREATE INDEX IF NOT EXISTS images_path_pattern_idx
    ON public.images (path text_pattern_ops)
    INCLUDE (entity_id);
