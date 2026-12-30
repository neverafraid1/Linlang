-- A blank or missing SortName uses the title. Keep index order identical
-- to both paged catalog reads and the media side of mixed-person pages.
DO $sort_name$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = to_regclass('public.media_entities_library_type_sort_name_idx')
          AND indrelid = 'public.media_entities'::regclass AND indexprs IS NULL
    ) THEN
        DROP INDEX public.media_entities_library_type_sort_name_idx;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = to_regclass('public.media_entities_catalog_type_sort_name_idx')
          AND indrelid = 'public.media_entities'::regclass AND indexprs IS NULL
    ) THEN
        DROP INDEX public.media_entities_catalog_type_sort_name_idx;
    END IF;
END
$sort_name$;

CREATE INDEX IF NOT EXISTS media_entities_library_type_sort_name_idx
    ON public.media_entities (library_id, type, lower(coalesce(nullif(btrim(sort_name), ''), btrim(name))), id)
    INCLUDE (primary_version_id)
    WHERE primary_version_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS media_entities_catalog_type_sort_name_idx
    ON public.media_entities (type, lower(coalesce(nullif(btrim(sort_name), ''), btrim(name))), id)
    INCLUDE (primary_version_id, library_id)
    WHERE type IN ('Movie', 'Series') AND primary_version_id IS NOT NULL;
