-- Keep existing sort/search keys. These two reads also need the folder
-- flag or the public person ID. Replace the narrower indexes only once.
DO $cover$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = to_regclass('public.media_entities_library_type_created_idx')
          AND indnatts = 5
    ) THEN
        DROP INDEX public.media_entities_library_type_created_idx;
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = to_regclass('public.people_identity_name_cover_idx')
          AND indnatts = 2
    ) THEN
        DROP INDEX public.people_identity_name_cover_idx;
    END IF;
END
$cover$;

CREATE INDEX IF NOT EXISTS media_entities_library_type_created_idx
    ON public.media_entities (library_id, type, date_created DESC, id DESC)
    INCLUDE (primary_version_id, is_folder)
    WHERE primary_version_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS people_identity_name_cover_idx
    ON public.people (identity_key) INCLUDE (name, id)
    WHERE btrim(name) <> '';

-- Match the same trimmed display name used by DISTINCT ON and paging.
-- Retire the two untrimmed keys instead of keeping duplicate sort indexes.
CREATE INDEX IF NOT EXISTS people_display_order_idx
    ON public.people (translate(btrim(name), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C", identity_key);
CREATE INDEX IF NOT EXISTS people_display_name_idx
    ON public.people (lower(btrim(name)), identity_key);
DROP INDEX IF EXISTS public.people_ascii_sort_name_idx;
DROP INDEX IF EXISTS public.people_name_ci_idx;

-- The existing TV index orders by episode number, not by creation date.
CREATE INDEX IF NOT EXISTS media_entities_episode_parent_created_idx
    ON public.media_entities (tv_parent_id, date_created DESC)
    WHERE type = 'Episode' AND tv_parent_id IS NOT NULL;

-- Both dictionaries can skip titles with neither genre nor studio metadata.
CREATE INDEX IF NOT EXISTS media_entities_facets_idx
    ON public.media_entities (library_id, type)
    WHERE primary_version_id IS NOT NULL
      AND (genres <> '[]'::jsonb OR studios <> '[]'::jsonb);

-- A one-character name search has no bigrams. Restrict the candidate
-- identities before looking up their credits and applying library scope.
CREATE INDEX IF NOT EXISTS people_cjk_unigram_idx ON public.people
    USING gin (public.linlang_search_cjk_unigrams(search_text))
    WHERE search_text <> '';
