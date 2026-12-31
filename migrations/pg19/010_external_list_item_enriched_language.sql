-- Record the target metadata language when TMDB enrichment actually succeeded
-- for an external list item, distinguishing localized values from upstream
-- fallback text and enabling automatic re-enrichment on language changes.

ALTER TABLE public.external_list_items
    ADD COLUMN IF NOT EXISTS enriched_language text;

DO $enriched_language$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.external_list_items'::regclass
          AND conname = 'external_list_items_enriched_language_non_empty'
    ) THEN
        ALTER TABLE public.external_list_items
            ADD CONSTRAINT external_list_items_enriched_language_non_empty
            CHECK (enriched_language IS NULL OR btrim(enriched_language) <> '');
    END IF;
END
$enriched_language$;
