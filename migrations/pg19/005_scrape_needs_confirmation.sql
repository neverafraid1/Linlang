-- A tied match waits for a human selection, outside both retry queues.
DO $confirmation$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.media_entities'::regclass
          AND conname = 'media_entities_scrape_status_check'
          AND pg_get_constraintdef(oid) NOT LIKE '%needs_confirmation%'
    ) THEN
        ALTER TABLE public.media_entities
            DROP CONSTRAINT media_entities_scrape_status_check,
            ADD CONSTRAINT media_entities_scrape_status_check
            CHECK (scrape_status IN ('ok', 'no_match', 'failed', 'needs_confirmation'));
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_index
        WHERE indexrelid = to_regclass('public.media_entities_scrape_issues_idx')
          AND indrelid = 'public.media_entities'::regclass
          AND pg_get_expr(indpred, indrelid) NOT LIKE '%needs_confirmation%'
    ) THEN
        DROP INDEX public.media_entities_scrape_issues_idx;
    END IF;
END
$confirmation$;

CREATE INDEX IF NOT EXISTS media_entities_scrape_issues_idx
    ON public.media_entities (library_id, type, sort_name)
    WHERE scrape_status IN ('no_match', 'failed', 'needs_confirmation');
