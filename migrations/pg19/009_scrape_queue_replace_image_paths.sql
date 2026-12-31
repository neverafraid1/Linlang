-- Persist watcher-detected local artwork replacement paths across scrape queue
-- recovery so interrupted incremental scans still overwrite only those slots.

ALTER TABLE public.metadata_scrape_queue
    ADD COLUMN IF NOT EXISTS replace_image_paths jsonb NOT NULL DEFAULT '[]'::jsonb;

DO $replace_image_paths$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.metadata_scrape_queue'::regclass
          AND conname = 'metadata_scrape_queue_replace_image_paths_strings'
    ) THEN
        ALTER TABLE public.metadata_scrape_queue
            ADD CONSTRAINT metadata_scrape_queue_replace_image_paths_strings
            CHECK (
                jsonb_typeof(replace_image_paths) = 'array'
                AND NOT (replace_image_paths @? 'strict $[*] ? (@.type() != "string")')
            );
    END IF;
END
$replace_image_paths$;
