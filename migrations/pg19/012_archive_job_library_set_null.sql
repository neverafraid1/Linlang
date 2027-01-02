-- Allow deleting libraries referenced only by terminal archive job history
-- while keeping non-terminal jobs guarded by libraries::deletion::check_scope
-- under a FOR UPDATE lock on the target library row.

DO $archive_job_library_fk$
DECLARE
    fk record;
BEGIN
    FOR fk IN
        SELECT c.conname
        FROM pg_constraint c
        WHERE c.conrelid = 'public.archive_jobs'::regclass
          AND c.confrelid = 'public.libraries'::regclass
          AND c.contype = 'f'
          AND c.conkey = ARRAY[(
              SELECT a.attnum
              FROM pg_attribute a
              WHERE a.attrelid = 'public.archive_jobs'::regclass
                AND a.attname = 'target_library_id'
                AND NOT a.attisdropped
          )]
          AND NOT (c.conname = 'archive_jobs_target_library_id_fkey' AND c.confdeltype = 'n')
    LOOP
        EXECUTE format('ALTER TABLE public.archive_jobs DROP CONSTRAINT %I', fk.conname);
    END LOOP;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        WHERE c.conrelid = 'public.archive_jobs'::regclass
          AND c.confrelid = 'public.libraries'::regclass
          AND c.contype = 'f'
          AND c.conname = 'archive_jobs_target_library_id_fkey'
          AND c.confdeltype = 'n'
    ) THEN
        ALTER TABLE public.archive_jobs
            ADD CONSTRAINT archive_jobs_target_library_id_fkey
            FOREIGN KEY (target_library_id)
            REFERENCES public.libraries(id)
            ON DELETE SET NULL;
    END IF;
END
$archive_job_library_fk$;

CREATE INDEX IF NOT EXISTS idx_archive_jobs_target_library
    ON public.archive_jobs (target_library_id)
    WHERE target_library_id IS NOT NULL;
