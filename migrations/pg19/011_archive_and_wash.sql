-- Operational references must never silently fall back to another library or policy.
CREATE TABLE IF NOT EXISTS public.archive_quality_profiles (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL UNIQUE CHECK (btrim(name) <> ''),
    config jsonb NOT NULL CHECK (jsonb_typeof(config) = 'object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.archive_naming_rules (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL UNIQUE CHECK (btrim(name) <> ''),
    config jsonb NOT NULL CHECK (jsonb_typeof(config) = 'object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.archive_tasks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL UNIQUE CHECK (btrim(name) <> ''),
    enabled boolean NOT NULL DEFAULT false,
    source_path text NOT NULL,
    default_library_id bigint NOT NULL REFERENCES public.libraries(id) ON DELETE RESTRICT,
    default_dest_root text NOT NULL,
    category_library_map jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(category_library_map) = 'object'),
    naming_rule_id uuid NOT NULL REFERENCES public.archive_naming_rules(id) ON DELETE RESTRICT,
    movie_profile_id uuid REFERENCES public.archive_quality_profiles(id) ON DELETE RESTRICT,
    tv_profile_id uuid REFERENCES public.archive_quality_profiles(id) ON DELETE RESTRICT,
    fallback_poll_enabled boolean NOT NULL DEFAULT true,
    fallback_poll_interval_secs integer NOT NULL DEFAULT 300 CHECK (fallback_poll_interval_secs BETWEEN 60 AND 86400),
    stability_window_secs integer NOT NULL DEFAULT 30 CHECK (stability_window_secs BETWEEN 5 AND 600),
    filter_config jsonb NOT NULL CHECK (jsonb_typeof(filter_config) = 'object'),
    wash_config jsonb NOT NULL CHECK (jsonb_typeof(wash_config) = 'object'),
    disposal_config jsonb NOT NULL CHECK (jsonb_typeof(disposal_config) = 'object'),
    webhook_secret_hash text,
    last_run_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.archive_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id uuid REFERENCES public.archive_tasks(id) ON DELETE SET NULL,
    task_name_snapshot text NOT NULL,
    execution_id uuid,
    source_path text NOT NULL,
    source_size bigint NOT NULL CHECK (source_size >= 0),
    source_mtime timestamptz,
    source_remote_id text,
    source_fingerprint text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    observe_after_at timestamptz,
    status text NOT NULL CHECK (status IN (
        'observing', 'queued', 'evaluating', 'needs_confirmation', 'deferred_in_use',
        'moving', 'disposing_old', 'rejecting_source', 'completed', 'skipped', 'failed_needs_review'
    )),
    decision text,
    media_type text CHECK (media_type IN ('Movie', 'Episode')),
    provider_ids jsonb,
    season_number integer,
    episode_start integer,
    episode_end integer,
    edition_bucket text,
    target_library_id bigint REFERENCES public.libraries(id) ON DELETE RESTRICT,
    -- Historical identifiers survive removal of a media entity or version.
    target_entity_id bigint,
    target_version_id bigint,
    committed_content_revision bigint,
    target_path text,
    recycle_paths text[] NOT NULL DEFAULT '{}' CHECK (array_position(recycle_paths, NULL) IS NULL),
    operation_plan jsonb,
    probed_facts jsonb,
    score_report jsonb,
    candidate_matches jsonb,
    error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    -- Also enforce the repository's deletion invariant for direct FK actions.
    CONSTRAINT archive_jobs_live_task CHECK (task_id IS NOT NULL OR status IN ('completed', 'skipped'))
);

-- A failure still blocks task deletion, but only suppresses its own fingerprint.
CREATE UNIQUE INDEX IF NOT EXISTS idx_archive_jobs_active_source
    ON public.archive_jobs (task_id, source_path)
    WHERE task_id IS NOT NULL AND status NOT IN ('completed', 'skipped', 'failed_needs_review');
CREATE UNIQUE INDEX IF NOT EXISTS idx_archive_jobs_terminal_fp
    ON public.archive_jobs (task_id, source_path, source_fingerprint)
    WHERE task_id IS NOT NULL AND status IN ('skipped', 'failed_needs_review');
CREATE INDEX IF NOT EXISTS idx_archive_jobs_dispatch
    ON public.archive_jobs (status, observe_after_at, created_at)
    WHERE status IN ('observing', 'queued', 'deferred_in_use');
CREATE INDEX IF NOT EXISTS idx_archive_jobs_task_status_updated
    ON public.archive_jobs (task_id, status, updated_at DESC);
