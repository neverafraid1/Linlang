-- A physical version can survive replacement of its media or STRM target.
-- Only a committed replacement invalidates probes of the previous content.
ALTER TABLE public.media_versions
    ADD COLUMN content_revision bigint NOT NULL DEFAULT 0
        CONSTRAINT media_versions_content_revision_check CHECK (content_revision >= 0);
