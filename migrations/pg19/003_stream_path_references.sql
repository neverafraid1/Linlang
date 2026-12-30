-- Removing a sidecar must check every library, including imported path-only
-- streams. Index the path strings of top-level objects, not codecs, video
-- properties, or other potentially large stream metadata.
CREATE INDEX IF NOT EXISTS media_versions_stream_paths_idx
    ON public.media_versions USING gin
    (jsonb_path_query_array(media_streams, 'strict $[*] ? (exists(@.Path)).Path'))
    WHERE media_streams @? '$[*].Path';
