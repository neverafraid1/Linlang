-- A season can have episodes before it has a representative version of its
-- own. Include those seasons when resolving the latest addition to a show.
CREATE INDEX IF NOT EXISTS media_entities_tv_parents_idx
    ON public.media_entities (library_id, id) INCLUDE (tv_parent_id)
    WHERE type IN ('Series', 'Season');
