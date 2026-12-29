-- Map the public primary version of a show or season to the indexed parents
-- of its children. Episodes may belong directly to the show or to a season.
CREATE VIEW public.tv_folder_scope AS
SELECT folder.primary_version_id AS folder_id, folder.type AS folder_type,
       folder.library_id, folder.content_id, parent.id AS parent_entity_id
FROM public.media_entities folder
CROSS JOIN LATERAL (
    SELECT folder.id
    UNION ALL
    SELECT season.id FROM public.media_entities season
    WHERE folder.type = 'Series' AND season.tv_parent_id = folder.id AND season.type = 'Season'
) parent
WHERE folder.type IN ('Series', 'Season') AND folder.primary_version_id IS NOT NULL;

-- The owner FK already validates primary_version_id. Look up only TV folders.
CREATE INDEX media_entities_tv_folder_idx ON public.media_entities (primary_version_id)
    WHERE type IN ('Series', 'Season') AND primary_version_id IS NOT NULL;

-- tv_direction prevents movies and shows from having a TV parent.
CREATE INDEX media_entities_root_idx ON public.media_entities (library_id, type)
    INCLUDE (browse_parent_id) WHERE tv_parent_id IS NULL AND primary_version_id IS NOT NULL;
