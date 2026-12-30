"""Catalog probes shared by the PG19 benchmark and index audit.

Use the repository's Next Up selection SQL with an unrestricted viewer, a
narrow result projection and the first page. The audit/benchmark caller binds
the sample IDs with str.format after rendering the repository placeholders.
"""

import pathlib
import re

ITEMS = pathlib.Path(__file__).resolve().parents[2] / "crates/emby-db/src/repo/items"
LIBRARIES = "ARRAY[{movie_lib}, {tv_lib}]::bigint[]"


def _next_up(filename: str, second: str, third: str) -> str:
    template = (ITEMS / filename).read_text(encoding="utf-8")
    sql = template.format(
        policy_filter="TRUE",
        projection="COUNT(*) OVER () AS __total_count, version.id, media_items.name",
    )
    params = {"1": "'{user_id}'::uuid", "2": second, "3": third}
    return re.sub(r"\$(\d+)", lambda match: params[match[1]], sql)


NEXT_UP_SERIES = _next_up("next_up_series.sql", "{series_ver}", LIBRARIES) + """
ORDER BY COALESCE(media_items.parent_index_number, 0),
         COALESCE(media_items.index_number, 0), media_items.sort_name, version.id
LIMIT 20
"""

NEXT_UP_GLOBAL = _next_up("next_up_candidates.sql", LIBRARIES, "NULL::bigint[]") + """
, paged_candidates AS (
    SELECT item_id, last_played_date, COUNT(*) OVER () AS __total_count
    FROM candidates
    ORDER BY last_played_date DESC, sort_name, item_id
    LIMIT 20
)
SELECT paged_candidates.__total_count, version.id, media_items.name
FROM paged_candidates
JOIN media_versions version ON version.id = paged_candidates.item_id
JOIN catalog_entries media_items ON media_items.id = version.entity_id
ORDER BY paged_candidates.last_played_date DESC, media_items.sort_name, version.id
"""

# date_created is NOT NULL. Match the application's DESC ordering exactly
# so PostgreSQL can use media_entities_catalog_created_idx.
CATALOG_BROWSE_CREATED = """
SELECT version.id, media_items.name
FROM media_entities media_items
JOIN media_versions version ON version.id = media_items.primary_version_id
WHERE media_items.type IN ('Movie', 'Series')
  AND media_items.primary_version_id IS NOT NULL
ORDER BY media_items.date_created DESC, media_items.id DESC
LIMIT 50
"""

PEOPLE_SEARCH = r"""
WITH paged_people AS (
    SELECT person.id AS _page_person_id, COUNT(*) OVER () AS total
    FROM people person
    WHERE EXISTS (
        SELECT 1 FROM person_credits credit
        JOIN catalog_entries entity ON entity.id = credit.entity_id
        WHERE credit.person_id = person.id AND entity.primary_version_id IS NOT NULL
          AND entity.library_id = ANY(ARRAY[{movie_lib}, {tv_lib}]::bigint[])
    )
      AND person.search_text <> ''
      AND linlang_search_bigrams(person.search_text) @> linlang_search_bigrams('周星驰')
      AND person.search_text LIKE '%周星驰%' ESCAPE '\'
    ORDER BY lower(btrim(person.name)), person.identity_key
    LIMIT 30
), ordered_people AS (
    SELECT _page_person_id, total, ROW_NUMBER() OVER () AS _page_ord
    FROM paged_people
)
SELECT person.id, person.name, ordered_people.total
FROM ordered_people
JOIN person_profiles person ON person.id = ordered_people._page_person_id
ORDER BY ordered_people._page_ord
"""
