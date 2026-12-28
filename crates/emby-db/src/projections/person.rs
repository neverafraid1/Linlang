//! Canonical person columns shared by typed queries and PG19 page CTEs.

use sea_orm::sea_query::{Alias, Query, SelectStatement};

use crate::entities::people;

pub(crate) fn apply_person_projection(select: &mut SelectStatement, person_alias: Alias) {
    use people::Column;
    select.column((person_alias.clone(), "provider_ids"));
    select.columns(
        [
            Column::Id,
            Column::IdentityKey,
            Column::Name,
            Column::Overview,
            Column::ExternalUrls,
            Column::ImageUrl,
            Column::ImagePath,
            Column::PrimaryImageTag,
            Column::PremiereDate,
            Column::ProductionLocations,
            Column::MetadataRefreshedAt,
            Column::MetadataRefreshAttemptedAt,
            Column::DateCreated,
            Column::DateModified,
        ]
        .map(|column| (person_alias.clone(), column)),
    );
}

pub(crate) fn person_select_list_sql(alias: &str) -> String {
    let mut select = Query::select();
    apply_person_projection(&mut select, Alias::new(alias));
    super::select_list_sql(&select)
}

#[cfg(test)]
mod tests {
    use super::person_select_list_sql;

    #[test]
    fn person_select_list_is_qualified_and_bind_free() {
        let cols = person_select_list_sql("p3");
        assert!(!cols.contains('$'));
        assert_eq!(
            cols.split(", ").collect::<Vec<_>>(),
            [
                "provider_ids",
                "id",
                "identity_key",
                "name",
                "overview",
                "external_urls",
                "image_url",
                "image_path",
                "primary_image_tag",
                "premiere_date",
                "production_locations",
                "metadata_refreshed_at",
                "metadata_refresh_attempted_at",
                "date_created",
                "date_modified",
            ]
            .map(|col| format!(r#""p3"."{col}""#))
        );
    }
}
