//! Canonical person columns shared by typed queries and PG19 page CTEs.

use sea_orm::sea_query::{Alias, Expr, Iden, Query, SelectStatement};

use crate::entities::people;

use crate::repo::people::PersonListFields;

pub(crate) fn apply_person_projection(
    select: &mut SelectStatement,
    person_alias: Alias,
    list: Option<PersonListFields>,
) {
    project_person(select, person_alias, list, "");
}

pub(crate) fn project_person(
    select: &mut SelectStatement,
    person_alias: Alias,
    list: Option<PersonListFields>,
    prefix: &str,
) {
    use people::Column;
    let mut field = |name: &str, replacement: Option<&str>| {
        let column = (person_alias.clone(), Alias::new(name));
        if replacement.is_none() && prefix.is_empty() {
            select.column(column);
        } else {
            let value =
                replacement.map_or_else(|| Expr::col(column), |sql| Expr::cust(sql.to_owned()));
            select.expr_as(value, Alias::new(format!("{prefix}{name}")));
        }
    };
    field(
        "provider_ids",
        list.is_some_and(|fields| !fields.provider_ids)
            .then_some("'{}'::jsonb"),
    );
    // Retain the shared PersonRow decoder without loading the omitted columns.
    for column in [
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
    ] {
        let omitted = match (list, column) {
            (Some(_), Column::Overview | Column::ImageUrl | Column::ImagePath) => {
                Some("NULL::text")
            }
            (Some(fields), Column::PrimaryImageTag) if fields.skip_images => Some("NULL::text"),
            (Some(_), Column::PremiereDate) => Some("NULL::timestamptz"),
            (Some(_), Column::MetadataRefreshedAt | Column::MetadataRefreshAttemptedAt) => {
                Some("NULL::timestamptz")
            }
            (Some(_), Column::ProductionLocations) => Some("'[]'::jsonb"),
            (Some(fields), Column::ExternalUrls) if !fields.external_urls => Some("'[]'::jsonb"),
            _ => None,
        };
        field(&column.to_string(), omitted);
    }
}

pub(crate) fn person_select_list_sql(alias: &str, list: Option<PersonListFields>) -> String {
    let mut select = Query::select();
    apply_person_projection(&mut select, Alias::new(alias), list);
    super::select_list_sql(&select)
}

#[cfg(test)]
mod tests {
    use super::person_select_list_sql;

    #[test]
    fn person_select_list_is_qualified_and_bind_free() {
        let cols = person_select_list_sql("p3", None);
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
