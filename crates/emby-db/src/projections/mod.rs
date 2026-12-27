use sea_orm::{DbBackend, sea_query::SelectStatement};

pub(crate) mod media_item;
pub(crate) mod person;

/// Render a projection without FROM for embedding in a statement whose
/// parameters are numbered independently of this column list.
fn select_list_sql(select: &SelectStatement) -> String {
    let stmt = DbBackend::Postgres.build(select);
    debug_assert!(
        stmt.values
            .as_ref()
            .is_none_or(|values| values.0.is_empty())
    );
    stmt.sql.trim_start_matches("SELECT ").to_owned()
}
