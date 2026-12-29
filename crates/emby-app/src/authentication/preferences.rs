//! One display record per user and client. Emby Web also exposes its
//! CustomPrefs as the UserSettings dictionary, independent of the item ID.
use super::Accounts;
use crate::{AppError, AppResult};
use emby_db::{DbError, DbResult, repo::users};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Default, Serialize, Deserialize)]
pub enum SortOrder {
    #[default]
    Ascending,
    Descending,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
pub struct DisplayPreferences {
    pub custom_prefs: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_by: Option<String>,
    pub sort_order: SortOrder,
}

fn storage_id<'a>(id: &'a str, client: &str) -> &'a str {
    if client.eq_ignore_ascii_case("emby") {
        "__emby__"
    } else {
        id
    }
}

// Resolve the stored spelling on reads and writes, including legacy keys.
// Never overwrite a malformed record or choose arbitrarily between duplicates.
fn lookup(config: &Value, id: &str, client: &str) -> DbResult<(String, DisplayPreferences)> {
    let clients = config
        .get("DisplayPreferences")
        .and_then(|root| root.get(storage_id(id, client)));
    if let Some(clients) = clients {
        let clients = clients.as_object().ok_or_else(|| {
            DbError::InternalError("Invalid display preferences by client".into())
        })?;
        let mut matches = clients
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(client));
        if let Some((key, value)) = matches.next() {
            if matches.next().is_some() {
                return Err(DbError::InternalError(
                    "Ambiguous display preference keys".into(),
                ));
            }
            if !value.is_object() {
                return Err(DbError::InternalError(
                    "Invalid stored display preferences".into(),
                ));
            }
            let stored = DisplayPreferences::deserialize(value).map_err(|err| {
                DbError::InternalError(format!("Invalid stored display preferences: {err}"))
            })?;
            return Ok((key.clone(), stored));
        }
    }
    Ok((client.to_ascii_lowercase(), DisplayPreferences::default()))
}

impl Accounts {
    pub async fn display_preferences(
        &self,
        uid: Uuid,
        id: &str,
        client: Option<&str>,
    ) -> AppResult<DisplayPreferences> {
        let config = users::configuration(&self.db, uid).await?;
        match client {
            Some(client) => Ok(lookup(&config, id, client)?.1),
            None => Ok(DisplayPreferences::default()),
        }
    }

    pub async fn edit_display_preferences(
        &self,
        uid: Uuid,
        id: &str,
        client: &str,
        edit: impl FnOnce(&mut DisplayPreferences),
    ) -> AppResult<()> {
        let updated = users::update_configuration_with(&self.db, uid, |config| {
            let (key, mut prefs) = lookup(config, id, client)?;
            edit(&mut prefs);
            config["DisplayPreferences"][storage_id(id, client)][key] = serde_json::json!(prefs);
            Ok(())
        })
        .await?;
        if !updated {
            return Err(AppError::NotFound(format!("User {uid} not found")));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn display_clients_have_one_unambiguous_owner() -> DbResult<()> {
        let config =
            json!({"DisplayPreferences": {"__emby__": {"Emby": {"CustomPrefs":{"theme":"dark"}}}}});
        let (key, prefs) = lookup(&config, "library", "EMBY")?;
        assert_eq!(key, "Emby");
        assert_eq!(prefs.custom_prefs["theme"], "dark");
        assert!(
            lookup(&config, "library", "other")?
                .1
                .custom_prefs
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn present_but_invalid_display_records_are_never_replaced() {
        for stored in [
            json!(false),
            json!({"emby":null}),
            json!({"emby":[]}),
            json!({"emby":{},"EMBY":{}}),
            json!({"emby":{"CustomPrefs":{"theme":false}}}),
            json!({"emby":{"SortOrder":"bad"}}),
            json!({"emby":{"unknown":123}}),
        ] {
            let config = json!({"DisplayPreferences":{"__emby__":stored}});
            assert!(lookup(&config, "home", "emby").is_err());
        }
    }
}
