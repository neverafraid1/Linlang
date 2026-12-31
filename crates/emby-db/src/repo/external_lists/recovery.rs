//! Retry state shares the parent list transaction and its row lock.
//! Only digests are stored. No credential, URL or provider error crosses this boundary.
use super::*;
use crate::{DbError, repo::settings};
use sea_orm::DatabaseTransaction;
use serde::{Deserialize, Serialize};

const TMDB_SUPPRESSION: &str = "external_lists.tmdb_suppression";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Failure {
    fingerprint: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Misses {
    items: Vec<[u8; 32]>,
}

fn invalid() -> DbError {
    DbError::InternalError("Invalid persisted external list retry state".into())
}

fn failure_key(id: i64) -> String {
    format!("external_lists.{id}.failure")
}

fn misses_key(id: i64) -> String {
    format!("external_lists.{id}.misses")
}

fn decode_failure(raw: &str) -> DbResult<[u8; 32]> {
    if !raw.trim_start().starts_with('{') {
        return Err(invalid());
    }
    let failure: Failure = serde_json::from_str(raw).map_err(|_| invalid())?;
    Ok(failure.fingerprint)
}

fn decode_misses(raw: &str) -> DbResult<Vec<[u8; 32]>> {
    if !raw.trim_start().starts_with('{') {
        return Err(invalid());
    }
    let misses: Misses = serde_json::from_str(raw).map_err(|_| invalid())?;
    validate_misses(&misses.items)?;
    Ok(misses.items)
}

fn validate_misses(items: &[[u8; 32]]) -> DbResult<()> {
    if items.len() > MAX_EXTERNAL_LIST_CAP as usize
        || items.iter().collect::<HashSet<_>>().len() != items.len()
    {
        return Err(invalid());
    }
    Ok(())
}

pub async fn enrichment_misses(pool: &PgPool, id: i64) -> DbResult<Vec<[u8; 32]>> {
    match settings::get(pool, &misses_key(id)).await? {
        Some(raw) => decode_misses(&raw),
        None => Ok(Vec::new()),
    }
}

pub async fn tmdb_suppression(pool: &PgPool) -> DbResult<Option<[u8; 32]>> {
    settings::get(pool, TMDB_SUPPRESSION)
        .await?
        .as_deref()
        .map(decode_failure)
        .transpose()
}

/// Validate and reset retry state in the same transaction as the settings patch.
/// A damaged marker must roll back the credential update as well.
pub async fn reset_for_configuration(
    tx: &crate::DbTransaction,
    proxy_changed: bool,
) -> DbResult<()> {
    let conn = tx.conn();
    if let Some(raw) = settings::get_locked_on(conn, TMDB_SUPPRESSION).await? {
        decode_failure(&raw)?;
        settings::delete_on(conn, TMDB_SUPPRESSION).await?;
    }
    const TMDB_PROVIDERS: &[&str] = &["tmdb_list"];
    clear_permanent_sync_errors_on(conn, (!proxy_changed).then_some(TMDB_PROVIDERS)).await?;
    Ok(())
}

/// A stale successful probe must not remove a newer failure for another configuration.
pub async fn clear_tmdb_suppression(pool: &PgPool, expected: [u8; 32]) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(raw) = settings::get_locked_on(&tx, TMDB_SUPPRESSION).await?
        && decode_failure(&raw)? == expected
    {
        settings::delete_on(&tx, TMDB_SUPPRESSION).await?;
    }
    tx.commit().await.map_err(orm_err)
}

pub async fn suppress_tmdb(
    pool: &PgPool,
    expected: Option<[u8; 32]>,
    fingerprint: [u8; 32],
) -> DbResult<()> {
    let value = serde_json::to_string(&Failure { fingerprint }).map_err(|_| invalid())?;
    if expected.is_none() && settings::insert_if_absent(pool, TMDB_SUPPRESSION, &value).await? {
        return Ok(());
    }
    settings::update_locked(pool, TMDB_SUPPRESSION, |raw| {
        // A settings update or a manual probe may have removed the row
        // while this request was in flight. Do not resurrect that failure.
        let Some(raw) = raw else {
            return Ok((None, ()));
        };
        let current = decode_failure(raw)?;
        let replace = Some(current) == expected && current != fingerprint;
        Ok((replace.then_some(value), ()))
    })
    .await
}

pub(super) async fn write_failure(
    tx: &DatabaseTransaction,
    id: i64,
    fingerprint: Option<[u8; 32]>,
) -> DbResult<()> {
    let key = failure_key(id);
    let previous = settings::get_locked_on(tx, &key).await?;
    let old = previous.as_deref().map(decode_failure).transpose()?;
    if old == fingerprint {
        return Ok(());
    }
    match fingerprint {
        Some(fingerprint) => {
            let value = serde_json::to_string(&Failure { fingerprint }).map_err(|_| invalid())?;
            settings::set_on(tx, &key, &value).await
        }
        None => settings::delete_on(tx, &key).await,
    }
}

pub(super) async fn write_misses(
    tx: &DatabaseTransaction,
    id: i64,
    items: &[[u8; 32]],
) -> DbResult<()> {
    let key = misses_key(id);
    let previous = settings::get_locked_on(tx, &key).await?;
    let old = previous.as_deref().map(decode_misses).transpose()?;
    if items.is_empty() {
        if old.is_some() {
            settings::delete_on(tx, &key).await?;
        }
        return Ok(());
    }
    if old.as_deref() != Some(items) {
        validate_misses(items)?;
        let raw = serde_json::to_string(&Misses {
            items: items.to_vec(),
        })
        .map_err(|_| invalid())?;
        settings::set_on(tx, &key, &raw).await?;
    }
    Ok(())
}

pub(super) async fn reset_list(tx: &DatabaseTransaction, id: i64) -> DbResult<()> {
    write_failure(tx, id, None).await?;
    write_misses(tx, id, &[]).await
}

pub async fn failed_credentials(pool: &PgPool) -> DbResult<Vec<(i64, String, [u8; 32])>> {
    let batch = load_failed_credentials_isolated(pool).await?;
    if let Some((_, error)) = batch.corrupt.into_iter().next() {
        return Err(error);
    }
    Ok(batch.valid)
}

#[derive(Default)]
pub struct FailedCredentialsLoad {
    pub valid: Vec<(i64, String, [u8; 32])>,
    pub corrupt: Vec<(i64, DbError)>,
}

impl FailedCredentialsLoad {
    fn decode(&mut self, id: i64, provider: &str, raw: &str) {
        match decode_failure(raw) {
            Ok(hash) => self.valid.push((id, provider.to_owned(), hash)),
            Err(error) => self.corrupt.push((id, error)),
        }
    }
}

pub async fn load_failed_credentials_isolated(pool: &PgPool) -> DbResult<FailedCredentialsLoad> {
    let failed = ExternalLists::find()
        .select_only()
        .columns([Col::Id, Col::Provider])
        .filter(scheduled().add(permanent_error()))
        .into_tuple::<(i64, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    let mut result = FailedCredentialsLoad::default();
    for batch in failed.chunks(1000) {
        let keys: Vec<_> = batch.iter().map(|(id, _)| failure_key(*id)).collect();
        let refs: Vec<_> = keys.iter().map(String::as_str).collect();
        let values = settings::get_values(pool, &refs).await?;
        for ((id, provider), key) in batch.iter().zip(keys) {
            if let Some(value) = values.get(&key) {
                result.decode(*id, provider, value);
            }
        }
    }
    Ok(result)
}

pub async fn failed_credential(pool: &PgPool, id: i64) -> DbResult<Option<[u8; 32]>> {
    settings::get(pool, &failure_key(id))
        .await?
        .as_deref()
        .map(decode_failure)
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn damaged_credential_record_does_not_discard_healthy_lists() {
        let raw = serde_json::json!({"fingerprint": vec![5u8;32]}).to_string();
        let mut batch = FailedCredentialsLoad::default();
        batch.decode(1, "trakt_list", &raw);
        batch.decode(2, "tmdb_list", "{}");
        batch.decode(3, "trakt_list", &raw);
        assert_eq!(
            batch.valid,
            [
                (1, "trakt_list".to_owned(), [5; 32]),
                (3, "trakt_list".to_owned(), [5; 32])
            ]
        );
        assert_eq!(batch.corrupt.len(), 1);
        assert_eq!(batch.corrupt[0].0, 2);
    }

    #[test]
    fn strict_retry_state_round_trips_without_normalizing_damage() -> DbResult<()> {
        let raw = serde_json::json!({"fingerprint": vec![2u8; 32]}).to_string();
        assert_eq!(decode_failure(&raw)?, [2; 32]);
        let extra = serde_json::json!({"fingerprint": vec![2u8; 32], "unexpected": true});
        assert!(decode_failure(&extra.to_string()).is_err());
        for bad in ["null", "[]", "{}", r#"{"fingerprint":[1]}"#] {
            assert!(decode_failure(bad).is_err());
        }
        assert!(decode_misses(r#"{"items":[],"extra":1}"#).is_err());
        let duplicate = serde_json::json!({"items": vec![[1u8; 32]; 2]}).to_string();
        assert!(decode_misses(&duplicate).is_err());
        Ok(())
    }
}
