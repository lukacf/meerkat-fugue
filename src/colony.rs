//! Admission checks shared by standalone and repository-bound colonies.

use std::path::Path;

use anyhow::{Context, Result, bail};
use meerkat_mob::{MobDefinitionSnapshotReadError, MobStorage};

/// Inspect all existing stores before starting discovery or opening a writer.
/// A custom Fugue observer store cannot be safely downgraded by stock Core.
pub async fn preflight(state: &Path) -> Result<()> {
    let path = state.join("mob.sqlite3");
    match MobStorage::read_definition_snapshot(&path).await {
        Ok(None) | Err(MobDefinitionSnapshotReadError::StoreMissing { .. }) => Ok(()),
        Ok(Some(snapshot)) => {
            // A readable, older stock store can still have outstanding assignments
            // owned by the removed flow adapter. Never orphan that work silently.
            if snapshot
                .definition()
                .flows
                .keys()
                .any(|id| id.as_str().starts_with("ensemble-delegate-"))
            {
                bail!(
                    "{} contains legacy Fugue delegation flows. Preserve this state with its original binary and use a fresh state directory for the native colony.",
                    path.display()
                );
            }
            Ok(())
        }
        Err(MobDefinitionSnapshotReadError::ForeignSchema { detail, .. }) => {
            bail!(
                "Incompatible Meerkat mob store at {} ({detail}). Preserve the complete state with its original binary and use a fresh state directory. This build cannot resume Fugue's custom schema 13. Do not change the schema number.",
                path.display()
            );
        }
        Err(error) => {
            Err(error).with_context(|| format!("inspect native mob store at {}", path.display()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unsupported_fugue_ledger_stays_at_schema_13() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("mob.sqlite3");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE meerkat_schema (domain TEXT PRIMARY KEY, version INTEGER NOT NULL);
             INSERT INTO meerkat_schema VALUES ('mob', 13);",
        )
        .unwrap();
        drop(db);
        let original = std::fs::read(&path).unwrap();
        let error = preflight(temp.path()).await.unwrap_err();
        assert!(error.to_string().contains("schema 13"), "{error:#}");
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[tokio::test]
    async fn preflight_never_creates_or_reinitializes_a_store() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("mob.sqlite3");
        preflight(temp.path()).await.unwrap();
        assert!(!path.exists());
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE unrelated(n INTEGER)")
            .unwrap();
        drop(db);
        let original = std::fs::read(&path).unwrap();
        assert!(preflight(temp.path()).await.is_err());
        assert_eq!(std::fs::read(path).unwrap(), original);
    }
}
