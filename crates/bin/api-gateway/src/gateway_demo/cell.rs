//! The cell identity configured for this process.

use anyhow::{ensure, Context};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use db_queries::gateway_cells::{self, CellIdentity, Ownership};

const CELL_ID: &str = "TOKENCRAFT_CELL_ID";
const CELL_EPOCH: &str = "TOKENCRAFT_CELL_EPOCH";

pub(super) fn load() -> anyhow::Result<Option<CellIdentity>> {
    let read = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
    parse(read(CELL_ID), read(CELL_EPOCH))
}

fn parse(cell_id: Option<String>, epoch: Option<String>) -> anyhow::Result<Option<CellIdentity>> {
    let (cell_id, epoch) = match (cell_id, epoch) {
        (None, None) => return Ok(None),
        (Some(cell_id), Some(epoch)) => (cell_id, epoch),
        _ => anyhow::bail!("set {CELL_ID} and {CELL_EPOCH} together"),
    };
    let epoch = epoch.parse::<i64>().ok().filter(|epoch| (1..=9_007_199_254_740_991).contains(epoch))
        .with_context(|| format!("{CELL_EPOCH} must be a positive integer"))?;
    ensure!(gateway_cells::valid_cell_id(&cell_id),
        "{CELL_ID} must be 1 to 63 lowercase letters, digits, or hyphens");
    Ok(Some(CellIdentity { cell_id, epoch }))
}

/// A connector or tool runner uses these headers to refuse an older epoch.
pub(super) fn headers(identity: Option<&CellIdentity>) -> HeaderMap {
    identity.map(|cell| HeaderMap::from_iter([
        (HeaderName::from_static("x-tokencraft-cell"),
            HeaderValue::from_str(&cell.cell_id).expect("cell IDs are validated ASCII")),
        (HeaderName::from_static("x-tokencraft-cell-epoch"), HeaderValue::from(cell.epoch)),
    ])).unwrap_or_default()
}

pub(super) async fn verify(conn: &mut sqlx::PgConnection, identity: Option<&CellIdentity>) -> anyhow::Result<()> {
    ensure!(
        gateway_cells::ownership(conn, identity).await? != Ownership::Mismatched,
        "{CELL_ID} and {CELL_EPOCH} must match the cell recorded in the database; check admin-cli cell status"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_a_complete_valid_identity() {
        let parse = |id: Option<&str>, epoch: Option<&str>| super::parse(id.map(str::to_owned), epoch.map(str::to_owned));
        assert_eq!(parse(None, None).unwrap(), None);
        assert_eq!(parse(Some("cell-a"), Some("2")).unwrap(), Some(CellIdentity { cell_id: "cell-a".into(), epoch: 2 }));
        for (id, epoch) in [(Some("cell-a"), None), (None, Some("1")), (Some("Cell"), Some("1")),
                            (Some("-a"), Some("1")), (Some("a"), Some("0")), (Some("a"), Some("one"))] {
            assert!(parse(id, epoch).is_err(), "{id:?} {epoch:?}");
        }
    }
}
