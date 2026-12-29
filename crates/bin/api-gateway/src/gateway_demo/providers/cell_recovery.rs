//! List every connector's jobs while the cell recovers. The first listing call
//! also raises the connector's fence, so later sends from the old cell are refused.

use std::{sync::Arc, time::Duration};

use db_queries::gateway_cells;
use tokio::{task::JoinSet, time::MissedTickBehavior};

use super::{log_database_error, ProviderRuntime};
use crate::gateway_demo::readiness::Readiness;

/// Include jobs from before the reported outage, whose requests may not have replicated.
const LISTING_MARGIN: chrono::TimeDelta = chrono::TimeDelta::hours(1);
const MAX_PAGES: usize = 10_000;

pub(super) async fn run(pool: db::PgPool, runtime: Arc<ProviderRuntime>, readiness: Arc<Readiness>) {
    let Some(epoch) = readiness.cell().map(|cell| cell.epoch) else {
        return;
    };
    let bindings: Vec<_> = runtime.connectors.named_digests()
        .map(|(name, digest)| (digest.to_owned(), name.to_owned())).collect();
    let mut timer = tokio::time::interval(Duration::from_secs(2));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    while readiness.tick_until_shutdown(&mut timer).await {
        if readiness.recovering() {
            if let Err(error) = scan(&pool, &runtime, epoch, &bindings).await {
                log_database_error(&error);
            }
        }
    }
}

async fn scan(
    pool: &db::PgPool, runtime: &Arc<ProviderRuntime>, epoch: i64, bindings: &[(String, String)],
) -> sqlx::Result<()> {
    let cell = gateway_cells::load(&mut *pool.acquire().await?).await?;
    let Some(since) = cell.outage_started_at.filter(|_| cell.is_recovering() && cell.epoch == epoch) else {
        return Ok(());
    };
    let since = since - LISTING_MARGIN;
    let pending = gateway_cells::pending_scans(pool, epoch, bindings).await?;
    // One slow connector must not hold up the others.
    let mut scans = JoinSet::new();
    for digest in pending {
        let (pool, runtime) = (pool.clone(), Arc::clone(runtime));
        scans.spawn(async move {
            let error = list(&pool, &runtime, epoch, &digest, since).await?;
            gateway_cells::finish_scan(&pool, epoch, &digest, error).await
        });
    }
    while let Some(result) = scans.join_next().await {
        match result {
            Ok(result) => result?,
            Err(_) => tracing::warn!("connector listing stopped before recording its result"),
        }
    }
    Ok(())
}

async fn list(
    pool: &db::PgPool, runtime: &ProviderRuntime, epoch: i64, digest: &str, since: chrono::DateTime<chrono::Utc>,
) -> sqlx::Result<Option<&'static str>> {
    let Some(connector) = runtime.connectors.by_digest(digest) else {
        return Ok(Some("connector_not_configured"));
    };
    let mut after = None;
    for _ in 0..MAX_PAGES {
        let page = match connector.list_jobs(since, after.as_deref()).await {
            Ok(page) => page,
            Err(error) => return Ok(Some(error)),
        };
        gateway_cells::record_jobs(pool, epoch, digest, &page.jobs).await?;
        match page.next {
            None => return Ok(None),
            // Each cursor must advance, or a faulty connector could loop forever.
            next if next > after => after = next,
            _ => return Ok(Some("connector_listing_invalid")),
        }
    }
    Ok(Some("connector_listing_too_long"))
}
