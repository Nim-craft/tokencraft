//! Cell ownership, recovery mode, and the connector inventory used to resume work.

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

/// The cell and epoch configured for this process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CellIdentity {
    pub cell_id: String,
    pub epoch: i64,
}

/// Match the database constraint on cell IDs.
pub fn valid_cell_id(value: &str) -> bool {
    (1..=63).contains(&value.len()) && !value.starts_with('-')
        && value.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ownership {
    Active,
    Recovering,
    /// The database names a different cell or epoch than this process.
    Mismatched,
}

#[derive(Debug, sqlx::FromRow)]
pub struct Cell {
    pub cell_id: Option<String>,
    pub epoch: i64,
    pub mode: String,
    pub outage_started_at: Option<DateTime<Utc>>,
    pub recovery_started_at: Option<DateTime<Utc>>,
    pub outage_ended_at: Option<DateTime<Utc>>,
}

impl Cell {
    pub fn is_recovering(&self) -> bool {
        self.mode == "recovering"
    }

    fn ownership(&self, identity: Option<&CellIdentity>) -> Ownership {
        let matches = match (self.cell_id.as_deref(), identity) {
            (None, None) => true,
            (Some(cell_id), Some(identity)) => cell_id == identity.cell_id && self.epoch == identity.epoch,
            _ => false,
        };
        match (matches, self.is_recovering()) {
            (false, _) => Ownership::Mismatched,
            (true, true) => Ownership::Recovering,
            (true, false) => Ownership::Active,
        }
    }
}

pub async fn load(conn: &mut PgConnection) -> sqlx::Result<Cell> {
    sqlx::query_as(
        "SELECT cell_id, epoch, mode, outage_started_at, recovery_started_at, outage_ended_at
         FROM gateway_cell_ownership WHERE singleton",
    )
    .fetch_one(conn)
    .await
}

pub async fn ownership(conn: &mut PgConnection, identity: Option<&CellIdentity>) -> sqlx::Result<Ownership> {
    Ok(load(conn).await?.ownership(identity))
}

/// Hold the shared lock until the caller's transaction ends, so a promotion
/// waits for sends that were already authorized under the previous epoch.
pub async fn lock_active(conn: &mut PgConnection, identity: Option<&CellIdentity>) -> sqlx::Result<bool> {
    sqlx::query("LOCK TABLE gateway_cell_ownership IN ACCESS SHARE MODE").execute(&mut *conn).await?;
    Ok(ownership(conn, identity).await? == Ownership::Active)
}

async fn lock_for_change(tx: &mut Transaction<'_, Postgres>) -> sqlx::Result<Cell> {
    sqlx::query("LOCK TABLE gateway_cell_ownership IN ACCESS EXCLUSIVE MODE").execute(&mut **tx).await?;
    load(tx).await
}

async fn record(
    tx: &mut Transaction<'_, Postgres>, epoch: i64, action: &str, detail: serde_json::Value,
) -> sqlx::Result<()> {
    sqlx::query("INSERT INTO gateway_cell_events (epoch, action, detail) VALUES ($1, $2, $3)")
        .bind(epoch).bind(action).bind(detail).execute(&mut **tx).await?;
    Ok(())
}

/// Name an unnamed cell. Returns false when the cell already has an ID.
pub async fn initialize(pool: &PgPool, cell_id: &str) -> sqlx::Result<bool> {
    let mut tx = pool.begin().await?;
    let cell = lock_for_change(&mut tx).await?;
    if cell.cell_id.is_some() {
        return Ok(false);
    }
    sqlx::query("UPDATE gateway_cell_ownership SET cell_id = $1 WHERE singleton")
        .bind(cell_id).execute(&mut *tx).await?;
    record(&mut tx, cell.epoch, "initialized", serde_json::json!({ "cell_id": cell_id })).await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Promotion {
    Promoted,
    WrongCell,
    StaleEpoch,
    InvalidOutageStart,
}

/// Enter recovery under a higher epoch. The platform must have fenced the old
/// writer and promoted this database before the operator calls this function.
pub async fn promote(
    pool: &PgPool, identity: &CellIdentity, outage_started_at: DateTime<Utc>,
) -> sqlx::Result<Promotion> {
    let mut tx = pool.begin().await?;
    let cell = lock_for_change(&mut tx).await?;
    if cell.cell_id.as_deref() != Some(&identity.cell_id) {
        return Ok(Promotion::WrongCell);
    }
    if identity.epoch <= cell.epoch {
        return Ok(Promotion::StaleEpoch);
    }
    // A second failure during recovery keeps the start of the original outage.
    let outage_started_at = match cell.outage_started_at {
        Some(original) if cell.is_recovering() => original.min(outage_started_at),
        _ => outage_started_at,
    };
    let valid: bool = sqlx::query_scalar("SELECT $1 BETWEEN now() - interval '7 days' AND now()")
        .bind(outage_started_at).fetch_one(&mut *tx).await?;
    if !valid {
        return Ok(Promotion::InvalidOutageStart);
    }
    sqlx::query(
        "UPDATE gateway_cell_ownership SET epoch = $1, mode = 'recovering', outage_started_at = $2,
             recovery_started_at = now(), outage_ended_at = NULL WHERE singleton",
    )
    .bind(identity.epoch).bind(outage_started_at).execute(&mut *tx).await?;
    // Keep every outage, because one request can wait through several. The time
    // before the last activation is already excluded.
    let excluded_from: DateTime<Utc> = sqlx::query_scalar(
        "INSERT INTO gateway_cell_outages AS outage (started_at)
         SELECT greatest($1, max(ended_at)) FROM gateway_cell_outages
         ON CONFLICT ((true)) WHERE ended_at IS NULL
         DO UPDATE SET started_at = least(outage.started_at, excluded.started_at)
         RETURNING started_at",
    )
    .bind(outage_started_at).fetch_one(&mut *tx).await?;
    extend_poll_deadlines(&mut tx, match cell.recovery_started_at {
        Some(previous) if cell.is_recovering() => previous,
        _ => excluded_from,
    }).await?;
    record(&mut tx, identity.epoch, "promoted", serde_json::json!({
        "previous_epoch": cell.epoch, "outage_started_at": outage_started_at,
    })).await?;
    tx.commit().await?;
    Ok(Promotion::Promoted)
}

async fn extend_poll_deadlines(tx: &mut Transaction<'_, Postgres>, since: DateTime<Utc>) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE gateway_provider_runs p SET poll_deadline = p.poll_deadline
             + make_interval(secs => extract(epoch FROM now() - $1)::double precision)
         FROM gateway_requests r WHERE r.id = p.request_id AND p.poll_deadline > $1
           AND num_nonnulls(r.succeeded_at, r.failed_at, r.canceled_at) = 0",
    )
    .bind(since).execute(&mut **tx).await?;
    Ok(())
}

#[derive(Debug, serde::Serialize, sqlx::FromRow)]
pub struct Scan {
    pub binding_name: String,
    pub completed: bool,
    pub last_error: Option<String>,
}

#[derive(Debug, serde::Serialize, sqlx::FromRow)]
pub struct Orphan {
    pub request_id: String,
    pub binding_name: String,
    pub model: Option<String>,
    pub state: String,
    pub created_at: Option<DateTime<Utc>>,
}

/// What activation will do with the work the recovered database knows about.
#[derive(Debug, serde::Serialize)]
pub struct Reconciliation {
    pub scans: Vec<Scan>,
    /// Accepted jobs that resume polling.
    pub polling: i64,
    /// Queued jobs the connectors can safely receive under their original ID.
    pub sendable: i64,
    /// Requests that stay uncertain until an operator resolves them.
    pub held: Vec<String>,
    /// Connector jobs with no matching request in the recovered database.
    pub orphans: Vec<Orphan>,
}

impl Reconciliation {
    pub fn is_complete(&self) -> bool {
        !self.scans.is_empty() && self.scans.iter().all(|scan| scan.completed)
    }
}

// The connector deduplicates by request ID, so its own binding can receive a
// request again. Hold work when another binding may already own the job, when the
// binding was not listed, and for chat calls, which have no receipt to look up.
const HOLDS: &str = "SELECT r.id FROM gateway_requests r
    JOIN gateway_provider_runs p ON p.request_id = r.id
    CROSS JOIN gateway_cell_ownership cell
    WHERE num_nonnulls(r.succeeded_at, r.failed_at, r.canceled_at, r.uncertain_at) = 0
      AND p.accepted_at IS NULL AND p.upstream_handle IS NULL
      AND (r.adapter = 'openai_compatible_chat' OR (r.adapter = 'connector_queue' AND (
          NOT EXISTS (
              SELECT 1 FROM gateway_cell_connector_scans scan WHERE scan.epoch = cell.epoch
                AND scan.binding_digest = p.binding_digest AND scan.completed_at IS NOT NULL
          ) OR (
              EXISTS (
                  SELECT 1 FROM gateway_cell_connector_jobs job WHERE job.epoch = cell.epoch
                    AND job.request_id = r.id AND job.binding_digest <> p.binding_digest AND job.state <> 'not_sent'
              ) AND NOT EXISTS (
                  SELECT 1 FROM gateway_cell_connector_jobs job WHERE job.epoch = cell.epoch
                    AND job.request_id = r.id AND job.binding_digest = p.binding_digest AND job.state <> 'not_sent'
              )
          )
      )))";

// The old worker claimed these requests, but the connector recorded that nothing was
// sent. Queue them again under the same ID. A connector that saved a rejection replays it.
const REQUEUE_UNSENT: &str = "WITH requeued AS (
         UPDATE gateway_requests r SET dispatched_at = NULL
         FROM gateway_provider_runs p, gateway_cell_ownership cell
         WHERE p.request_id = r.id AND r.adapter = 'connector_queue'
           AND r.dispatched_at IS NOT NULL AND r.guarded_dispatch_at = r.dispatched_at
           AND num_nonnulls(r.succeeded_at, r.failed_at, r.canceled_at, r.uncertain_at, r.content_removed_at) = 0
           AND p.request_payload IS NOT NULL AND p.accepted_at IS NULL AND p.upstream_handle IS NULL
           AND least(r.created_at, r.dispatch_after) > (SELECT gateway_queue_cutoff(statement_timestamp()))
           AND EXISTS (
               SELECT 1 FROM gateway_cell_connector_scans scan
               JOIN gateway_cell_connector_jobs job USING (epoch, binding_digest)
               WHERE scan.epoch = cell.epoch AND scan.binding_digest = p.binding_digest
                 AND scan.completed_at IS NOT NULL AND job.request_id = r.id AND job.state = 'not_sent'
           ) AND NOT EXISTS (
               SELECT 1 FROM gateway_cell_connector_jobs job WHERE job.epoch = cell.epoch
                 AND job.request_id = r.id AND job.binding_digest <> p.binding_digest AND job.state <> 'not_sent'
           ) AND NOT EXISTS (
               SELECT 1 FROM gateway_connector_completions c WHERE c.request_id = r.id AND c.received_at IS NOT NULL
           )
         RETURNING r.id
     )
     UPDATE gateway_provider_runs p SET lease_until = NULL FROM requeued WHERE p.request_id = requeued.id";

pub async fn reconciliation(conn: &mut PgConnection) -> sqlx::Result<Reconciliation> {
    let scans = sqlx::query_as(
        "SELECT binding_name, completed_at IS NOT NULL AS completed, last_error
         FROM gateway_cell_connector_scans JOIN gateway_cell_ownership USING (epoch) ORDER BY binding_name",
    )
    .fetch_all(&mut *conn).await?;
    let (polling, queued): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE p.upstream_handle IS NOT NULL),
                count(*) FILTER (WHERE p.upstream_handle IS NULL)
         FROM gateway_requests r JOIN gateway_provider_runs p ON p.request_id = r.id
         WHERE num_nonnulls(r.succeeded_at, r.failed_at, r.canceled_at, r.uncertain_at) = 0",
    )
    .fetch_one(&mut *conn).await?;
    let mut held: Vec<String> = sqlx::query_scalar(HOLDS).fetch_all(&mut *conn).await?;
    let sendable = queued - held.len() as i64;
    held.extend(sqlx::query_scalar::<_, String>(
        "SELECT r.id FROM gateway_requests r CROSS JOIN gateway_cell_ownership cell
         WHERE num_nonnulls(r.succeeded_at, r.failed_at, r.canceled_at) = 0
           AND r.uncertain_at > coalesce(cell.outage_started_at, now()) - interval '15 minutes'",
    ).fetch_all(&mut *conn).await?);
    held.sort();
    let orphans = sqlx::query_as(
        "SELECT DISTINCT ON (job.request_id) job.request_id, scan.binding_name, job.model, job.state, job.created_at
         FROM gateway_cell_connector_jobs job
         JOIN gateway_cell_connector_scans scan USING (epoch, binding_digest)
         JOIN gateway_cell_ownership cell USING (epoch)
         WHERE job.state <> 'not_sent' AND NOT EXISTS (SELECT 1 FROM gateway_requests r WHERE r.id = job.request_id)
         ORDER BY job.request_id, scan.binding_name",
    )
    .fetch_all(&mut *conn).await?;
    Ok(Reconciliation { scans, polling, sendable, held, orphans })
}

#[derive(Debug, PartialEq, Eq)]
pub enum Activation {
    Activated { held: usize },
    NotRecovering,
    Incomplete,
}

/// Leave recovery. Unlisted connectors need an override reason, and their
/// unfinished requests are held either way.
pub async fn activate(pool: &PgPool, override_reason: Option<&str>) -> sqlx::Result<Activation> {
    let mut tx = pool.begin().await?;
    let cell = lock_for_change(&mut tx).await?;
    let Some(recovery_started_at) = cell.recovery_started_at.filter(|_| cell.is_recovering()) else {
        return Ok(Activation::NotRecovering);
    };
    let report = reconciliation(&mut tx).await?;
    if !report.is_complete() && override_reason.is_none() {
        return Ok(Activation::Incomplete);
    }
    let held: Vec<String> = sqlx::query_scalar(HOLDS).fetch_all(&mut *tx).await?;
    sqlx::query(
        "WITH suspended AS (
             UPDATE gateway_requests r SET uncertain_at = now(), chat_submission_pending = false,
                 budget_reserved_usd_nanos = CASE
                     WHEN coalesce(r.quote #> '{input,fallback_offer_ids}' <> '[]'::jsonb, false)
                     THEN r.estimated_usd_nanos ELSE r.budget_reserved_usd_nanos END
             WHERE r.id = ANY($1) RETURNING r.id
         )
         UPDATE gateway_provider_runs p SET request_payload = NULL, lease_until = NULL, poll_after = NULL,
             poll_deadline = NULL, poll_retry_after = NULL, error_code = 'submission_interrupted'
         FROM suspended WHERE p.request_id = suspended.id",
    )
    .bind(&held).execute(&mut *tx).await?;
    let requeued = sqlx::query(REQUEUE_UNSENT).execute(&mut *tx).await?.rows_affected();
    extend_poll_deadlines(&mut tx, recovery_started_at).await?;
    sqlx::query("UPDATE gateway_cell_ownership SET mode = 'active', outage_ended_at = now() WHERE singleton")
        .execute(&mut *tx).await?;
    sqlx::query("UPDATE gateway_cell_outages SET ended_at = now() WHERE ended_at IS NULL")
        .execute(&mut *tx).await?;
    record(&mut tx, cell.epoch, "activated", serde_json::json!({
        "override_reason": override_reason, "held": held.len(), "requeued": requeued, "orphans": report.orphans.len(),
        "connectors": report.scans,
    })).await?;
    tx.commit().await?;
    Ok(Activation::Activated { held: held.len() })
}

/// Register the connectors that this worker must list and return the unfinished ones.
pub async fn pending_scans(
    pool: &PgPool, epoch: i64, bindings: &[(String, String)],
) -> sqlx::Result<Vec<String>> {
    let (digests, names): (Vec<_>, Vec<_>) = bindings.iter().cloned().unzip();
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO gateway_cell_connector_scans (epoch, binding_digest, binding_name)
         SELECT $1, digest, name FROM unnest($2::text[], $3::text[]) AS binding(digest, name)
         ORDER BY digest ON CONFLICT DO NOTHING",
    )
    .bind(epoch).bind(&digests).bind(&names).execute(&mut *tx).await?;
    let pending = sqlx::query_scalar(
        "SELECT binding_digest FROM gateway_cell_connector_scans
         WHERE epoch = $1 AND binding_digest = ANY($2) AND completed_at IS NULL ORDER BY binding_digest",
    )
    .bind(epoch).bind(&digests).fetch_all(&mut *tx).await?;
    tx.commit().await?;
    Ok(pending)
}

pub struct ConnectorJob {
    pub request_id: String,
    pub model: Option<String>,
    pub state: String,
    pub created_at: Option<DateTime<Utc>>,
}

pub async fn record_jobs(pool: &PgPool, epoch: i64, binding: &str, jobs: &[ConnectorJob]) -> sqlx::Result<()> {
    let ids: Vec<_> = jobs.iter().map(|job| job.request_id.as_str()).collect();
    let models: Vec<_> = jobs.iter().map(|job| job.model.as_deref()).collect();
    let states: Vec<_> = jobs.iter().map(|job| job.state.as_str()).collect();
    let created: Vec<_> = jobs.iter().map(|job| job.created_at).collect();
    sqlx::query(
        "INSERT INTO gateway_cell_connector_jobs (epoch, binding_digest, request_id, model, state, created_at)
         SELECT DISTINCT ON (id) $1, $2, id, model, state, created
         FROM unnest($3::text[], $4::text[], $5::text[], $6::timestamptz[]) AS job(id, model, state, created)
         ORDER BY id
         ON CONFLICT (epoch, request_id, binding_digest) DO UPDATE SET state = excluded.state",
    )
    .bind(epoch).bind(binding).bind(&ids).bind(&models).bind(&states).bind(&created)
    .execute(pool).await?;
    Ok(())
}

pub async fn finish_scan(pool: &PgPool, epoch: i64, binding: &str, error: Option<&str>) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE gateway_cell_connector_scans SET last_error = $3,
             completed_at = CASE WHEN $3::text IS NULL THEN clock_timestamp() END
         WHERE epoch = $1 AND binding_digest = $2 AND completed_at IS NULL",
    )
    .bind(epoch).bind(binding).bind(error).execute(pool).await?;
    Ok(())
}
