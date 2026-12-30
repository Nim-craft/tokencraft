//! Cell ownership and recovery against a private database, because one row names the cell.

use chrono::{Duration, Utc};
use db::PgPool;
use db_queries::gateway_requests::{connector_completions, queued_runs};
use db_queries::gateway_cells::{self as cells, Activation, CellIdentity, ConnectorJob, Ownership, Promotion};
use ids::{AccountId, GatewayProjectId, GatewayRequestId, UserId};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

const LEGACY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const MEDIA: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const OTHER: &str = "3333333333333333333333333333333333333333333333333333333333333333";
const OFFLINE: &str = "4444444444444444444444444444444444444444444444444444444444444444";
const CHAT: &str = "5555555555555555555555555555555555555555555555555555555555555555";

struct Fixture {
    pool: PgPool,
    account: AccountId,
    project: GatewayProjectId,
    user: UserId,
}

impl Fixture {
    async fn request(&self, adapter: &str, binding: &str, age_minutes: i64) -> String {
        let id = GatewayRequestId::generate().to_string();
        let created = Utc::now() - Duration::minutes(age_minutes);
        sqlx::query(
            "INSERT INTO gateway_requests (id, account_id, project_id, actor_id, idempotency_digest, intent_digest,
                 model, offer_id, provider, quote, adapter, estimated_usd_nanos, created_at, dispatch_after)
             VALUES ($1, $2, $3, $4, encode(sha256($1::bytea), 'hex'), repeat('c', 64), 'fixture', 'fixture', 'fal',
                 '{}', $5, 100, $6, $6)",
        )
        .bind(&id).bind(self.account.as_str()).bind(self.project.as_str()).bind(self.user.as_str())
        .bind(adapter).bind(created).execute(&self.pool).await.unwrap();
        sqlx::query(
            "INSERT INTO gateway_provider_runs (request_id, binding_digest, upstream_model, request_payload)
             VALUES ($1, $2, 'fixture', '\\x00')",
        )
        .bind(&id).bind(binding).execute(&self.pool).await.unwrap();
        id
    }

    /// Leave the request as an old worker does when it stops after starting a send.
    async fn claimed(&self, binding: &str, age_minutes: i64) -> String {
        let id = self.request("connector_queue", binding, age_minutes).await;
        sqlx::query(
            "UPDATE gateway_requests SET dispatched_at = now() - interval '35 minutes',
                 guarded_dispatch_at = now() - interval '35 minutes',
                 connector_submit_started_at = now() - interval '35 minutes' WHERE id = $1",
        ).bind(&id).execute(&self.pool).await.unwrap();
        sqlx::query("UPDATE gateway_provider_runs SET lease_until = now() - interval '34 minutes' WHERE request_id = $1")
            .bind(&id).execute(&self.pool).await.unwrap();
        id
    }

    async fn uncertain(&self, id: &str) -> bool {
        sqlx::query_scalar("SELECT uncertain_at IS NOT NULL FROM gateway_requests WHERE id = $1")
            .bind(id).fetch_one(&self.pool).await.unwrap()
    }

    async fn claimable(&self, cell: Option<&CellIdentity>, binding: &str) -> Option<String> {
        use db_queries::gateway_requests::{claim_provider_run, SubmitBindings};
        claim_provider_run(&self.pool, SubmitBindings {
            local_chat: &[], connectors: &[binding.to_owned()], connector_recovery: &[], cell,
        }, || true).await.unwrap().map(|run| run.request_id)
    }
}

fn job(id: &str, state: &str) -> ConnectorJob {
    ConnectorJob { request_id: id.into(), model: Some("fixture".into()), state: state.into(), created_at: Some(Utc::now()) }
}

#[tokio::test]
async fn recovery_reconciles_work_before_the_cell_sends_again() {
    let url = std::env::var(db::test_fixtures::TEST_DB_ENV).expect("set the test database URL");
    db::test_fixtures::guard_test_db(&url);
    let options: PgConnectOptions = url.parse().unwrap();
    let admin = PgPoolOptions::new().max_connections(1).connect_with(options.clone()).await.unwrap();
    let name = format!("foundation_test_cell_{}", std::process::id());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"))).execute(&admin).await.unwrap();
    let pool = PgPoolOptions::new().max_connections(4).connect_with(options.database(&name)).await.unwrap();
    // Drop the private database even when an assertion fails.
    let outcome = tokio::spawn(scenario(pool.clone())).await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)"))).execute(&admin).await.unwrap();
    outcome.unwrap();
}

async fn scenario(pool: PgPool) {
    db::migrate(&pool).await.unwrap();
    let fixture = Fixture {
        account: AccountId::generate(), project: GatewayProjectId::generate(), user: UserId::generate(), pool: pool.clone(),
    };
    sqlx::query("INSERT INTO accounts (id, placeholder_business_name, status) VALUES ($1, 'cell fixture', 'active')")
        .bind(fixture.account.as_str()).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO users (id, email, email_clean, email_original) VALUES ($1, $2, $2, $2)")
        .bind(fixture.user.as_str()).bind("cell-fixture@example.test").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO gateway_projects (id, account_id, name) VALUES ($1, $2, 'cell fixture')")
        .bind(fixture.project.as_str()).bind(fixture.account.as_str()).execute(&pool).await.unwrap();

    let old = CellIdentity { cell_id: "cell-a".into(), epoch: 1 };
    let new = CellIdentity { cell_id: "cell-a".into(), epoch: 2 };
    let ownership = async |identity: Option<&CellIdentity>| {
        cells::ownership(&mut *pool.acquire().await.unwrap(), identity).await.unwrap()
    };

    // An unnamed cell keeps working without any configuration.
    let legacy = fixture.request("connector_queue", LEGACY, 0).await;
    assert_eq!(ownership(None).await, Ownership::Active);
    assert_eq!(ownership(Some(&old)).await, Ownership::Mismatched);
    assert_eq!(fixture.claimable(Some(&old), LEGACY).await, None);
    assert_eq!(fixture.claimable(None, LEGACY).await, Some(legacy.clone()));
    sqlx::query("UPDATE gateway_requests SET failed_at = now() WHERE id = $1").bind(&legacy).execute(&pool).await.unwrap();

    assert_eq!(cells::promote(&pool, &new, Utc::now()).await.unwrap(), Promotion::WrongCell);
    assert!(cells::initialize(&pool, "cell-a").await.unwrap());
    assert!(!cells::initialize(&pool, "cell-b").await.unwrap());
    assert_eq!((ownership(None).await, ownership(Some(&old)).await), (Ownership::Mismatched, Ownership::Active));

    // Every request is 40 minutes old: queued ten minutes before a thirty-minute outage.
    let unsent = fixture.request("connector_queue", MEDIA, 40).await;
    let known = fixture.request("connector_queue", MEDIA, 40).await;
    let elsewhere = fixture.request("connector_queue", MEDIA, 40).await;
    let unlisted = fixture.request("connector_queue", OFFLINE, 40).await;
    let chat = fixture.request("openai_compatible_chat", CHAT, 40).await;
    let expired = fixture.request("connector_queue", MEDIA, 50).await;
    let polling = fixture.request("connector_queue", MEDIA, 40).await;
    // The old worker started each of these sends. Only the first is proven unsent and still in time.
    let refused = fixture.claimed(MEDIA, 40).await;
    let unresolved = fixture.claimed(MEDIA, 40).await;
    let unrecorded = fixture.claimed(MEDIA, 40).await;
    let late = fixture.claimed(MEDIA, 50).await;
    let called_back = fixture.claimed(MEDIA, 40).await;
    sqlx::query("INSERT INTO gateway_connector_completions (request_id, received_at) VALUES ($1, now())")
        .bind(&called_back).execute(&pool).await.unwrap();
    let refused_elsewhere = fixture.claimed(MEDIA, 40).await;
    let refused_unlisted = fixture.claimed(OFFLINE, 40).await;
    sqlx::query("UPDATE gateway_requests SET dispatched_at = now() - interval '35 minutes' WHERE id = $1")
        .bind(&polling).execute(&pool).await.unwrap();
    sqlx::query(
        "UPDATE gateway_provider_runs SET request_payload = NULL, upstream_handle = 'handle', accepted_at = now() - interval '35 minutes',
             queue_state = 'in_queue', poll_after = now(), poll_deadline = now() - interval '20 minutes' WHERE request_id = $1",
    ).bind(&polling).execute(&pool).await.unwrap();

    let outage = Utc::now() - Duration::minutes(30);
    assert_eq!(cells::promote(&pool, &old, outage).await.unwrap(), Promotion::StaleEpoch);
    assert_eq!(cells::promote(&pool, &new, Utc::now() + Duration::hours(1)).await.unwrap(), Promotion::InvalidOutageStart);
    assert_eq!(cells::promote(&pool, &new, outage).await.unwrap(), Promotion::Promoted);
    assert_eq!((ownership(Some(&old)).await, ownership(Some(&new)).await), (Ownership::Mismatched, Ownership::Recovering));
    assert!(db::admission_control::lock_and_read_pause(&mut *pool.begin().await.unwrap()).await.unwrap());
    for identity in [&old, &new] {
        assert_eq!(fixture.claimable(Some(identity), MEDIA).await, None, "recovery must not send work");
    }
    let remaining: bool = sqlx::query_scalar("SELECT poll_deadline > now() + interval '9 minutes' FROM gateway_provider_runs WHERE request_id = $1")
        .bind(&polling).fetch_one(&pool).await.unwrap();
    assert!(remaining, "an accepted job keeps the polling time it had when the outage began");
    assert_eq!(db::admission_control::primary_pause_state(&pool).await.unwrap(), Some(true));

    // Recovery outlasts the time the job had left. Polling continues and publication keeps a live lease.
    sqlx::query("UPDATE gateway_cell_ownership SET recovery_started_at = now() - interval '20 minutes'")
        .execute(&pool).await.unwrap();
    let poll = queued_runs::claim_queue_poll(&pool, queued_runs::PollBindings { connectors: &[MEDIA.to_owned()] })
        .await.unwrap().expect("an accepted job polls throughout recovery");
    assert_eq!(poll.request_id, polling);
    assert!(queued_runs::record_result_observed(&pool, &poll, None).await.unwrap());
    let lease = queued_runs::renew_publication(&pool, &polling, poll.lease).await.unwrap().unwrap();
    assert!(lease > Utc::now() + Duration::seconds(10));
    sqlx::query("UPDATE gateway_cell_ownership SET recovery_started_at = now()").execute(&pool).await.unwrap();

    // The frozen receipt window does not shorten a connector's requested delay.
    let lookup_binding = "6".repeat(64);
    let unconfirmed = fixture.request("connector_queue", &lookup_binding, 45).await;
    sqlx::query("UPDATE gateway_requests SET dispatched_at = $2, uncertain_at = $2 WHERE id = $1")
        .bind(&unconfirmed).bind(outage - Duration::minutes(15) + Duration::seconds(1)).execute(&pool).await.unwrap();
    sqlx::query("UPDATE gateway_provider_runs SET request_payload = NULL, connector_recovery_enabled = true,
                     error_code = 'submission_interrupted' WHERE request_id = $1")
        .bind(&unconfirmed).execute(&pool).await.unwrap();
    let lookups = [lookup_binding.clone()];
    let lookup = connector_completions::claim_lookup(&pool, &lookups).await.unwrap().unwrap();
    connector_completions::defer_lookup(&pool, &lookup, 60_000).await.unwrap();
    let delayed: bool = sqlx::query_scalar(
        "SELECT next_lookup_at > now() + interval '50 seconds' FROM gateway_connector_completions WHERE request_id = $1",
    ).bind(&unconfirmed).fetch_one(&pool).await.unwrap();
    assert!(delayed && connector_completions::claim_lookup(&pool, &lookups).await.unwrap().is_none());

    // A day-long outage keeps the receipt lookup and its binding in the drain report.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE gateway_cell_outages SET started_at = started_at - interval '26 hours'").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE gateway_requests SET dispatched_at = dispatched_at - interval '26 hours',
                     uncertain_at = uncertain_at - interval '26 hours' WHERE id = $1")
        .bind(&unconfirmed).execute(&mut *tx).await.unwrap();
    let backlog = db_queries::gateway_requests::binding_dependencies(&mut tx, 100).await.unwrap();
    assert!(backlog.iter().any(|row| row.binding_digest == lookup_binding && row.phase == "submission_recovery"));
    tx.rollback().await.unwrap();
    sqlx::query("UPDATE gateway_requests SET uncertain_at = NULL, failed_at = now() WHERE id = $1").bind(&unconfirmed).execute(&pool).await.unwrap();

    let bindings: Vec<_> = [MEDIA, OTHER, OFFLINE].map(|name| (name.to_owned(), name.to_owned())).into();
    assert_eq!(cells::activate(&pool, None).await.unwrap(), Activation::Incomplete, "no connector has reported");
    assert_eq!(cells::pending_scans(&pool, 2, &bindings).await.unwrap().len(), 3);
    let orphan = GatewayRequestId::generate().to_string();
    cells::record_jobs(&pool, 2, MEDIA, &[job(&known, "accepted"), job(&orphan, "accepted"), job(&elsewhere, "not_sent"),
        job(&refused, "not_sent"), job(&unresolved, "unresolved"), job(&late, "not_sent"), job(&called_back, "not_sent"),
        job(&refused_elsewhere, "not_sent")]).await.unwrap();
    // An unfinished listing proves nothing, even when it already returned the job.
    cells::record_jobs(&pool, 2, OFFLINE, &[job(&refused_unlisted, "not_sent")]).await.unwrap();
    // Aliases of one connector list the same jobs. They must not count as another provider.
    cells::record_jobs(&pool, 2, OTHER, &[job(&known, "accepted"), job(&elsewhere, "unresolved"),
        job(&refused, "not_sent"), job(&refused_elsewhere, "accepted")]).await.unwrap();
    for binding in [MEDIA, OTHER] {
        cells::finish_scan(&pool, 2, binding, None).await.unwrap();
    }
    cells::finish_scan(&pool, 2, OFFLINE, Some("connector_unreachable")).await.unwrap();
    assert_eq!(cells::pending_scans(&pool, 2, &bindings).await.unwrap(), [OFFLINE]);

    let report = cells::reconciliation(&mut *pool.acquire().await.unwrap()).await.unwrap();
    let mut held = vec![elsewhere.clone(), unlisted.clone(), chat.clone(), refused_elsewhere, refused_unlisted];
    held.sort();
    assert_eq!(report.held, held);
    assert_eq!((report.polling, report.sendable), (1, 8));
    assert_eq!(report.orphans.iter().map(|job| job.request_id.as_str()).collect::<Vec<_>>(), [&orphan]);

    assert_eq!(cells::activate(&pool, None).await.unwrap(), Activation::Incomplete);
    assert_eq!(cells::activate(&pool, Some("connector retired")).await.unwrap(), Activation::Activated { held: 5 });
    assert_eq!(cells::activate(&pool, None).await.unwrap(), Activation::NotRecovering);
    for id in &held {
        assert!(fixture.uncertain(id).await);
    }
    let reason: String = sqlx::query_scalar("SELECT detail->>'override_reason' FROM gateway_cell_events WHERE action = 'activated'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(reason, "connector retired");
    let requeued: i32 = sqlx::query_scalar("SELECT (detail->>'requeued')::integer FROM gateway_cell_events WHERE action = 'activated'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(requeued, 1);

    // The outage does not count against the queue window, and older work still expires.
    let mut tx = pool.begin().await.unwrap();
    db_queries::gateway_requests::expire_provider_work(&mut tx).await.unwrap();
    tx.commit().await.unwrap();
    let failed: Vec<String> = sqlx::query_scalar("SELECT id FROM gateway_requests WHERE failed_at IS NOT NULL AND id <> ALL($1)")
        .bind([&legacy, &unconfirmed].map(String::as_str)).fetch_all(&pool).await.unwrap();
    assert_eq!(failed, [expired]);
    for id in [&unresolved, &unrecorded, &late, &called_back] {
        assert!(fixture.uncertain(id).await, "a send without proof stays held");
    }
    assert!(!fixture.uncertain(&refused).await);
    assert_eq!(fixture.claimable(Some(&old), MEDIA).await, None, "an old epoch never sends");
    let mut claimed = vec![
        fixture.claimable(Some(&new), MEDIA).await.unwrap(), fixture.claimable(Some(&new), MEDIA).await.unwrap(),
        fixture.claimable(Some(&new), MEDIA).await.unwrap(),
    ];
    claimed.sort();
    let mut sendable = vec![unsent, known, refused];
    sendable.sort();
    assert_eq!(claimed, sendable);
    assert_eq!(fixture.claimable(Some(&new), MEDIA).await, None);
    assert_eq!(db::admission_control::primary_pause_state(&pool).await.unwrap(), Some(false));

    // A second outage does not erase the first. Only the time between them counts.
    let cutoff = async || -> i64 {
        sqlx::query_scalar("SELECT round(extract(epoch FROM now() - gateway_queue_cutoff(now())) / 60)::bigint")
            .fetch_one(&pool).await.unwrap()
    };
    assert_eq!(cutoff().await, 45);
    sqlx::query("UPDATE gateway_cell_outages SET started_at = now() - interval '62 minutes', ended_at = now() - interval '32 minutes'")
        .execute(&pool).await.unwrap();
    let third = CellIdentity { cell_id: "cell-a".into(), epoch: 3 };
    assert_eq!(cells::promote(&pool, &third, outage).await.unwrap(), Promotion::Promoted);
    assert_eq!(cutoff().await, 75);
    // A repeated failure during recovery extends the open outage without overlapping the last one.
    let fourth = CellIdentity { cell_id: "cell-a".into(), epoch: 4 };
    assert_eq!(cells::promote(&pool, &fourth, outage - Duration::minutes(10)).await.unwrap(), Promotion::Promoted);
    assert_eq!(cutoff().await, 77);
    // All three claimed requests are held, because no connector listed its jobs under this epoch.
    assert_eq!(cells::activate(&pool, Some("fixture")).await.unwrap(), Activation::Activated { held: 3 });
    assert_eq!(cutoff().await, 77);
    // An outage that ended before the window no longer extends it.
    sqlx::query("UPDATE gateway_cell_outages SET started_at = started_at - interval '5 hours', ended_at = ended_at - interval '5 hours'")
        .execute(&pool).await.unwrap();
    assert_eq!(cutoff().await, 15);
}
