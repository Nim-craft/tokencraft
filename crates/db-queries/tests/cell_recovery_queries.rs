//! Cell ownership and recovery against a private database, because one row names the cell.

use chrono::{Duration, Utc};
use db::PgPool;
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

    let bindings: Vec<_> = [MEDIA, OTHER, OFFLINE].map(|name| (name.to_owned(), name.to_owned())).into();
    assert_eq!(cells::activate(&pool, None).await.unwrap(), Activation::Incomplete, "no connector has reported");
    assert_eq!(cells::pending_scans(&pool, 2, &bindings).await.unwrap().len(), 3);
    let orphan = GatewayRequestId::generate().to_string();
    cells::record_jobs(&pool, 2, MEDIA, &[job(&known, "accepted"), job(&orphan, "accepted"), job(&elsewhere, "not_sent")]).await.unwrap();
    // Aliases of one connector list the same jobs. They must not count as another provider.
    cells::record_jobs(&pool, 2, OTHER, &[job(&known, "accepted"), job(&elsewhere, "unresolved")]).await.unwrap();
    for binding in [MEDIA, OTHER] {
        cells::finish_scan(&pool, 2, binding, None).await.unwrap();
    }
    cells::finish_scan(&pool, 2, OFFLINE, Some("connector_unreachable")).await.unwrap();
    assert_eq!(cells::pending_scans(&pool, 2, &bindings).await.unwrap(), [OFFLINE]);

    let report = cells::reconciliation(&mut *pool.acquire().await.unwrap()).await.unwrap();
    let mut held = vec![elsewhere.clone(), unlisted.clone(), chat.clone()];
    held.sort();
    assert_eq!(report.held, held);
    assert_eq!((report.polling, report.sendable), (1, 3));
    assert_eq!(report.orphans.iter().map(|job| job.request_id.as_str()).collect::<Vec<_>>(), [&orphan]);

    assert_eq!(cells::activate(&pool, None).await.unwrap(), Activation::Incomplete);
    assert_eq!(cells::activate(&pool, Some("connector retired")).await.unwrap(), Activation::Activated { held: 3 });
    assert_eq!(cells::activate(&pool, None).await.unwrap(), Activation::NotRecovering);
    for id in &held {
        assert!(fixture.uncertain(id).await);
    }
    let reason: String = sqlx::query_scalar("SELECT detail->>'override_reason' FROM gateway_cell_events WHERE action = 'activated'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(reason, "connector retired");

    // The outage does not count against the queue window, and older work still expires.
    let mut tx = pool.begin().await.unwrap();
    db_queries::gateway_requests::expire_provider_work(&mut tx).await.unwrap();
    tx.commit().await.unwrap();
    let failed: Vec<String> = sqlx::query_scalar("SELECT id FROM gateway_requests WHERE failed_at IS NOT NULL AND id <> $1")
        .bind(&legacy).fetch_all(&pool).await.unwrap();
    assert_eq!(failed, [expired]);
    assert_eq!(fixture.claimable(Some(&old), MEDIA).await, None, "an old epoch never sends");
    let mut claimed = vec![
        fixture.claimable(Some(&new), MEDIA).await.unwrap(), fixture.claimable(Some(&new), MEDIA).await.unwrap(),
    ];
    claimed.sort();
    let mut sendable = vec![unsent, known];
    sendable.sort();
    assert_eq!(claimed, sendable);
    assert_eq!(fixture.claimable(Some(&new), MEDIA).await, None);
}
