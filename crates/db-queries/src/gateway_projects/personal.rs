use ids::{AccountId, GatewayProjectId, UserId};
use sqlx::PgExecutor;

pub struct PersonalProject {
    pub user: UserId,
    pub account: AccountId,
    pub project: GatewayProjectId,
    pub subject: String,
}

/// Require an active, linked, sole owner and their default project. Never choose
/// among ambiguous accounts or infer a payment identity from project membership.
pub async fn personal_project<'e>(
    exec: impl PgExecutor<'e>,
    subject: Option<&str>,
    project: Option<&GatewayProjectId>,
) -> sqlx::Result<Option<PersonalProject>> {
    if subject.is_none() && project.is_none() {
        return Ok(None);
    }
    let mut rows = sqlx::query_as!(
        PersonalProject,
        r#"SELECT u.id AS "user: UserId", a.id AS "account: AccountId",
                  p.id AS "project: GatewayProjectId", s.provider_user_id AS "subject"
           FROM user_sso_connections s
           JOIN users u ON u.id = s.user_id AND u.deleted_at IS NULL
           JOIN craft_identity_accounts i ON i.user_id = u.id
           JOIN account_members m ON m.user_id = u.id AND m.role = 'owner'
           JOIN accounts a ON a.id = m.account_id AND a.deleted_at IS NULL AND a.status = 'active'
           JOIN gateway_projects p ON p.account_id = a.id AND p.is_default
           WHERE s.provider = 'artcraft' AND ($1::text IS NULL OR s.provider_user_id = $1)
             AND ($2::text IS NULL OR p.id = $2)
             AND NOT EXISTS (SELECT 1 FROM account_members other
                             WHERE other.account_id = a.id AND other.user_id <> u.id)
           LIMIT 2"#,
        subject, project.map(GatewayProjectId::as_str),
    ).fetch_all(exec).await?;
    Ok(if rows.len() == 1 { rows.pop() } else { None })
}
