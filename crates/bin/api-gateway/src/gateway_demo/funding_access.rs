//! Session and project checks shared by connected providers, checkout and Craft Wallet.

use db_queries::gateway_requests::RequestScope;
use sqlx::PgConnection;

use super::access::{self, Access, GatewayCaller, Permission, ScopeQuery};
use crate::{
    error::{ApiError, ApiResult},
    middleware::{AuthContext, Caller},
    state::AppState,
};

pub(super) async fn owner_scope(
    conn: &mut PgConnection,
    scope: RequestScope<'_>,
    user: &str,
    require_personal: bool,
) -> ApiResult<bool> {
    let user = access::parse_id(user, "user")?;
    Ok(db_queries::gateway_projects::is_owner_default_project(
        conn,
        scope.account,
        scope.project,
        &user,
        require_personal,
    )
    .await?)
}

pub(super) fn owner_required() -> ApiError {
    ApiError::Forbidden("Connected providers require the owner's personal default project.".into())
}

pub(super) async fn session_access(
    state: &AppState,
    auth: AuthContext,
    query: ScopeQuery,
) -> ApiResult<Access> {
    if auth.is_impersonation() {
        return Err(owner_required());
    }
    access::resolve(
        state,
        GatewayCaller::Account(Caller::Session(auth)),
        query,
        Permission::SubmitRequests,
    )
    .await
}
