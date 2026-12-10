//! Admin API: teams, keys, spend. Protected by `server.admin_key`.

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    error::ApiError,
    keys::Team,
    pg::{PgStore, TeamInput},
    server::{require_admin, Shared},
};

pub fn routes() -> Router<Shared> {
    Router::new()
        .route("/admin/teams", get(list_teams).post(create_team))
        .route("/admin/teams/{id}", get(get_team).patch(update_team))
        .route("/admin/teams/{id}/keys", post(create_key).get(list_keys))
        .route("/admin/keys/{id}", delete(revoke_key))
}

fn store(st: &Shared) -> Result<&PgStore, ApiError> {
    st.pg.as_deref().ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "invalid_request_error",
            "static_teams",
            "teams come from the config file; configure storage.postgres_url to manage them via the API",
        )
    })
}

fn db_err(e: anyhow::Error) -> ApiError {
    let msg = format!("{e:#}");
    if msg.contains("duplicate key") {
        ApiError::new(
            StatusCode::CONFLICT,
            "invalid_request_error",
            "conflict",
            "a team with that name already exists",
        )
    } else if msg.contains("violates check constraint") || msg.contains("is required") {
        ApiError::bad_request(msg)
    } else {
        tracing::error!(error = %msg, "admin database error");
        ApiError::internal("database error")
    }
}

fn parse_id(id: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(id).map_err(|_| ApiError::not_found("no such id"))
}

async fn with_spend(st: &Shared, team: &Team) -> Value {
    let spent = st.limiter.spend(&team.id).await.unwrap_or(0.0);
    let mut v = serde_json::to_value(team).unwrap_or_default();
    v["spend_this_month_usd"] = json!(spent);
    v["budget_remaining_usd"] = json!(team.monthly_budget_usd.map(|b| (b - spent).max(0.0)));
    v
}

async fn list_teams(State(st): State<Shared>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_admin(&st, &headers)?;
    let teams: Vec<Team> = match st.pg.as_deref() {
        Some(pg) => pg.list_teams().await.map_err(db_err)?,
        None => st.static_teams.clone(),
    };
    let mut out = Vec::with_capacity(teams.len());
    for t in &teams {
        out.push(with_spend(&st, t).await);
    }
    Ok(Json(json!({"teams": out})))
}

async fn create_team(
    State(st): State<Shared>,
    headers: HeaderMap,
    Json(input): Json<TeamInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    require_admin(&st, &headers)?;
    let team = store(&st)?.create_team(&input).await.map_err(db_err)?;
    Ok((StatusCode::CREATED, Json(with_spend(&st, &team).await)))
}

async fn get_team(
    State(st): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&st, &headers)?;
    let team = store(&st)?
        .get_team(parse_id(&id)?)
        .await
        .map_err(db_err)?
        .ok_or_else(|| ApiError::not_found("no such team"))?;
    Ok(Json(with_spend(&st, &team).await))
}

async fn update_team(
    State(st): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(input): Json<TeamInput>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&st, &headers)?;
    let team = store(&st)?
        .update_team(parse_id(&id)?, &input)
        .await
        .map_err(db_err)?
        .ok_or_else(|| ApiError::not_found("no such team"))?;
    Ok(Json(with_spend(&st, &team).await))
}

#[derive(Deserialize)]
struct KeyRequest {
    #[serde(default = "default_key_name")]
    name: String,
}
fn default_key_name() -> String {
    "default".into()
}

async fn create_key(
    State(st): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Option<Json<KeyRequest>>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    require_admin(&st, &headers)?;
    let name = body.map(|b| b.0.name).unwrap_or_else(default_key_name);
    let key = store(&st)?
        .create_key(parse_id(&id)?, &name)
        .await
        .map_err(db_err)?
        .ok_or_else(|| ApiError::not_found("no such team"))?;
    Ok((StatusCode::CREATED, Json(serde_json::to_value(key).unwrap_or_default())))
}

async fn list_keys(
    State(st): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&st, &headers)?;
    let keys = store(&st)?.list_keys(parse_id(&id)?).await.map_err(db_err)?;
    Ok(Json(json!({"keys": keys})))
}

async fn revoke_key(
    State(st): State<Shared>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    require_admin(&st, &headers)?;
    if store(&st)?.revoke_key(parse_id(&id)?).await.map_err(db_err)? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("no such active key"))
    }
}
