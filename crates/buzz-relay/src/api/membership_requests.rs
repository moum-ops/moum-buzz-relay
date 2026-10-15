//! Reviewed admission without opening the relay's WS membership gate.
use super::{api_error, internal_error};
use crate::{
    handlers::side_effects::{publish_nip43_member_added, publish_nip43_membership_list},
    state::AppState,
};
use axum::{
    extract::{ConnectInfo, Path, State},
    http::{HeaderMap, StatusCode},
    response::Json,
    Extension,
};
use buzz_core::TenantContext;
use buzz_db::{
    membership_requests::{MembershipRequestInput, MembershipTransition},
    DbError,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, sync::Arc};
use uuid::Uuid;

type Failure = (StatusCode, Json<Value>);
type Response = Result<Json<Value>, Failure>;
const ROOT: &str = "/api/membership-requests";

/// Advertise admission independently of NIP-43.
pub async fn capabilities(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(
        json!({"version":1,"modes":["key","information"],"request_ttl_seconds":604800,"key_request_ttl_seconds":86400,"connection":state.config.admission_connection}),
    )
}
fn digest(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}
fn token() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}
fn credential(headers: &HeaderMap, name: &str) -> Result<String, Failure> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (Some(v), None) if v.as_bytes().len() == 64 => v
            .to_str()
            .map(str::to_owned)
            .map_err(|_| api_error(StatusCode::UNAUTHORIZED, "invalid request credential")),
        _ => Err(api_error(
            StatusCode::UNAUTHORIZED,
            "missing request credential",
        )),
    }
}
fn failure(error: DbError) -> Failure {
    match error {
        DbError::AccessDenied(_) => api_error(StatusCode::FORBIDDEN, "request access denied"),
        DbError::NotFound(_) => api_error(StatusCode::NOT_FOUND, "request not found"),
        DbError::InvalidData(ref v) if v == "request_rate_limited" => {
            api_error(StatusCode::TOO_MANY_REQUESTS, v)
        }
        DbError::InvalidData(v) => api_error(StatusCode::CONFLICT, &v),
        _ => internal_error("membership request database operation failed"),
    }
}
async fn tenant(state: &AppState, headers: &HeaderMap) -> Result<TenantContext, Failure> {
    let host = headers
        .get("host")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    crate::tenant::bind_community(&state.db, host, &state.config.relay_doors)
        .await
        .map_err(|_| {
            api_error(
                StatusCode::NOT_FOUND,
                "relay: no community is configured for this host",
            )
        })
}
async fn signed(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    path: &str,
    body: &[u8],
) -> Result<(TenantContext, String), Failure> {
    let (tenant, key) = super::invites::authenticate(state, headers, path, body).await?;
    let restriction = state
        .db
        .moderation_restriction_state(tenant.community(), &key.to_bytes())
        .await
        .map_err(|_| internal_error("membership restriction unavailable"))?;
    if restriction.banned {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "blocked: you are banned from this community",
        ));
    }
    Ok((tenant, key.to_hex()))
}
async fn admin(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    path: &str,
    body: &[u8],
) -> Result<(TenantContext, String), Failure> {
    let (tenant, key) = signed(state, headers, path, body).await?;
    let role = state
        .db
        .get_relay_member(tenant.community(), &key)
        .await
        .map_err(failure)?;
    if !role.is_some_and(|m| matches!(m.role.as_str(), "owner" | "admin")) {
        return Err(api_error(StatusCode::FORBIDDEN, "owner or admin required"));
    }
    Ok((tenant, key))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyAcceptance {
    version: String,
    accepted: bool,
    #[serde(default)]
    age_confirmed: bool,
}
fn accepted_policy<'a>(
    state: &'a AppState,
    proof: Option<&PolicyAcceptance>,
) -> Result<Option<&'a str>, Failure> {
    let Some(policy) = &state.config.join_policy else {
        return Ok(None);
    };
    if !proof.is_some_and(|p| {
        p.version == policy.version
            && p.accepted
            && (!policy.age_attestation_required || p.age_confirmed)
    }) {
        return Err(api_error(StatusCode::FORBIDDEN, "join_policy_required"));
    }
    Ok(Some(policy.version.as_str()))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    mode: String,
    name: String,
    reason: String,
    #[serde(default)]
    contact: String,
    #[serde(default)]
    policy: Option<PolicyAcceptance>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transition {
    revision: i64,
    #[serde(default)]
    target_pubkey: Option<String>,
    #[serde(default)]
    policy: Option<PolicyAcceptance>,
}

/// Create an application. Information-only requests carry no membership public key.
pub async fn create(
    State(state): State<Arc<AppState>>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let input: Create = serde_json::from_slice(&body)
        .map_err(|_| api_error(StatusCode::BAD_REQUEST, "invalid application"))?;
    if !matches!(input.mode.as_str(), "key" | "information")
        || input.name.trim().is_empty()
        || input.name.chars().count() > 128
        || input.reason.chars().count() > 1000
        || input.contact.chars().count() > 256
    {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "invalid application fields",
        ));
    }
    let (tenant, target) = if input.mode == "key" {
        let (t, k) = signed(&state, &headers, ROOT, &body).await?;
        (t, Some(k))
    } else {
        if headers.contains_key("authorization") {
            return Err(api_error(
                StatusCode::BAD_REQUEST,
                "information application must not include a public key",
            ));
        }
        (tenant(&state, &headers).await?, None)
    };
    // Transport peer only: never trust a caller-controlled forwarded-for header.
    let peer = peer
        .map(|Extension(ConnectInfo(p))| p.ip().to_string())
        .unwrap_or_else(|| "unknown".into());
    let policy_version = if input.mode == "key" {
        accepted_policy(&state, input.policy.as_ref())?
    } else {
        None
    };
    let receipt = token();
    let request = state
        .db
        .create_membership_request(
            tenant.community(),
            MembershipRequestInput {
                mode: &input.mode,
                name: input.name.trim(),
                reason: input.reason.trim(),
                contact: input.contact.trim(),
                target: target.as_deref(),
                policy_version,
                receipt_hash: &digest(&receipt),
                peer_hash: &digest(&peer),
            },
        )
        .await
        .map_err(failure)?;
    Ok(Json(json!({"request":request,"receipt":receipt})))
}
/// Authenticated community administrator queue.
pub async fn list(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let (tenant, _) = admin(&state, &headers, &format!("{ROOT}/list"), &body).await?;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Page {
        #[serde(default)]
        offset: i64,
    }
    let page: Page = serde_json::from_slice(&body)
        .map_err(|_| api_error(StatusCode::BAD_REQUEST, "invalid request page"))?;
    if page.offset < 0 {
        return Err(api_error(StatusCode::BAD_REQUEST, "invalid request page"));
    }

    Ok(Json(
        json!({"requests":state.db.list_membership_requests(tenant.community(), page.offset).await.map_err(failure)?}),
    ))
}
/// Read one request with a limited receipt. Submission tokens cannot read requests.
pub async fn status(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Response {
    let tenant = tenant(&state, &headers).await?;
    let receipt = credential(&headers, "x-request-receipt")?;
    let request = state
        .db
        .membership_request_status(tenant.community(), id, &digest(&receipt))
        .await
        .map_err(failure)?;
    Ok(Json(json!({"request":request})))
}
/// Review, request a key, submit a proven key, or cancel. No token authorizes approval.
pub async fn transition(
    State(state): State<Arc<AppState>>,
    Path((id, action)): Path<(Uuid, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let input: Transition = serde_json::from_slice(&body)
        .map_err(|_| api_error(StatusCode::BAD_REQUEST, "invalid transition"))?;
    let path = format!("{ROOT}/{id}/{action}");
    let mut key_token = None;
    let (tenant, actor, proof, target) = match action.as_str() {
        "submit-public-key" => {
            let (t, k) = signed(&state, &headers, &path, &body).await?;
            if input
                .target_pubkey
                .as_ref()
                .is_some_and(|target| target != &k)
            {
                return Err(api_error(
                    StatusCode::BAD_REQUEST,
                    "target must equal verified signer",
                ));
            }
            (
                t,
                None,
                Some(digest(&credential(&headers, "x-key-request-token")?)),
                Some(k),
            )
        }
        "cancel" => (
            tenant(&state, &headers).await?,
            None,
            Some(digest(&credential(&headers, "x-request-receipt")?)),
            None,
        ),
        "request-public-key" | "approve" | "reject" => {
            let (t, k) = admin(&state, &headers, &path, &body).await?;
            if action == "request-public-key" {
                key_token = Some(token());
            }
            (t, Some(k), key_token.as_deref().map(digest), None)
        }
        _ => return Err(api_error(StatusCode::NOT_FOUND, "unknown request action")),
    };
    let policy_version = if action == "submit-public-key" {
        accepted_policy(&state, input.policy.as_ref())?
    } else if action == "approve" {
        state
            .config
            .join_policy
            .as_ref()
            .map(|p| p.version.as_str())
    } else {
        None
    };
    let request = state
        .db
        .transition_membership_request(
            tenant.community(),
            id,
            MembershipTransition {
                revision: input.revision,
                action: &action,
                actor: actor.as_deref(),
                credential_hash: proof.as_deref(),
                target: target.as_deref(),
                policy_version,
                roster_signer: &state.relay_keypair.public_key().to_hex(),
            },
        )
        .await
        .map_err(failure)?;
    if action == "approve" {
        if let Some(ref key) = request.target_pubkey {
            let _ = publish_nip43_member_added(&tenant, &state, key).await;
        }
        let _ = repair_membership_roster(&state, &tenant, id).await;
    }
    Ok(Json(
        json!({"request":request,"key_request_token":key_token}),
    ))
}

/// Repair an approval after commit/crash and acknowledge only synchronous Redis acceptance.
/// The original builder, locking and signed roster are reused; client keys never mint a roster.
pub async fn repair_membership_roster(
    state: &Arc<AppState>,
    tenant: &TenantContext,
    id: Uuid,
) -> anyhow::Result<()> {
    publish_nip43_membership_list(tenant, state).await?;
    let events = state
        .db
        .query_events(&buzz_db::event::EventQuery {
            kinds: Some(vec![13534]),
            pubkey: Some(state.relay_keypair.public_key().to_bytes().to_vec()),
            global_only: true,
            limit: Some(1),
            ..buzz_db::event::EventQuery::for_community(tenant.community())
        })
        .await?;
    let stored = events
        .first()
        .ok_or_else(|| anyhow::anyhow!("membership roster missing"))?;
    state
        .pubsub
        .publish_event(tenant, buzz_pubsub::EventTopic::Global, &stored.event)
        .await?;
    state
        .db
        .complete_membership_roster(tenant.community(), id)
        .await?;
    Ok(())
}
