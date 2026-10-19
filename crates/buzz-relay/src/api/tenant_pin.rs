//! Versioned, fail-closed tenant generation contract for durable coordinators.
//! Old relays have no such routes: a capability read never licenses fallback to
//! legacy /events or /query. Every new use checks the exact signed original UUID
//! while arrival + canonical host locks and original serving lease stay alive.

use std::{sync::Arc, time::Duration};

use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, State},
    http::{HeaderMap, StatusCode},
    response::Json,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use buzz_core::{CommunityId, TenantContext};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    api_error,
    bridge::{self, VerifiedBridgeAuth},
    internal_error,
};
use crate::{
    state::AppState,
    tenant::{bind_community, RelayDoors},
};

/// Wire capability supported by both pin-required routes.
pub const CAPABILITY: &str = "moum.relay-tenant-epoch.v1";

/// Register the unchanged generic bridge plus its opt-in pinned counterparts.
pub fn bridge_routes() -> axum::Router<Arc<AppState>> {
    use axum::routing::{get, post};
    axum::Router::new()
        .route("/events", post(bridge::submit_event))
        .route("/query", post(bridge::query_events))
        .route("/count", post(bridge::count_events))
        .route("/tenant", get(current_tenant))
        .route("/events/tenant/{tenant_id}", post(submit))
        .route("/query/tenant/{tenant_id}", post(query))
}

type Response = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn unavailable() -> (StatusCode, Json<Value>) {
    api_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "tenant pin unavailable; retain original request",
    )
}

fn mismatch() -> (StatusCode, Json<Value>) {
    api_error(StatusCode::CONFLICT, "tenant generation mismatch")
}

fn canonical_id(text: &str) -> Result<CommunityId, (StatusCode, Json<Value>)> {
    let id = Uuid::parse_str(text).map_err(|_| mismatch())?;
    if id.is_nil() || id.to_string() != text {
        return Err(mismatch());
    }
    Ok(CommunityId::from_uuid(id))
}

fn strict_auth(
    headers: &HeaderMap,
    method: &str,
    url: &str,
    body: &[u8],
    expected: Option<CommunityId>,
) -> Result<VerifiedBridgeAuth, (StatusCode, Json<Value>)> {
    // No X-Pubkey/dev fallback, regardless of this deployment's legacy policy.
    let verified =
        bridge::verify_bridge_auth_with_options(headers, method, url, Some(body), true, true)?;
    let encoded = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Nostr "))
        .ok_or_else(|| mismatch())?;
    let raw = STANDARD.decode(encoded).map_err(|_| mismatch())?;
    let event: nostr::Event = serde_json::from_slice(&raw).map_err(|_| mismatch())?;
    // These are the SAME already-verified signed bytes, never request metadata.
    let payload = hex::encode(Sha256::digest(body));
    for (name, value) in [
        ("u", url),
        ("method", method),
        ("payload", payload.as_str()),
    ] {
        let tags: Vec<_> = event
            .tags
            .iter()
            .filter(|t| t.as_slice().first().map(String::as_str) == Some(name))
            .collect();
        if tags.len() != 1 || tags[0].as_slice().len() != 2 || tags[0].as_slice()[1] != value {
            return Err(mismatch());
        }
    }
    if let Some(expected) = expected {
        let tags: Vec<_> = event
            .tags
            .iter()
            .filter(|t| t.as_slice().first().map(String::as_str) == Some("tenant"))
            .collect();
        if tags.len() != 1
            || tags[0].as_slice().len() != 2
            || canonical_id(&tags[0].as_slice()[1])? != expected
        {
            return Err(mismatch());
        }
    }
    Ok(verified)
}

pub(super) fn verify_pinned_auth(
    headers: &HeaderMap,
    method: &str,
    url: &str,
    body: &[u8],
    expected: CommunityId,
) -> Result<VerifiedBridgeAuth, (StatusCode, Json<Value>)> {
    strict_auth(headers, method, url, body, Some(expected))
}

fn arrival(headers: &HeaderMap) -> &str {
    headers
        .get(axum::http::header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
}

fn fallback<'a>(host: &str, doors: &'a RelayDoors) -> Option<&'a str> {
    doors
        .is_door(&buzz_core::tenant::normalize_host(host))
        .then(|| doors.canonical())
}

async fn member(
    state: &AppState,
    tenant: &TenantContext,
    auth: &VerifiedBridgeAuth,
) -> Result<(), (StatusCode, Json<Value>)> {
    // Coordinator signs as the original owner/member, not as an operator or a
    // delegated agent. Reuse durable membership even when legacy is open.
    if !state
        .db
        .is_relay_member(tenant.community(), &auth.pubkey.to_hex())
        .await
        .map_err(|_| internal_error("tenant membership lookup failed"))?
    {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "relay membership required",
        ));
    }
    Ok(())
}

async fn resolve(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<TenantContext, (StatusCode, Json<Value>)> {
    bind_community(&state.db, arrival(headers), &state.config.relay_doors)
        .await
        .map_err(|_| {
            api_error(
                StatusCode::NOT_FOUND,
                "relay: no community is configured for this host",
            )
        })
}

/// Read the current immutable tenant UUID through original NIP-98 + membership.
/// Empty body and its exact signed payload hash are required. The host is the
/// normalized arrival authority (including a configured alias), not another URL.
pub async fn current_tenant(
    State(state): State<Arc<AppState>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if uri.path() != "/tenant" || uri.query().is_some() {
        return Err(mismatch());
    }
    if !body.is_empty() {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "empty GET body required",
        ));
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        // Unlocked lookup is only a candidate for lock ordering. It cannot
        // authorize output: resolve again after community + both host locks.
        let candidate = resolve(&state, &headers).await?;
        let mut pin = state.db.pin_host_mapping(candidate.community(), arrival(&headers), fallback(arrival(&headers), &state.config.relay_doors)).await.map_err(|_| unavailable())?;
        let result = pin.protect(async {
            let tenant = resolve(&state, &headers).await?;
            if tenant.community() != candidate.community() { return Err(mismatch()); }
            let url = bridge::nip98_expected_url(&state.config.relay_url, &tenant, "/tenant");
            let auth = strict_auth(&headers, "GET", &url, &body, None)?;
            bridge::enforce_http_admission(&state, &tenant, &auth.pubkey).await?;
            bridge::check_nip98_replay(&state, &tenant, auth.event_id_bytes).await?;
            member(&state, &tenant, &auth).await?;
            Ok(Json(json!({"tenantId": tenant.community().to_string(), "host": tenant.host(), "capability": CAPABILITY})))
        }).await.map_err(|_| unavailable())?;
        pin.finish().await.map_err(|_| unavailable())?;
        result
    }).await.map_err(|_| unavailable())?
}

async fn pinned(
    state: Arc<AppState>,
    headers: HeaderMap,
    body: Bytes,
    id: String,
    is_query: bool,
    uri: axum::http::Uri,
) -> Response {
    let expected = canonical_id(&id)?;
    let path = format!("/{}/tenant/{id}", if is_query { "query" } else { "events" });
    if uri.path() != path || uri.query().is_some() {
        return Err(mismatch());
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut pin = state
            .db
            .pin_host_mapping(
                expected,
                arrival(&headers),
                fallback(arrival(&headers), &state.config.relay_doors),
            )
            .await
            .map_err(|_| unavailable())?;
        let result = pin
            .protect(async {
                let tenant = resolve(&state, &headers).await?;
                let url = bridge::nip98_expected_url(&state.config.relay_url, &tenant, &path);
                let auth = verify_pinned_auth(&headers, "POST", &url, &body, expected)?;
                member(&state, &tenant, &auth).await?;
                if tenant.community() != expected {
                    return Err(mismatch());
                }
                let serving = buzz_deletion::acquire_serving_write(
                    &state.db,
                    tenant.community(),
                    "tenant_pinned_bridge",
                )
                .await
                .map_err(|_| unavailable())?;
                // The same tenant object is moved into the existing handler; no
                // second resolution or caller-supplied community enters ingest.
                let operation = async {
                    if is_query {
                        bridge::query_events_authed(
                            &state,
                            &tenant,
                            &headers,
                            &body,
                            auth.pubkey,
                            auth.event_id_bytes,
                            auth.signed_created_at,
                        )
                        .await
                    } else {
                        bridge::submit_event_authed(
                            &state,
                            &tenant,
                            &headers,
                            &body,
                            auth.pubkey,
                            auth.event_id_bytes,
                            auth.signed_created_at,
                        )
                        .await
                        .into_response()
                    }
                };
                let response = serving
                    .protect(operation)
                    .await
                    .map_err(|_| unavailable())?;
                serving.finish().await.map_err(|_| unavailable())?;
                let Json(mut value) = response?;
                if is_query {
                    if !value.is_array() {
                        return Err(internal_error("unexpected pinned query response"));
                    }
                    Ok(Json(
                        json!({"tenantId": expected.to_string(), "events": value}),
                    ))
                } else {
                    let fields = value
                        .as_object_mut()
                        .ok_or_else(|| internal_error("unexpected pinned publish response"))?;
                    fields.insert("tenantId".to_string(), json!(expected.to_string()));
                    Ok(Json(value))
                }
            })
            .await
            .map_err(|_| unavailable())?;
        pin.finish().await.map_err(|_| unavailable())?;
        result
    })
    .await
    .map_err(|_| unavailable())?
}

/// Submit through the original ingestion pipeline with a mandatory signed UUID.
pub async fn submit(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    pinned(state, headers, body, id, false, uri).await
}

/// Query through the original filtered reader with a mandatory signed UUID.
pub async fn query(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    pinned(state, headers, body, id, true, uri).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use nostr::{EventBuilder, Keys, Kind, Tag};

    fn signed(
        url: &str,
        method: &str,
        body: &[u8],
        tenants: &[Vec<String>],
        extras: &[Vec<String>],
    ) -> HeaderMap {
        let keys = Keys::generate();
        let mut tags = vec![
            Tag::parse(["u", url]).expect("URL"),
            Tag::parse(["method", method]).expect("method"),
            Tag::parse(["payload", &hex::encode(Sha256::digest(body))]).expect("payload"),
        ];
        tags.extend(
            tenants
                .iter()
                .chain(extras)
                .map(|t| Tag::parse(t.clone()).expect("custom tag")),
        );
        let event = EventBuilder::new(Kind::HttpAuth, "")
            .tags(tags)
            .sign_with_keys(&keys)
            .expect("signed actual NIP98 event");
        let auth = format!(
            "Nostr {}",
            STANDARD.encode(serde_json::to_vec(&event).expect("JSON"))
        );
        let mut headers = HeaderMap::new();
        headers.insert("authorization", auth.parse().expect("header"));
        headers
    }

    #[test]
    fn pinned_auth_accepts_matching_original_uri_uuid_and_payload_for_both_routes() {
        let id = Uuid::from_u128(0xabcd).to_string();
        let tenant = canonical_id(&id).expect("UUID");
        for route in ["events", "query"] {
            let url = format!("https://door.example/{route}/tenant/{id}");
            let headers = signed(
                &url,
                "POST",
                b"[]",
                &[vec!["tenant".into(), id.clone()]],
                &[],
            );
            assert!(verify_pinned_auth(&headers, "POST", &url, b"[]", tenant).is_ok());
            assert!(
                verify_pinned_auth(&headers, "POST", &url, b"[{}]", tenant).is_err(),
                "exact body is signed"
            );
            assert!(
                verify_pinned_auth(
                    &headers,
                    "POST",
                    &url.replace("door.example", "neighbor.example"),
                    b"[]",
                    tenant
                )
                .is_err(),
                "exact origin is signed"
            );
            assert!(
                verify_pinned_auth(
                    &headers,
                    "POST",
                    &url,
                    b"[]",
                    CommunityId::from_uuid(Uuid::new_v4())
                )
                .is_err(),
                "recreated tenant is refused"
            );
        }
        let headers = signed("https://door.example/tenant", "GET", b"", &[], &[]);
        assert!(strict_auth(&headers, "GET", "https://door.example/tenant", b"", None).is_ok());
    }

    #[test]
    fn tenant_tag_is_mandatory_unique_exact_and_canonical_no_dev_fallback() {
        let id = Uuid::from_u128(0xabcd).to_string();
        let tenant = canonical_id(&id).expect("UUID");
        let url = format!("https://door.example/events/tenant/{id}");
        for tags in [
            vec![],
            vec![
                vec!["tenant".into(), id.clone()],
                vec!["tenant".into(), id.clone()],
            ],
            vec![vec!["tenant".into(), id.to_uppercase()]],
            vec![vec!["tenant".into(), id.clone(), "extra".into()]],
        ] {
            let headers = signed(&url, "POST", b"[]", &tags, &[]);
            assert!(verify_pinned_auth(&headers, "POST", &url, b"[]", tenant).is_err());
        }
        let headers = signed(
            &url,
            "POST",
            b"[]",
            &[vec!["tenant".into(), id.clone()]],
            &[vec!["payload".into(), hex::encode(Sha256::digest(b"[]"))]],
        );
        assert!(
            verify_pinned_auth(&headers, "POST", &url, b"[]", tenant).is_err(),
            "ambiguous duplicate payload cannot be accepted"
        );
        let mut headers = HeaderMap::new();
        headers.insert("x-pubkey", "00".repeat(32).parse().expect("header"));
        assert_eq!(
            verify_pinned_auth(&headers, "POST", &url, b"[]", tenant)
                .expect_err("no legacy fallback")
                .0,
            StatusCode::UNAUTHORIZED
        );
        assert!(canonical_id(&Uuid::nil().to_string()).is_err());
    }
}

#[cfg(test)]
mod postgres_tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::Request,
    };
    use nostr::{Event, EventBuilder, Keys, Kind, Tag};
    use sqlx::postgres::PgPoolOptions;
    use tower::ServiceExt;

    // Explicit isolated schema + Redis only. No default database, .env read,
    // running relay, key file or test-only authentication bypass is used.
    async fn fixture() -> (Arc<AppState>, Keys, String) {
        let database = std::env::var("BUZZ_TENANT_PIN_TEST_DATABASE_URL")
            .expect("explicit isolated schema-ready database");
        let redis =
            std::env::var("BUZZ_TENANT_PIN_TEST_REDIS_URL").expect("explicit owned Redis fixture");
        let host = format!("tenant-pin-{}.example", Uuid::new_v4().simple());
        let owner = Keys::generate();
        let mut config = crate::config::Config::from_env().expect("test configuration");
        config.database_url = database.clone();
        config.redis_url = redis.clone();
        config.relay_url = format!("wss://{host}");
        config.relay_doors = RelayDoors::default();
        config.require_auth_token = true;
        config.require_relay_membership = true;
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database)
            .await
            .expect("owned database");
        let db = buzz_db::Db::from_pool(pool.clone());
        db.create_community_with_owner(&host, &owner.public_key().to_hex())
            .await
            .expect("normal production owner registration");
        let redis_pool = deadpool_redis::Config::from_url(&redis)
            .create_pool(Some(deadpool_redis::Runtime::Tokio1))
            .expect("Redis pool");
        let pubsub = Arc::new(
            buzz_pubsub::PubSubManager::new(&redis, redis_pool.clone())
                .await
                .expect("real owned Redis"),
        );
        let audit = buzz_audit::AuditService::new(pool.clone());
        let auth = buzz_auth::AuthService::new(config.auth.clone());
        let search = buzz_search::SearchService::new(pool);
        let engine = Arc::new(buzz_workflow::WorkflowEngine::new(
            db.clone(),
            buzz_workflow::WorkflowConfig::default(),
        ));
        let media = buzz_media::MediaStorage::new(&config.media).expect("test media configuration");
        let (state, _audit_shutdown) = AppState::new(
            config,
            db,
            redis_pool,
            audit,
            pubsub,
            auth,
            search,
            engine,
            Keys::generate(),
            media,
        );
        (Arc::new(state), owner, host)
    }

    fn request(
        owner: &Keys,
        host: &str,
        method: &str,
        path: &str,
        body: &[u8],
        tenant: Option<&str>,
    ) -> Request<Body> {
        let url = format!("https://{host}{path}");
        let mut tags = vec![
            Tag::parse(["u", url.as_str()]).expect("URL"),
            Tag::parse(["method", method]).expect("method"),
            Tag::parse(["payload", hex::encode(Sha256::digest(body)).as_str()]).expect("body"),
            Tag::parse(["client-nonce", Uuid::new_v4().to_string().as_str()]).expect("fresh auth"),
        ];
        if let Some(id) = tenant {
            tags.push(Tag::parse(["tenant", id]).expect("tenant"));
        }
        let event = EventBuilder::new(Kind::HttpAuth, "")
            .tags(tags)
            .sign_with_keys(owner)
            .expect("actual owner signature");
        let auth = format!(
            "Nostr {}",
            STANDARD.encode(serde_json::to_vec(&event).expect("auth JSON"))
        );
        Request::builder()
            .method(method)
            .uri(path)
            .header("host", host)
            .header("authorization", auth)
            .body(Body::from(body.to_vec()))
            .expect("HTTP request")
    }

    async fn exchange(state: Arc<AppState>, request: Request<Body>) -> (StatusCode, Value) {
        let response = crate::router::build_router(state)
            .oneshot(request)
            .await
            .expect("real router");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("bounded response");
        (
            status,
            serde_json::from_slice(&bytes).expect("JSON response"),
        )
    }

    fn profile(owner: &Keys) -> Event {
        EventBuilder::new(Kind::Metadata, r#"{"name":"owned-tenant-pin-fixture"}"#)
            .sign_with_keys(owner)
            .expect("signed profile")
    }

    #[tokio::test]
    #[ignore = "requires Postgres and Redis"]
    async fn native_router_pins_owner_tenant_publish_and_readback_with_legacy_positive() {
        let (state, owner, host) = fixture().await;
        let (status, metadata) = exchange(
            state.clone(),
            request(&owner, &host, "GET", "/tenant", b"", None),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(metadata["host"], host);
        assert_eq!(metadata["capability"], CAPABILITY);
        let id = metadata["tenantId"].as_str().expect("UUID");
        let event = profile(&owner);
        let body = serde_json::to_vec(&event).expect("event");
        let path = format!("/events/tenant/{id}");
        let (status, ack) = exchange(
            state.clone(),
            request(&owner, &host, "POST", &path, &body, Some(id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ack["tenantId"], id);
        assert_eq!(ack["event_id"], event.id.to_hex());
        assert_eq!(ack["accepted"], true);
        let filter =
            serde_json::to_vec(&json!([{"ids":[event.id.to_hex()],"kinds":[0]}])).expect("filter");
        let path = format!("/query/tenant/{id}");
        let (status, ack) = exchange(
            state.clone(),
            request(&owner, &host, "POST", &path, &filter, Some(id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ack["tenantId"], id);
        assert!(ack["events"]
            .as_array()
            .expect("original filtered response")
            .iter()
            .any(|e| e["id"] == event.id.to_hex()));
        // Compatibility is independently positive: no tenant tag required on
        // the unchanged legacy route for existing clients/sprig agents.
        let (status, ack) = exchange(
            state.clone(),
            request(&owner, &host, "POST", "/events", &body, None),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ack["accepted"], true);
        assert!(ack.get("tenantId").is_none());
    }

    #[tokio::test]
    #[ignore = "requires Postgres and Redis"]
    async fn native_router_wrong_generation_missing_tag_outsider_and_wrong_body_have_no_event_effect(
    ) {
        let (state, owner, host) = fixture().await;
        let original = state
            .db
            .lookup_community_by_host(&host)
            .await
            .expect("lookup")
            .expect("original tenant");
        let id = original.id.to_string();
        let other = Uuid::new_v4().to_string();
        let event = profile(&owner);
        let body = serde_json::to_vec(&event).expect("event");
        for (path, tenant) in [
            (format!("/events/tenant/{other}"), Some(other.as_str())),
            (format!("/events/tenant/{id}"), Some(other.as_str())),
            (format!("/events/tenant/{id}"), None),
        ] {
            let (status, _) = exchange(
                state.clone(),
                request(&owner, &host, "POST", &path, &body, tenant),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT);
        }
        let outsider = Keys::generate();
        let path = format!("/events/tenant/{id}");
        let (status, _) = exchange(
            state.clone(),
            request(&outsider, &host, "POST", &path, &body, Some(&id)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let mut altered = request(&owner, &host, "POST", &path, &body, Some(&id));
        *altered.body_mut() = Body::from(b"{}".to_vec());
        let (status, _) = exchange(state.clone(), altered).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let filter =
            serde_json::to_vec(&json!([{"ids":[event.id.to_hex()],"kinds":[0]}])).expect("filter");
        let path = format!("/query/tenant/{id}");
        let (status, ack) = exchange(
            state,
            request(&owner, &host, "POST", &path, &filter, Some(&id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ack["tenantId"], id);
        assert_eq!(ack["events"], json!([]));
    }
    #[tokio::test]
    #[ignore = "requires Postgres and Redis"]
    async fn native_original_channel_duplicate_reads_back_then_delete_tombstone_blocks_late_9007() {
        let (state, owner, host) = fixture().await;
        let tenant = state
            .db
            .lookup_community_by_host(&host)
            .await
            .expect("lookup")
            .expect("tenant")
            .id;
        let id = tenant.to_string();
        let channel = Uuid::new_v4();
        let event = EventBuilder::new(Kind::Custom(9007), "")
            .tags([
                Tag::parse(["h", channel.to_string().as_str()]).expect("h"),
                Tag::parse(["name", "owned-tenant-pin-channel"]).expect("name"),
            ])
            .sign_with_keys(&owner)
            .expect("immutable original 9007");
        let body = serde_json::to_vec(&event).expect("event");
        let path = format!("/events/tenant/{id}");
        let (status, ack) = exchange(
            state.clone(),
            request(&owner, &host, "POST", &path, &body, Some(&id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ack["accepted"], true);
        let (status, duplicate) = exchange(
            state.clone(),
            request(&owner, &host, "POST", &path, &body, Some(&id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(duplicate["event_id"], event.id.to_hex());
        assert_eq!(duplicate["tenantId"], id);
        assert_eq!(duplicate["accepted"], false);
        assert!(duplicate["message"]
            .as_str()
            .expect("duplicate reason")
            .starts_with("duplicate:"));
        let filter = serde_json::to_vec(
            &json!([{"ids":[event.id.to_hex()],"kinds":[9007],"#h":[channel.to_string()]}]),
        )
        .expect("filter");
        let query_path = format!("/query/tenant/{id}");
        let (status, readback) = exchange(
            state.clone(),
            request(&owner, &host, "POST", &query_path, &filter, Some(&id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(readback["tenantId"], id);
        assert!(
            readback["events"]
                .as_array()
                .expect("events")
                .iter()
                .any(|e| e["id"] == event.id.to_hex()),
            "duplicate is not completion evidence without original same-tenant event"
        );
        let delete = EventBuilder::new(Kind::Custom(9008), "")
            .tags([Tag::parse(["h", channel.to_string().as_str()]).expect("h")])
            .sign_with_keys(&owner)
            .expect("ordinary product deletion event");
        let (status, ack) = exchange(
            state.clone(),
            request(
                &owner,
                &host,
                "POST",
                &path,
                &serde_json::to_vec(&delete).expect("delete"),
                Some(&id),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ack["accepted"], true);
        assert!(
            state.db.get_channel(tenant, channel).await.is_err(),
            "must observe actual product tombstone, not trust accepted alone"
        );
        let (status, late) = exchange(
            state.clone(),
            request(&owner, &host, "POST", &path, &body, Some(&id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(late["accepted"], false);
        assert!(
            state.db.get_channel(tenant, channel).await.is_err(),
            "same UUID remains tombstoned after exact old signed event arrives"
        );
    }
}
