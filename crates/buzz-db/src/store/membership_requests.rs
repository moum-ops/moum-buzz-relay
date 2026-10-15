//! Community-scoped admission requests. Approval and original member insertion commit together.
use crate::{CommunityId, Db, DbError, Result};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::Row as _;
use uuid::Uuid;

/// Public request data: neither receipt nor submission token is returned in a list.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct MembershipRequest {
    /// Id.
    pub id: Uuid,
    /// Mode.
    pub mode: String,
    /// State.
    pub state: String,
    /// Name.
    pub name: String,
    /// Reason.
    pub reason: String,
    /// Contact.
    pub contact: String,
    /// Target pubkey.
    pub target_pubkey: Option<String>,
    /// Revision.
    pub revision: i64,
    /// Created at.
    pub created_at: DateTime<Utc>,
    /// Expires at.
    pub expires_at: DateTime<Utc>,
    /// Key token expires at.
    pub key_token_expires_at: Option<DateTime<Utc>>,
    /// Processed by.
    pub processed_by: Option<String>,
}

/// Validated input, with the optional target derived from authenticated NIP-98 signer.
pub struct MembershipRequestInput<'a> {
    /// Mode.
    pub mode: &'a str,
    /// Name.
    pub name: &'a str,
    /// Reason.
    pub reason: &'a str,
    /// Contact.
    pub contact: &'a str,
    /// Target.
    pub target: Option<&'a str>,
    /// Receipt hash.
    pub receipt_hash: &'a str,
    /// Peer hash.
    pub policy_version: Option<&'a str>,
    /// Hash of the transport peer.
    pub peer_hash: &'a str,
}

/// A verified request transition, separate from the public JSON body.
pub struct MembershipTransition<'a> {
    /// Expected revision.
    pub revision: i64,
    /// Validated action.
    pub action: &'a str,
    /// NIP-98 verified administrative actor, if required.
    pub actor: Option<&'a str>,
    /// Purpose-bound credential hash.
    pub credential_hash: Option<&'a str>,
    /// NIP-98 verified joining key, if submitting.
    pub target: Option<&'a str>,
    /// Relay key responsible for repairing this approval snapshot.
    pub roster_signer: &'a str,
    /// Currently required policy version for approval, or a proven submission version.
    pub policy_version: Option<&'a str>,
}

macro_rules! request_query { ($prefix:literal) => { concat!($prefix, "id,mode,state,name,reason,contact,target_pubkey,revision,created_at,expires_at,key_token_expires_at,processed_by") }; }

fn invalid(message: &str) -> DbError {
    DbError::InvalidData(message.into())
}

impl Db {
    /// Insert one request after distributed, transactionally serialized hourly limits.
    pub async fn create_membership_request(
        &self,
        community: CommunityId,
        input: MembershipRequestInput<'_>,
    ) -> Result<MembershipRequest> {
        let mut tx = self.pool.begin().await?;
        crate::deletion::DeletionStore::new(self.pool.clone())
            .guard_transaction(&mut tx, community)
            .await?;
        let bucket = Utc::now().timestamp() / 3600;
        for (scope, limit) in [("tenant", 100), (input.peer_hash, 10)] {
            let count: i32 = sqlx::query_scalar("INSERT INTO membership_request_rate(community_id,bucket,scope,attempts) VALUES($1,$2,$3,1) ON CONFLICT(community_id,bucket,scope) DO UPDATE SET attempts=membership_request_rate.attempts+1 RETURNING attempts")
                .bind(community.as_uuid()).bind(bucket).bind(scope).fetch_one(&mut *tx).await?;
            if count > limit {
                return Err(invalid("request_rate_limited"));
            }
        }
        let id = Uuid::new_v4();
        let query = request_query!("INSERT INTO membership_requests(community_id,id,mode,name,reason,contact,target_pubkey,receipt_hash,policy_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING ");
        let request = sqlx::query_as::<_, MembershipRequest>(query)
            .bind(community.as_uuid())
            .bind(id)
            .bind(input.mode)
            .bind(input.name)
            .bind(input.reason)
            .bind(input.contact)
            .bind(input.target)
            .bind(input.receipt_hash)
            .bind(input.policy_version)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(request)
    }

    /// Admin list; capped and community-scoped.
    pub async fn list_membership_requests(
        &self,
        community: CommunityId,
        offset: i64,
    ) -> Result<Vec<MembershipRequest>> {
        let query = "SELECT id,mode,state,name,reason,contact,target_pubkey,revision,created_at,expires_at,key_token_expires_at,processed_by FROM membership_requests WHERE community_id=$1 ORDER BY created_at DESC,id DESC LIMIT 200 OFFSET $2";
        Ok(sqlx::query_as(query)
            .bind(community.as_uuid())
            .bind(offset)
            .fetch_all(&self.pool)
            .await?)
    }

    /// Authenticate a request receipt without disclosing whether another request exists.
    pub async fn membership_request_status(
        &self,
        community: CommunityId,
        id: Uuid,
        receipt_hash: &str,
    ) -> Result<MembershipRequest> {
        let query = "SELECT id,mode,state,name,reason,contact,target_pubkey,revision,created_at,expires_at,key_token_expires_at,processed_by FROM membership_requests WHERE community_id=$1 AND id=$2 AND receipt_hash=$3";
        sqlx::query_as(query)
            .bind(community.as_uuid())
            .bind(id)
            .bind(receipt_hash)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| DbError::AccessDenied("invalid request receipt".into()))
    }

    /// Apply a revision-guarded state transition. A verified actor authorizes administrative actions.
    /// The submission token can only submit a key; it cannot register membership.
    pub async fn transition_membership_request(
        &self,
        community: CommunityId,
        id: Uuid,
        transition: MembershipTransition<'_>,
    ) -> Result<MembershipRequest> {
        let MembershipTransition {
            revision,
            action,
            actor,
            credential_hash,
            target,
            policy_version,
            roster_signer,
        } = transition;
        let mut tx = self.pool.begin().await?;
        crate::deletion::DeletionStore::new(self.pool.clone())
            .guard_transaction(&mut tx, community)
            .await?;
        if let Some(actor) = actor {
            let role: Option<String> = sqlx::query_scalar(
                "SELECT role FROM relay_members WHERE community_id=$1 AND pubkey=$2 FOR SHARE",
            )
            .bind(community.as_uuid())
            .bind(actor)
            .fetch_optional(&mut *tx)
            .await?;
            if !matches!(role.as_deref(), Some("owner" | "admin")) {
                return Err(DbError::AccessDenied("owner or admin required".into()));
            }
        }
        let row = sqlx::query("SELECT state,mode,revision,target_pubkey,receipt_hash,key_token_hash,key_token_expires_at,expires_at,policy_version FROM membership_requests WHERE community_id=$1 AND id=$2 FOR UPDATE")
            .bind(community.as_uuid()).bind(id).fetch_optional(&mut *tx).await?
            .ok_or_else(|| DbError::NotFound("request".into()))?;
        let state: String = row.try_get("state")?;
        let mode: String = row.try_get("mode")?;
        let current: i64 = row.try_get("revision")?;
        let original_target: Option<String> = row.try_get("target_pubkey")?;
        let accepted_policy: Option<String> = row.try_get("policy_version")?;
        let receipt: String = row.try_get("receipt_hash")?;
        let key_hash: Option<String> = row.try_get("key_token_hash")?;
        let key_expiry: Option<DateTime<Utc>> = row.try_get("key_token_expires_at")?;
        let expiry: DateTime<Utc> = row.try_get("expires_at")?;
        if action == "cancel" && credential_hash != Some(receipt.as_str()) {
            return Err(DbError::AccessDenied("invalid request receipt".into()));
        }
        if action == "submit-public-key"
            && (credential_hash.is_none()
                || credential_hash != key_hash.as_deref()
                || key_expiry.is_none_or(|t| t <= Utc::now()))
        {
            return Err(DbError::AccessDenied(
                "invalid or expired key request".into(),
            ));
        }
        if action == "approve" && state == "approved" && actor.is_some() {
            let query = "SELECT id,mode,state,name,reason,contact,target_pubkey,revision,created_at,expires_at,key_token_expires_at,processed_by FROM membership_requests WHERE community_id=$1 AND id=$2";
            return Ok(sqlx::query_as(query)
                .bind(community.as_uuid())
                .bind(id)
                .fetch_one(&mut *tx)
                .await?);
        }
        if current != revision {
            return Err(invalid("request_revision_conflict"));
        }
        if expiry <= Utc::now() {
            return Err(invalid("request_expired"));
        }
        let pending = matches!(
            state.as_str(),
            "pending_review" | "awaiting_public_key" | "pending_key_review"
        );
        let next = match action {
            "request-public-key"
                if actor.is_some()
                    && mode == "information"
                    && matches!(
                        state.as_str(),
                        "pending_review" | "awaiting_public_key" | "pending_key_review"
                    ) =>
            {
                "awaiting_public_key"
            }
            "submit-public-key" if state == "awaiting_public_key" && target.is_some() => {
                "pending_key_review"
            }
            "approve"
                if actor.is_some()
                    && (state == "pending_key_review"
                        || (state == "pending_review" && mode == "key"))
                    && original_target.is_some() =>
            {
                "approved"
            }
            "reject" if actor.is_some() && pending => "rejected",
            "cancel" if pending => "cancelled",
            _ => return Err(invalid("invalid_request_transition")),
        };
        if action == "approve" {
            if policy_version.is_some() && accepted_policy.as_deref() != policy_version {
                return Err(invalid("join_policy_changed"));
            }
            super::relay_members::add_relay_member_on(
                &mut tx,
                community,
                original_target
                    .as_deref()
                    .ok_or_else(|| invalid("missing target"))?,
                "member",
                actor,
            )
            .await?;
            if let Some(version) = policy_version {
                sqlx::query("INSERT INTO join_policy_acceptances(community_id,pubkey,policy_version) VALUES($1,$2,$3) ON CONFLICT DO NOTHING").bind(community.as_uuid()).bind(original_target.as_deref()).bind(version).execute(&mut *tx).await?;
            }
        }
        let token = if action == "request-public-key" {
            credential_hash
        } else {
            None
        };
        let submitted = if action == "request-public-key" {
            None
        } else if action == "submit-public-key" {
            target
        } else {
            original_target.as_deref()
        };
        let query = request_query!("UPDATE membership_requests SET state=$3,revision=revision+1,target_pubkey=$4,key_token_hash=$5,key_token_expires_at=CASE WHEN $5::text IS NULL THEN NULL ELSE now()+interval '24 hours' END,processed_by=COALESCE($6,processed_by),roster_pending=($3='approved'),roster_signer_pubkey=CASE WHEN $3='approved' THEN $8 ELSE roster_signer_pubkey END,policy_version=COALESCE($7,policy_version),updated_at=now() WHERE community_id=$1 AND id=$2 RETURNING ");
        let request = sqlx::query_as(query)
            .bind(community.as_uuid())
            .bind(id)
            .bind(next)
            .bind(submitted)
            .bind(token)
            .bind(actor)
            .bind(policy_version)
            .bind(roster_signer)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(request)
    }

    /// Expire unfinished requests and remove personal data after retention, plus old rate buckets.
    pub async fn reap_membership_requests(&self) -> Result<()> {
        sqlx::query("UPDATE membership_requests SET state='expired',revision=revision+1,key_token_hash=NULL,key_token_expires_at=NULL,updated_at=now() WHERE community_write_allowed(community_id) AND expires_at<=now() AND state IN ('pending_review','awaiting_public_key','pending_key_review')").execute(&self.pool).await?;
        sqlx::query("DELETE FROM membership_requests WHERE community_write_allowed(community_id) AND state IN ('approved','rejected','cancelled','expired') AND NOT roster_pending AND updated_at<now()-interval '30 days'").execute(&self.pool).await?;
        sqlx::query("DELETE FROM membership_request_rate WHERE community_write_allowed(community_id) AND bucket < extract(epoch from now())::bigint/3600-24").execute(&self.pool).await?;
        Ok(())
    }

    /// Pending roster repairs survive a process crash between DB commit and Redis publication.
    pub async fn pending_membership_rosters(
        &self,
        signer: &str,
    ) -> Result<Vec<(Uuid, Uuid, String)>> {
        Ok(sqlx::query_as("SELECT r.community_id,r.id,c.host FROM membership_requests r JOIN communities c ON c.id=r.community_id WHERE r.roster_pending AND r.roster_signer_pubkey=$1 AND community_write_allowed(r.community_id) ORDER BY r.updated_at LIMIT 100").bind(signer).fetch_all(&self.pool).await?)
    }

    /// Acknowledge only after publishing the original relay-signed roster.
    pub async fn complete_membership_roster(&self, community: CommunityId, id: Uuid) -> Result<()> {
        sqlx::query("UPDATE membership_requests SET roster_pending=false WHERE community_id=$1 AND id=$2 AND state='approved'").bind(community.as_uuid()).bind(id).execute(&self.pool).await?;
        Ok(())
    }
}
