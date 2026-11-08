//! Channel lifecycle and metadata persistence.
//!
//! Channels have two visibility modes:
//! - `open`: searchable, anyone can join
//! - `private`: hidden, invite-only

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::error::{DbError, Result};
use crate::Db;
use buzz_core::CommunityId;
use buzz_datastore_tracing::datastore_span;

// Re-export the canonical enum definitions from buzz-core.
// These live in core (zero I/O deps) so the SDK can share them
// without pulling in sqlx/tokio.
pub use buzz_core::channel::{ChannelType, ChannelVisibility, MemberRole};

// Keep the established channel module paths compatible while membership SQL
// and invariants live in their dedicated store module.
pub use crate::channel_members::{
    add_member, get_accessible_channel_ids, get_accessible_channels, get_bot_members,
    get_member_count, get_member_counts_bulk, get_member_role, get_members, get_members_bulk,
    get_users_bulk, is_member, list_large_channel_rosters_needing_reconciliation,
    lock_member_snapshot, membership_pairs, remove_member, verify_channel_roster_fence_behavior,
    verify_channel_roster_fence_catalog, AccessibleChannel, BotChannelEntry, BotMemberRecord,
    LargeChannelRoster, LockedMemberSnapshot, MemberRecord, UserRecord,
};

/// A channel row as returned from the database.
#[derive(Debug, Clone)]
pub struct ChannelRecord {
    /// Unique channel identifier.
    pub id: Uuid,
    /// Human-readable channel name.
    pub name: String,
    /// Channel type string (e.g. `"stream"`, `"forum"`, `"dm"`).
    pub channel_type: String,
    /// Visibility string (`"open"` or `"private"`).
    pub visibility: String,
    /// Optional channel description.
    pub description: Option<String>,
    /// Optional canvas (rich document) content.
    pub canvas: Option<String>,
    /// Compressed public key bytes of the channel creator.
    pub created_by: Vec<u8>,
    /// When the channel was created.
    pub created_at: DateTime<Utc>,
    /// When the channel was last updated.
    pub updated_at: DateTime<Utc>,
    /// When the channel was archived, if applicable.
    pub archived_at: Option<DateTime<Utc>>,
    /// When the channel was soft-deleted, if applicable.
    pub deleted_at: Option<DateTime<Utc>>,
    /// NIP-29 group ID for external Nostr clients.
    pub nip29_group_id: Option<String>,
    /// Whether posts must be associated with a topic.
    pub topic_required: bool,
    /// Optional cap on the number of members.
    pub max_members: Option<i32>,
    /// Current channel topic (short, visible in header).
    pub topic: Option<String>,
    /// Compressed public key bytes of the user who last set the topic.
    pub topic_set_by: Option<Vec<u8>>,
    /// When the topic was last set.
    pub topic_set_at: Option<DateTime<Utc>>,
    /// Channel purpose / description of intent.
    pub purpose: Option<String>,
    /// Compressed public key bytes of the user who last set the purpose.
    pub purpose_set_by: Option<Vec<u8>>,
    /// When the purpose was last set.
    pub purpose_set_at: Option<DateTime<Utc>>,
    /// TTL in seconds for ephemeral channels. `None` means permanent.
    pub ttl_seconds: Option<i32>,
    /// Deadline by which a new message must arrive or the channel is auto-archived.
    pub ttl_deadline: Option<DateTime<Utc>>,
}

/// Creates a new channel, bootstraps the creator as owner, and returns the record.
#[allow(clippy::too_many_arguments)]
pub async fn create_channel(
    pool: &PgPool,
    community_id: CommunityId,
    name: &str,
    channel_type: ChannelType,
    visibility: ChannelVisibility,
    description: Option<&str>,
    created_by: &[u8],
    ttl_seconds: Option<i32>,
) -> Result<ChannelRecord> {
    if created_by.len() != 32 {
        return Err(DbError::InvalidData(format!(
            "pubkey must be 32 bytes, got {}",
            created_by.len()
        )));
    }

    let name = buzz_core::channel::canonical_channel_name(name);
    if name.trim().is_empty() {
        return Err(DbError::InvalidData("channel name is required".into()));
    }

    let id = Uuid::new_v4();

    let mut tx = pool.begin().await?;

    sqlx::query(
        r#"
        INSERT INTO channels (id, community_id, name, channel_type, visibility, description, created_by, ttl_seconds, ttl_deadline)
        VALUES ($1, $2, $3, $4::channel_type, $5::channel_visibility, $6, $7, $8,
                CASE WHEN $8 IS NOT NULL THEN NOW() + ($8 || ' seconds')::interval ELSE NULL END)
        "#,
    )
    .bind(id)
    .bind(community_id.as_uuid())
    .bind(name)
    .bind(channel_type.as_str())
    .bind(visibility.as_str())
    .bind(description)
    .bind(created_by)
    .bind(ttl_seconds)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO channel_members (community_id, channel_id, pubkey, role, invited_by)
        VALUES ($1, $2, $3, 'owner', $4)
        ON CONFLICT (community_id, channel_id, pubkey) DO UPDATE SET
            removed_at = NULL,
            removed_by = NULL,
            role = EXCLUDED.role
        "#,
    )
    .bind(community_id.as_uuid())
    .bind(id)
    .bind(created_by)
    .bind(created_by)
    .execute(&mut *tx)
    .await?;

    let row = sqlx::query(
        r#"
        SELECT id, name, channel_type::text AS channel_type, visibility::text AS visibility,
               description, canvas,
               created_by, created_at, updated_at, archived_at, deleted_at,
               nip29_group_id, topic_required, max_members,
               topic, topic_set_by, topic_set_at,
               purpose, purpose_set_by, purpose_set_at,
               ttl_seconds, ttl_deadline
        FROM channels WHERE community_id = $1 AND id = $2
        "#,
    )
    .bind(community_id.as_uuid())
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;

    let record = row_to_channel_record(row)?;
    tx.commit().await?;
    Ok(record)
}

/// Creates a channel with a client-supplied UUID (idempotent via ON CONFLICT DO NOTHING).
///
/// Returns `(record, true)` if the channel was newly created, or `(record, false)` if a
/// channel with `channel_id` already exists (duplicate — caller should reject the event).
#[allow(clippy::too_many_arguments)]
pub async fn create_channel_with_id(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
    name: &str,
    channel_type: ChannelType,
    visibility: ChannelVisibility,
    description: Option<&str>,
    created_by: &[u8],
    ttl_seconds: Option<i32>,
) -> Result<(ChannelRecord, bool)> {
    if created_by.len() != 32 {
        return Err(DbError::InvalidData(format!(
            "pubkey must be 32 bytes, got {}",
            created_by.len()
        )));
    }

    if channel_id.is_nil() {
        return Err(DbError::InvalidData(
            "channel_id must not be nil (reserved for global fan-out)".into(),
        ));
    }

    let name = buzz_core::channel::canonical_channel_name(name);
    if name.trim().is_empty() {
        return Err(DbError::InvalidData("channel name is required".into()));
    }

    let mut tx = pool.begin().await?;

    let rows_affected = sqlx::query(
        r#"
        INSERT INTO channels (id, community_id, name, channel_type, visibility, description, created_by, ttl_seconds, ttl_deadline)
        VALUES ($1, $2, $3, $4::channel_type, $5::channel_visibility, $6, $7, $8,
                CASE WHEN $8 IS NOT NULL THEN NOW() + ($8 || ' seconds')::interval ELSE NULL END)
        ON CONFLICT (community_id, id) DO NOTHING
        "#,
    )
    .bind(channel_id)
    .bind(community_id.as_uuid())
    .bind(name)
    .bind(channel_type.as_str())
    .bind(visibility.as_str())
    .bind(description)
    .bind(created_by)
    .bind(ttl_seconds)
    .execute(&mut *tx)
    .await?
    .rows_affected();

    let was_created = rows_affected > 0;

    if was_created {
        // Bootstrap the creator as owner.
        sqlx::query(
            r#"
            INSERT INTO channel_members (community_id, channel_id, pubkey, role, invited_by)
            VALUES ($1, $2, $3, 'owner', $4)
            ON CONFLICT (community_id, channel_id, pubkey) DO UPDATE SET
                removed_at = NULL,
                removed_by = NULL,
                role = EXCLUDED.role
            "#,
        )
        .bind(community_id.as_uuid())
        .bind(channel_id)
        .bind(created_by)
        .bind(created_by)
        .execute(&mut *tx)
        .await?;
    }

    let row = sqlx::query(
        r#"
        SELECT id, name, channel_type::text AS channel_type, visibility::text AS visibility,
               description, canvas,
               created_by, created_at, updated_at, archived_at, deleted_at,
               nip29_group_id, topic_required, max_members,
               topic, topic_set_by, topic_set_at,
               purpose, purpose_set_by, purpose_set_at,
               ttl_seconds, ttl_deadline
        FROM channels WHERE community_id = $1 AND id = $2
        "#,
    )
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .fetch_one(&mut *tx)
    .await?;

    let record = row_to_channel_record(row)?;
    tx.commit().await?;
    Ok((record, was_created))
}

/// Fetches a channel record by `(community_id, id)`. Returns `ChannelNotFound` if missing or deleted.
pub async fn get_channel(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
) -> Result<ChannelRecord> {
    let mut connection = pool.acquire().await?;
    get_channel_on_connection(&mut connection, community_id, channel_id).await
}

async fn get_channel_on_connection(
    connection: &mut PgConnection,
    community_id: CommunityId,
    channel_id: Uuid,
) -> Result<ChannelRecord> {
    let row = sqlx::query(
        r#"
        SELECT id, name, channel_type::text AS channel_type, visibility::text AS visibility,
               description, canvas,
               created_by, created_at, updated_at, archived_at, deleted_at,
               nip29_group_id, topic_required, max_members,
               topic, topic_set_by, topic_set_at,
               purpose, purpose_set_by, purpose_set_at,
               ttl_seconds, ttl_deadline
        FROM channels WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL
        "#,
    )
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .fetch_optional(connection)
    .await?
    .ok_or(DbError::ChannelNotFound(channel_id))?;

    row_to_channel_record(row)
}

/// Returns the canvas content for a channel, if any.
pub async fn get_canvas(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
) -> Result<Option<String>> {
    let row = sqlx::query(
        "SELECT canvas FROM channels WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL",
    )
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .fetch_optional(pool)
    .await?
    .ok_or(DbError::ChannelNotFound(channel_id))?;
    Ok(row.try_get("canvas")?)
}

/// Sets or clears the canvas content for a channel.
pub async fn set_canvas(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
    canvas: Option<&str>,
) -> Result<()> {
    let rows = sqlx::query(
        "UPDATE channels SET canvas = $1 WHERE community_id = $2 AND id = $3 AND deleted_at IS NULL",
    )
        .bind(canvas)
        .bind(community_id.as_uuid())
        .bind(channel_id)
        .execute(pool)
        .await?;
    if rows.rows_affected() == 0 {
        return Err(DbError::ChannelNotFound(channel_id));
    }
    Ok(())
}

/// Lists channels in a community, optionally filtered by visibility string.
pub async fn list_channels(
    pool: &PgPool,
    community_id: CommunityId,
    visibility: Option<&str>,
) -> Result<Vec<ChannelRecord>> {
    let rows = if let Some(vis) = visibility {
        sqlx::query(
            r#"
            SELECT id, name, channel_type::text AS channel_type, visibility::text AS visibility,
                   description, canvas,
                   created_by, created_at, updated_at, archived_at, deleted_at,
                   nip29_group_id, topic_required, max_members,
                   topic, topic_set_by, topic_set_at,
                   purpose, purpose_set_by, purpose_set_at,
                   ttl_seconds, ttl_deadline
            FROM channels
            WHERE community_id = $1 AND deleted_at IS NULL AND visibility::text = $2
            ORDER BY created_at DESC
            LIMIT 1000
            "#,
        )
        .bind(community_id.as_uuid())
        .bind(vis)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query(
            r#"
            SELECT id, name, channel_type::text AS channel_type, visibility::text AS visibility,
                   description, canvas,
                   created_by, created_at, updated_at, archived_at, deleted_at,
                   nip29_group_id, topic_required, max_members,
                   topic, topic_set_by, topic_set_at,
                   purpose, purpose_set_by, purpose_set_at,
                   ttl_seconds, ttl_deadline
            FROM channels
            WHERE community_id = $1 AND deleted_at IS NULL
            ORDER BY created_at DESC
            LIMIT 1000
            "#,
        )
        .bind(community_id.as_uuid())
        .fetch_all(pool)
        .await?
    };

    rows.into_iter().map(row_to_channel_record).collect()
}

/// A channel archived by the ephemeral-channel reaper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReapedEphemeralChannel {
    /// Community that owns the archived channel.
    pub community_id: CommunityId,
    /// Normalized host mapped to that community.
    pub host: String,
    /// Archived channel UUID.
    pub channel_id: Uuid,
}

pub(crate) fn row_to_channel_record(row: sqlx::postgres::PgRow) -> Result<ChannelRecord> {
    let id: Uuid = row.try_get("id")?;
    let topic_required: bool = row.try_get("topic_required")?;

    // topic/purpose fields are new — use try_get and fall back to None if the
    // column is absent (e.g. queries that don't SELECT these columns yet).
    let topic: Option<String> = row.try_get("topic").unwrap_or(None);
    let topic_set_by: Option<Vec<u8>> = row.try_get("topic_set_by").unwrap_or(None);
    let topic_set_at: Option<DateTime<Utc>> = row.try_get("topic_set_at").unwrap_or(None);
    let purpose: Option<String> = row.try_get("purpose").unwrap_or(None);
    let purpose_set_by: Option<Vec<u8>> = row.try_get("purpose_set_by").unwrap_or(None);
    let purpose_set_at: Option<DateTime<Utc>> = row.try_get("purpose_set_at").unwrap_or(None);
    let ttl_seconds: Option<i32> = row.try_get("ttl_seconds").unwrap_or(None);
    let ttl_deadline: Option<DateTime<Utc>> = row.try_get("ttl_deadline").unwrap_or(None);

    Ok(ChannelRecord {
        id,
        name: row.try_get("name")?,
        channel_type: row.try_get("channel_type")?,
        visibility: row.try_get("visibility")?,
        description: row.try_get("description")?,
        canvas: row.try_get("canvas")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        archived_at: row.try_get("archived_at")?,
        deleted_at: row.try_get("deleted_at")?,
        nip29_group_id: row.try_get("nip29_group_id")?,
        topic_required,
        max_members: row.try_get("max_members")?,
        topic,
        topic_set_by,
        topic_set_at,
        purpose,
        purpose_set_by,
        purpose_set_at,
        ttl_seconds,
        ttl_deadline,
    })
}

/// Partial update for channel metadata. Every field is `None` to leave the
/// column unchanged.
#[derive(Default)]
pub struct ChannelUpdate {
    /// New channel name, or `None` to leave unchanged.
    pub name: Option<String>,
    /// New channel description, or `None` to leave unchanged.
    pub description: Option<String>,
    /// New visibility (`"open"`/`"private"`), or `None` to leave unchanged.
    pub visibility: Option<String>,
    /// TTL change: outer `None` leaves it unchanged, `Some(None)` clears the
    /// ephemeral TTL (channel becomes permanent), `Some(Some(secs))` sets it.
    /// On any change the `ttl_deadline` is reset to `NOW() + ttl_seconds`.
    pub ttl_seconds: Option<Option<i32>>,
}

/// Updates channel metadata dynamically.
///
/// At least one field must be provided; returns `InvalidData` otherwise.
/// Returns the updated `ChannelRecord` on success.
pub async fn update_channel(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
    mut updates: ChannelUpdate,
) -> Result<ChannelRecord> {
    if updates.name.is_none()
        && updates.description.is_none()
        && updates.visibility.is_none()
        && updates.ttl_seconds.is_none()
    {
        return Err(DbError::InvalidData(
            "at least one field must be provided for update".to_string(),
        ));
    }

    if let Some(name) = updates.name.as_mut() {
        *name = buzz_core::channel::canonical_channel_name(name).to_owned();
        if name.is_empty() {
            return Err(DbError::InvalidData("channel name is required".into()));
        }
    }

    // Build SET clause dynamically — only include fields that are provided.
    // Track parameter index for positional placeholders.
    let mut set_parts: Vec<String> = Vec::new();
    let mut param_idx: usize = 1;
    if updates.name.is_some() {
        set_parts.push(format!("name = ${param_idx}"));
        param_idx += 1;
    }
    if updates.description.is_some() {
        set_parts.push(format!("description = ${param_idx}"));
        param_idx += 1;
    }
    if updates.visibility.is_some() {
        set_parts.push(format!("visibility = ${param_idx}::channel_visibility"));
        param_idx += 1;
    }
    if let Some(ref ttl) = updates.ttl_seconds {
        // Set ttl_seconds, then reset the deadline from now (or clear both).
        set_parts.push(format!("ttl_seconds = ${param_idx}"));
        param_idx += 1;
        match ttl {
            Some(_) => set_parts.push(format!(
                "ttl_deadline = NOW() + (${} || ' seconds')::interval",
                param_idx - 1
            )),
            None => set_parts.push("ttl_deadline = NULL".to_string()),
        }
    }
    let channel_param_idx = param_idx + 1;
    let sql = format!(
        "UPDATE channels SET {}, updated_at = NOW() WHERE community_id = ${param_idx} AND id = ${channel_param_idx} AND deleted_at IS NULL",
        set_parts.join(", ")
    );

    let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
    if let Some(ref name) = updates.name {
        q = q.bind(name);
    }
    if let Some(ref desc) = updates.description {
        q = q.bind(desc);
    }
    if let Some(ref vis) = updates.visibility {
        q = q.bind(vis);
    }
    if let Some(ref ttl) = updates.ttl_seconds {
        q = q.bind(*ttl);
    }
    q = q.bind(community_id.as_uuid());
    q = q.bind(channel_id);

    // T1a repair: a TTL change can flip this channel's event-trigger fast
    // path (migration 0024 reads ttl_seconds under a SHARED per-channel
    // advisory lock). Take the same key EXCLUSIVE before the UPDATE so a
    // concurrent event either sees the committed TTL or strictly precedes
    // this transition — whose own deadline reset is then the latest word.
    // Non-TTL updates don't touch the fast path and skip the lock.
    if updates.ttl_seconds.is_some() {
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!(
                "buzz_channel_ttl:{}:{}",
                community_id.as_uuid(),
                channel_id
            ))
            .execute(&mut *tx)
            .await?;
        let result = q.execute(&mut *tx).await?;
        if result.rows_affected() == 0 {
            return Err(DbError::ChannelNotFound(channel_id));
        }
        tx.commit().await?;
    } else {
        let result = q.execute(pool).await?;
        if result.rows_affected() == 0 {
            return Err(DbError::ChannelNotFound(channel_id));
        }
    }

    get_channel(pool, community_id, channel_id).await
}

/// Sets the topic for a channel, recording who set it and when.
pub async fn set_topic(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
    topic: &str,
    set_by: &[u8],
) -> Result<()> {
    let result = sqlx::query(
        "UPDATE channels SET topic = $1, topic_set_by = $2, topic_set_at = NOW() \
         WHERE community_id = $3 AND id = $4 AND deleted_at IS NULL",
    )
    .bind(topic)
    .bind(set_by)
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .execute(pool)
    .await?;
    if result.rows_affected() == 0 {
        return Err(DbError::ChannelNotFound(channel_id));
    }
    Ok(())
}

/// Sets the purpose for a channel, recording who set it and when.
pub async fn set_purpose(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
    purpose: &str,
    set_by: &[u8],
) -> Result<()> {
    let result = sqlx::query(
        "UPDATE channels SET purpose = $1, purpose_set_by = $2, purpose_set_at = NOW() \
         WHERE community_id = $3 AND id = $4 AND deleted_at IS NULL",
    )
    .bind(purpose)
    .bind(set_by)
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .execute(pool)
    .await?;
    if result.rows_affected() == 0 {
        return Err(DbError::ChannelNotFound(channel_id));
    }
    Ok(())
}

/// Archives a channel.
///
/// Returns `AccessDenied` if the channel is already archived.
/// Returns `ChannelNotFound` if the channel does not exist or is deleted.
pub async fn archive_channel(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
) -> Result<()> {
    // First check: does the channel exist and what is its state?
    let row = sqlx::query(
        "SELECT archived_at FROM channels WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL",
    )
        .bind(community_id.as_uuid())
        .bind(channel_id)
        .fetch_optional(pool)
        .await?;

    match row {
        None => return Err(DbError::ChannelNotFound(channel_id)),
        Some(r) => {
            let archived_at: Option<DateTime<Utc>> = r.try_get("archived_at")?;
            if archived_at.is_some() {
                return Err(DbError::AccessDenied(
                    "channel is already archived".to_string(),
                ));
            }
        }
    }

    sqlx::query(
        "UPDATE channels SET archived_at = NOW() \
         WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL AND archived_at IS NULL",
    )
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .execute(pool)
    .await?;

    Ok(())
}

/// Unarchives a channel.
///
/// Returns `AccessDenied` if the channel is not currently archived.
/// Returns `ChannelNotFound` if the channel does not exist or is deleted.
pub async fn unarchive_channel(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
) -> Result<()> {
    // First check: does the channel exist and what is its state?
    let row = sqlx::query(
        "SELECT archived_at FROM channels WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL",
    )
        .bind(community_id.as_uuid())
        .bind(channel_id)
        .fetch_optional(pool)
        .await?;

    match row {
        None => return Err(DbError::ChannelNotFound(channel_id)),
        Some(r) => {
            let archived_at: Option<DateTime<Utc>> = r.try_get("archived_at")?;
            if archived_at.is_none() {
                return Err(DbError::AccessDenied("channel is not archived".to_string()));
            }
        }
    }

    sqlx::query(
        "UPDATE channels SET archived_at = NULL, \
             ttl_deadline = CASE \
                 WHEN ttl_seconds IS NOT NULL THEN NOW() + (ttl_seconds || ' seconds')::interval \
                 ELSE ttl_deadline \
             END \
         WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL AND archived_at IS NOT NULL",
    )
    .bind(community_id.as_uuid())
    .bind(channel_id)
    .execute(pool)
    .await?;

    Ok(())
}

/// Soft-delete a channel by setting `deleted_at = NOW()`.
///
/// Returns `Ok(true)` if the channel was deleted, `Ok(false)` if already
/// deleted or not found.
pub async fn soft_delete_channel(
    pool: &PgPool,
    community_id: CommunityId,
    channel_id: Uuid,
) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE channels SET deleted_at = NOW() WHERE community_id = $1 AND id = $2 AND deleted_at IS NULL",
    )
            .bind(community_id.as_uuid())
            .bind(channel_id)
            .execute(pool)
            .await?;

    Ok(result.rows_affected() > 0)
}

/// Archive ephemeral channels whose TTL deadline has passed.
///
/// Returns the `(community_id, host, channel_id)` list that was archived. Idempotent — the
/// `archived_at IS NULL` guard prevents double-archiving even if called
/// concurrently from multiple relay pods.
pub async fn reap_expired_ephemeral_channels(pool: &PgPool) -> Result<Vec<ReapedEphemeralChannel>> {
    let rows = sqlx::query(
        "UPDATE channels AS ch SET archived_at = NOW() \
         FROM communities AS c \
         WHERE ch.community_id = c.id \
           AND ch.ttl_seconds IS NOT NULL \
           AND ch.ttl_deadline < NOW() \
           AND ch.archived_at IS NULL \
           AND ch.deleted_at IS NULL \
           AND c.archived_at IS NULL \
           AND community_write_allowed(ch.community_id) \
         RETURNING ch.community_id, c.host, ch.id",
    )
    .fetch_all(pool)
    .await?;

    rows.into_iter()
        .map(|row| {
            let community_id: Uuid = row.try_get("community_id")?;
            let host: String = row.try_get("host")?;
            let channel_id: Uuid = row.try_get("id")?;
            Ok(ReapedEphemeralChannel {
                community_id: CommunityId::from_uuid(community_id),
                host,
                channel_id,
            })
        })
        .collect()
}

impl Db {
    /// Creates a new channel, bootstraps the creator as owner, and returns the record.
    #[allow(clippy::too_many_arguments)]
    #[datastore_span(name = "create_channel", system = "postgresql")]
    pub async fn create_channel(
        &self,
        community_id: CommunityId,
        name: &str,
        channel_type: ChannelType,
        visibility: ChannelVisibility,
        description: Option<&str>,
        created_by: &[u8],
        ttl_seconds: Option<i32>,
    ) -> Result<ChannelRecord> {
        create_channel(
            &self.pool,
            community_id,
            name,
            channel_type,
            visibility,
            description,
            created_by,
            ttl_seconds,
        )
        .await
    }

    /// Creates a channel with a client-supplied UUID.
    ///
    /// Returns `(record, true)` if newly created, `(record, false)` if already exists.
    #[allow(clippy::too_many_arguments)]
    #[datastore_span(name = "create_channel_with_id", system = "postgresql")]
    pub async fn create_channel_with_id(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
        name: &str,
        channel_type: ChannelType,
        visibility: ChannelVisibility,
        description: Option<&str>,
        created_by: &[u8],
        ttl_seconds: Option<i32>,
    ) -> Result<(ChannelRecord, bool)> {
        create_channel_with_id(
            &self.pool,
            community_id,
            channel_id,
            name,
            channel_type,
            visibility,
            description,
            created_by,
            ttl_seconds,
        )
        .await
    }

    /// Fetches a channel record by ID.
    #[datastore_span(name = "get_channel", system = "postgresql")]
    pub async fn get_channel(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
    ) -> Result<ChannelRecord> {
        get_channel(&self.pool, community_id, channel_id).await
    }

    /// Returns the canvas content for a channel, if any.
    #[datastore_span(name = "get_canvas", system = "postgresql")]
    pub async fn get_canvas(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
    ) -> Result<Option<String>> {
        get_canvas(&self.pool, community_id, channel_id).await
    }

    /// Sets or clears the canvas content for a channel.
    #[datastore_span(name = "set_canvas", system = "postgresql")]
    pub async fn set_canvas(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
        canvas: Option<&str>,
    ) -> Result<()> {
        set_canvas(&self.pool, community_id, channel_id, canvas).await
    }

    /// Lists channels, optionally filtered by visibility.
    #[datastore_span(name = "list_channels", system = "postgresql")]
    pub async fn list_channels(
        &self,
        community_id: CommunityId,
        visibility: Option<&str>,
    ) -> Result<Vec<ChannelRecord>> {
        list_channels(&self.pool, community_id, visibility).await
    }

    /// Updates a channel's name and/or description.
    #[datastore_span(name = "update_channel", system = "postgresql")]
    pub async fn update_channel(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
        updates: ChannelUpdate,
    ) -> Result<ChannelRecord> {
        update_channel(&self.pool, community_id, channel_id, updates).await
    }

    /// Sets the topic for a channel.
    #[datastore_span(name = "set_topic", system = "postgresql")]
    pub async fn set_topic(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
        topic: &str,
        set_by: &[u8],
    ) -> Result<()> {
        set_topic(&self.pool, community_id, channel_id, topic, set_by).await
    }

    /// Sets the purpose for a channel.
    #[datastore_span(name = "set_purpose", system = "postgresql")]
    pub async fn set_purpose(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
        purpose: &str,
        set_by: &[u8],
    ) -> Result<()> {
        set_purpose(&self.pool, community_id, channel_id, purpose, set_by).await
    }

    /// Archives a channel.
    #[datastore_span(name = "archive_channel", system = "postgresql")]
    pub async fn archive_channel(&self, community_id: CommunityId, channel_id: Uuid) -> Result<()> {
        archive_channel(&self.pool, community_id, channel_id).await
    }

    /// Unarchives a channel.
    #[datastore_span(name = "unarchive_channel", system = "postgresql")]
    pub async fn unarchive_channel(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
    ) -> Result<()> {
        unarchive_channel(&self.pool, community_id, channel_id).await
    }

    /// Soft-delete a channel.
    #[datastore_span(name = "soft_delete_channel", system = "postgresql")]
    pub async fn soft_delete_channel(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
    ) -> Result<bool> {
        soft_delete_channel(&self.pool, community_id, channel_id).await
    }

    /// Archive ephemeral channels whose TTL deadline has passed.
    #[datastore_span(name = "reap_expired_ephemeral_channels", system = "postgresql")]
    pub async fn reap_expired_ephemeral_channels(&self) -> Result<Vec<ReapedEphemeralChannel>> {
        reap_expired_ephemeral_channels(&self.pool).await
    }
}

/// Metadata snapshot held behind the canonical addressable replacement lock.
/// Capture, timestamp selection and replacement use one admitted connection.
pub struct LockedChannelMetadata {
    /// Channel state captured only after the publication lock was acquired.
    pub channel: ChannelRecord,
    /// Durable change revision observed before the channel snapshot.
    pub revision: i64,
    pubkey: Vec<u8>,
    community_id: CommunityId,
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
}

impl LockedChannelMetadata {
    /// Allocate a strictly newer timestamp while retaining the publication lock.
    pub async fn next_timestamp(&mut self, now: u64) -> Result<u64> {
        let latest: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT created_at FROM events WHERE community_id=$1 AND kind=39000 AND pubkey=$2 AND channel_id=$3 AND deleted_at IS NULL ORDER BY created_at DESC, id ASC LIMIT 1"
        ).bind(self.community_id.as_uuid()).bind(&self.pubkey).bind(self.channel.id)
        .fetch_optional(&mut *self.tx).await?;
        Ok(now.max(latest.map(|at| at.timestamp() as u64 + 1).unwrap_or(now)))
    }

    /// Store only metadata for this guard's tenant, channel and signing key.
    pub async fn replace(
        &mut self,
        event: &nostr::Event,
    ) -> Result<(buzz_core::StoredEvent, bool)> {
        if buzz_core::kind::event_kind_i32(event) != 39000
            || event.pubkey.to_bytes().as_slice() != self.pubkey.as_slice()
            || crate::event::extract_d_tag(event) != Some(self.channel.id.to_string())
        {
            return Err(DbError::InvalidData(
                "metadata event does not match its locked coordinate".into(),
            ));
        }
        let channel_id = self.channel.id;
        let community_id = self.community_id;
        let kind = 39000;
        let pubkey = event.pubkey.to_bytes();
        let created_at_secs = event.created_at.as_secs() as i64;
        let created_at = chrono::DateTime::from_timestamp(created_at_secs, 0)
            .ok_or(DbError::InvalidTimestamp(created_at_secs))?;
        let existing: Option<(chrono::DateTime<Utc>, Vec<u8>)> = sqlx::query_as(
            "SELECT created_at, id FROM events WHERE community_id = $1 AND kind = $2 AND pubkey = $3 AND channel_id = $4 AND deleted_at IS NULL ORDER BY created_at DESC, id ASC LIMIT 1",
        )
        .bind(community_id.as_uuid())
        .bind(kind)
        .bind(pubkey.as_slice())
        .bind(channel_id)
        .fetch_optional(&mut *self.tx)
        .await?;
        let incoming_id = event.id.as_bytes().as_slice();
        if let Some((existing_ts, existing_id)) = existing {
            if created_at < existing_ts
                || (created_at == existing_ts && incoming_id >= existing_id.as_slice())
            {
                return Ok((
                    buzz_core::StoredEvent::with_received_at(
                        event.clone(),
                        Utc::now(),
                        Some(channel_id),
                        false,
                    ),
                    false,
                ));
            }
        }
        let tags = serde_json::to_value(&event.tags)?;

        sqlx::query("UPDATE events SET deleted_at = NOW() WHERE community_id = $1 AND kind = $2 AND pubkey = $3 AND channel_id = $4 AND deleted_at IS NULL")
            .bind(community_id.as_uuid()).bind(kind).bind(pubkey.as_slice()).bind(channel_id)
            .execute(&mut *self.tx).await?;
        let received_at = Utc::now();
        let sig = event.sig.serialize();
        let inserted = sqlx::query("INSERT INTO events (community_id, id, pubkey, created_at, kind, tags, content, sig, received_at, channel_id, d_tag) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT DO NOTHING")
            .bind(community_id.as_uuid()).bind(event.id.as_bytes().as_slice())
            .bind(pubkey.as_slice()).bind(created_at).bind(kind).bind(tags)
            .bind(&event.content).bind(sig.as_slice()).bind(received_at).bind(channel_id)
            .bind(crate::event::extract_d_tag(event)).execute(&mut *self.tx).await?;
        if inserted.rows_affected() == 0 {
            return Err(DbError::InvalidData(
                "channel metadata event id already exists".into(),
            ));
        }
        crate::insert_mentions_in_transaction(&mut self.tx, community_id, event, Some(channel_id))
            .await?;
        Ok((
            buzz_core::StoredEvent::with_received_at(
                event.clone(),
                received_at,
                Some(channel_id),
                true,
            ),
            true,
        ))
    }

    /// Commit the event and release the publication lock before fan-out.
    pub async fn release(self) -> Result<()> {
        self.tx.commit().await?;
        Ok(())
    }
}

impl Db {
    /// Serialize metadata capture and replacement using the canonical coordinate lock.
    pub async fn lock_channel_metadata(
        &self,
        community_id: CommunityId,
        channel_id: Uuid,
        pubkey: &[u8],
    ) -> Result<LockedChannelMetadata> {
        let mut tx = self.pool.begin().await?;
        // Reuse the deletion fence's shared community lock before taking a
        // coordinate lock. Quiescing/host changes cannot overtake this write.
        let allowed: bool = sqlx::query_scalar("SELECT community_write_allowed($1)")
            .bind(community_id.as_uuid())
            .fetch_one(&mut *tx)
            .await?;
        let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM communities WHERE id=$1 AND archived_at IS NULL AND deleted_at IS NULL AND deletion_state='active')")
            .bind(community_id.as_uuid()).fetch_one(&mut *tx).await?;
        if !allowed || !active {
            return Err(DbError::AccessDenied(
                "community does not admit metadata publication".into(),
            ));
        }
        let lock = crate::replaceable::event_replacement_lock_key(
            community_id,
            39000,
            pubkey,
            Some(channel_id.as_bytes()),
        );
        crate::observability::observe_advisory_lock(
            crate::observability::LockType::Replacement,
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(lock)
                .execute(&mut *tx),
        )
        .await?;
        // This read must follow the lock: a snapshot captured before waiting
        // can overwrite a newer archive with a later event timestamp.
        // Read intent BEFORE state. Reading it after state could acknowledge a
        // newer mutation while publishing the older channel snapshot.
        let revision: i64 = sqlx::query_scalar("SELECT revision FROM channel_metadata_publication WHERE community_id=$1 AND channel_id=$2")
            .bind(community_id.as_uuid()).bind(channel_id).fetch_optional(&mut *tx).await?.unwrap_or(0);
        let channel = get_channel_on_connection(&mut tx, community_id, channel_id).await?;
        Ok(LockedChannelMetadata {
            channel,
            revision,
            pubkey: pubkey.to_vec(),
            community_id,
            tx,
        })
    }
}

/// A bounded recovery job with server-resolved tenant provenance.
pub struct ChannelMetadataJob {
    /// Owning community.
    pub community_id: CommunityId,
    /// Community host used to construct the worker tenant context.
    pub host: String,
    /// Channel to republish.
    pub channel_id: Uuid,
    /// Change revision used to fence retries.
    pub revision: i64,
}

impl Db {
    /// Fetch due jobs without trusting request-supplied tenant identity.
    /// Multiple workers may see a job: the canonical publication lock serializes
    /// storage, and revision-fenced acknowledgements make duplicate attempts safe.
    pub async fn pending_channel_metadata(&self, limit: i64) -> Result<Vec<ChannelMetadataJob>> {
        let rows = sqlx::query("SELECT q.community_id, q.channel_id, q.revision, c.host FROM channel_metadata_publication q JOIN channels ch ON ch.community_id=q.community_id AND ch.id=q.channel_id JOIN communities c ON c.id=q.community_id WHERE q.published_revision < q.revision AND q.next_attempt_at <= now() AND ch.deleted_at IS NULL AND c.deleted_at IS NULL AND c.archived_at IS NULL AND c.deletion_state='active' ORDER BY q.next_attempt_at, q.community_id, q.channel_id LIMIT $1")
            .bind(limit.clamp(1, 100)).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(ChannelMetadataJob {
                    community_id: CommunityId::from_uuid(row.try_get("community_id")?),
                    channel_id: row.try_get("channel_id")?,
                    revision: row.try_get("revision")?,
                    host: row.try_get("host")?,
                })
            })
            .collect()
    }

    /// Complete only the revision actually published to the bus. A newer
    /// mutation must survive a stale worker's acknowledgement.
    pub async fn complete_channel_metadata(
        &self,
        community: CommunityId,
        channel: Uuid,
        revision: i64,
    ) -> Result<bool> {
        let result = sqlx::query("UPDATE channel_metadata_publication SET published_revision=$3 WHERE community_id=$1 AND channel_id=$2 AND revision=$3 AND published_revision < $3")
            .bind(community.as_uuid()).bind(channel).bind(revision).execute(&self.pool).await?;
        Ok(result.rows_affected() == 1)
    }

    /// Back off this failure without delaying a newer change.
    pub async fn retry_channel_metadata(
        &self,
        community: CommunityId,
        channel: Uuid,
        revision: i64,
    ) -> Result<()> {
        sqlx::query("UPDATE channel_metadata_publication SET next_attempt_at=now()+interval '5 seconds' WHERE community_id=$1 AND channel_id=$2 AND revision=$3 AND published_revision < revision")
            .bind(community.as_uuid()).bind(channel).bind(revision).execute(&self.pool).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::user::ensure_user;
    use nostr::Keys;

    async fn metadata_test_pool() -> PgPool {
        let url = std::env::var("TEST_DATABASE_URL")
            .expect("metadata regression requires an owned TEST_DATABASE_URL");
        PgPool::connect(&url)
            .await
            .expect("connect to isolated test DB")
    }

    async fn store_metadata(
        snapshot: &mut LockedChannelMetadata,
        keys: &Keys,
    ) -> buzz_core::StoredEvent {
        use nostr::{EventBuilder, Kind, Tag, Timestamp};
        let id = snapshot.channel.id.to_string();
        let mut tags = vec![Tag::parse(["d", &id]).unwrap()];
        if snapshot.channel.archived_at.is_some() {
            tags.push(Tag::parse(["archived", "true"]).unwrap());
        }
        let timestamp = snapshot
            .next_timestamp(Timestamp::now().as_secs())
            .await
            .unwrap();
        let event = EventBuilder::new(Kind::Custom(39000), "")
            .tags(tags)
            .custom_created_at(Timestamp::from(timestamp))
            .sign_with_keys(keys)
            .unwrap();
        let (stored, inserted) = snapshot.replace(&event).await.unwrap();
        assert!(inserted);
        stored
    }

    #[tokio::test]
    #[ignore = "requires owned Postgres"]
    async fn migration_schema_metadata_integrates_with_deletion_catalog_and_fence() {
        let pool = metadata_test_pool().await;
        crate::migration::run_migrations(&pool).await.unwrap();
        let db = Db::from_pool(pool.clone());
        db.validate_deletion_catalog()
            .await
            .expect("new tenant table belongs to purge and universal write fences");
        let community = CommunityId::from_uuid(make_test_community(&pool).await);
        let keys = Keys::generate();
        let pubkey = keys.public_key().to_bytes();
        ensure_user(&pool, community, &pubkey).await.unwrap();
        let channel = create_test_channel(
            &pool,
            *community.as_uuid(),
            "metadata-fence",
            ChannelType::Stream,
            ChannelVisibility::Open,
            None,
            &pubkey,
            None,
        )
        .await
        .unwrap();
        let jobs = db.pending_channel_metadata(100).await.unwrap();
        assert!(jobs.iter().any(|job| job.community_id == community));
        sqlx::query("UPDATE communities SET archived_at=now() WHERE id=$1")
            .bind(community.as_uuid())
            .execute(&pool)
            .await
            .unwrap();
        assert!(db
            .lock_channel_metadata(community, channel.id, &pubkey)
            .await
            .is_err());
        assert!(!db
            .pending_channel_metadata(100)
            .await
            .unwrap()
            .iter()
            .any(|job| job.community_id == community));
        let mut fixture = pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('buzz.deletion_executor_community',$1,true), set_config('buzz.deletion_fence_generation','0',true)")
            .bind(community.to_string()).execute(&mut *fixture).await.unwrap();
        sqlx::query(
            "UPDATE communities SET archived_at=NULL, deletion_state='quiescing' WHERE id=$1",
        )
        .bind(community.as_uuid())
        .execute(&mut *fixture)
        .await
        .unwrap();
        fixture.commit().await.unwrap();
        assert!(db
            .lock_channel_metadata(community, channel.id, &pubkey)
            .await
            .is_err());
        assert!(!db
            .pending_channel_metadata(100)
            .await
            .unwrap()
            .iter()
            .any(|job| job.community_id == community));
        // Even a direct queue writer (or stale worker) cannot bypass the same
        // database fence used by all other community-scoped tables.
        assert!(sqlx::query("UPDATE channel_metadata_publication SET published_revision=revision WHERE community_id=$1")
            .bind(community.as_uuid()).execute(&pool).await.is_err());
    }

    #[tokio::test]
    #[ignore = "requires owned Postgres"]
    async fn migration_schema_metadata_intent_survives_restart_rollback_and_stale_ack() {
        let pool = metadata_test_pool().await;
        crate::migration::run_migrations(&pool).await.unwrap();
        let community = CommunityId::from_uuid(make_test_community(&pool).await);
        let keys = Keys::generate();
        let pubkey = keys.public_key().to_bytes();
        ensure_user(&pool, community, &pubkey).await.unwrap();
        let channel = create_test_channel(
            &pool,
            *community.as_uuid(),
            "metadata-intent",
            ChannelType::Stream,
            ChannelVisibility::Open,
            None,
            &pubkey,
            None,
        )
        .await
        .unwrap();
        let db = Db::from_pool(pool.clone());
        let revision = |rows: Vec<ChannelMetadataJob>| {
            rows.into_iter()
                .find(|r| r.community_id == community && r.channel_id == channel.id)
                .map(|r| r.revision)
        };
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            Some(1)
        );
        let mut old = db
            .lock_channel_metadata(community, channel.id, &pubkey)
            .await
            .unwrap();
        assert_eq!(old.revision, 1);
        // A committed channel write survives losing the request/publisher process.
        db.archive_channel(community, channel.id).await.unwrap();
        let old_event = store_metadata(&mut old, &keys).await;
        old.release().await.unwrap();
        assert!(!db
            .complete_channel_metadata(community, channel.id, 1)
            .await
            .unwrap());
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            Some(2)
        );
        // A reconstructed Db sees the same job, not process-local intent.
        let restarted = Db::from_pool(pool.clone());
        let mut fresh = restarted
            .lock_channel_metadata(community, channel.id, &pubkey)
            .await
            .unwrap();
        assert_eq!(fresh.revision, 2);
        assert!(fresh.channel.archived_at.is_some());
        let fresh_event = store_metadata(&mut fresh, &keys).await;
        fresh.release().await.unwrap();
        assert!(fresh_event.event.created_at > old_event.event.created_at);
        // Storage alone must NOT acknowledge publication; a crash before Redis
        // success leaves work for another worker.
        assert_eq!(
            revision(restarted.pending_channel_metadata(100).await.unwrap()),
            Some(2)
        );
        assert!(restarted
            .complete_channel_metadata(community, channel.id, 2)
            .await
            .unwrap());
        assert!(!restarted
            .complete_channel_metadata(community, channel.id, 2)
            .await
            .unwrap());
        assert_eq!(
            revision(restarted.pending_channel_metadata(100).await.unwrap()),
            None
        );
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("UPDATE channels SET archived_at=NULL WHERE community_id=$1 AND id=$2")
            .bind(community.as_uuid())
            .bind(channel.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            None
        );
        db.unarchive_channel(community, channel.id).await.unwrap();
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            Some(3)
        );
        db.retry_channel_metadata(community, channel.id, 3)
            .await
            .unwrap();
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            None
        );
        // A new change overrides a failed attempt's backoff.
        db.archive_channel(community, channel.id).await.unwrap();
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            Some(4)
        );
        db.retry_channel_metadata(community, channel.id, 3)
            .await
            .unwrap();
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            Some(4)
        );
        let foreign = CommunityId::from_uuid(make_test_community(&pool).await);
        assert!(!db
            .complete_channel_metadata(foreign, channel.id, 4)
            .await
            .unwrap());
        db.soft_delete_channel(community, channel.id).await.unwrap();
        assert_eq!(
            revision(db.pending_channel_metadata(100).await.unwrap()),
            None
        );
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn migration_schema_metadata_capture_waits_for_publication_lock_and_reads_the_latest_archive(
    ) {
        let pool = metadata_test_pool().await;
        crate::migration::run_migrations(&pool).await.unwrap();
        let community = CommunityId::from_uuid(make_test_community(&pool).await);
        let keys = Keys::generate();
        let pubkey = keys.public_key().to_bytes();
        ensure_user(&pool, community, &pubkey).await.unwrap();
        let channel = create_test_channel(
            &pool,
            *community.as_uuid(),
            "metadata-lock",
            ChannelType::Stream,
            ChannelVisibility::Open,
            None,
            &pubkey,
            None,
        )
        .await
        .unwrap();
        let db = Db::from_pool(pool.clone());
        let mut old = db
            .lock_channel_metadata(community, channel.id, &pubkey)
            .await
            .unwrap();
        assert!(old.channel.archived_at.is_none());
        let db2 = Db::from_pool(pool.clone());
        let waiting = tokio::spawn(async move {
            db2.lock_channel_metadata(community, channel.id, &pubkey)
                .await
                .unwrap()
        });
        // Observe the production lock wait, rather than guessing timing with a sleep.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let count: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='advisory'")
                    .fetch_one(&pool).await.unwrap();
                if count > 0 { break; }
                tokio::task::yield_now().await;
            }
        }).await.expect("second publisher must wait behind the first");
        db.archive_channel(community, channel.id).await.unwrap();
        let old_event = store_metadata(&mut old, &keys).await;
        old.release().await.unwrap();
        let mut fresh = waiting.await.unwrap();
        assert!(
            fresh.channel.archived_at.is_some(),
            "snapshot must be captured after the wait, not before it"
        );
        let fresh_event = store_metadata(&mut fresh, &keys).await;
        fresh.release().await.unwrap();
        assert!(fresh_event.event.created_at > old_event.event.created_at);
        let rows = db
            .query_events(&crate::event::EventQuery {
                kinds: Some(vec![39000]),
                channel_id: Some(channel.id),
                ..crate::event::EventQuery::for_community(community)
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0]
            .event
            .tags
            .iter()
            .any(|tag| tag.as_slice() == ["archived", "true"]));
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn migration_schema_metadata_guard_rejects_other_channels_keys_and_kinds() {
        use nostr::{EventBuilder, Kind, Tag};
        let pool = metadata_test_pool().await;
        crate::migration::run_migrations(&pool).await.unwrap();
        let community = CommunityId::from_uuid(make_test_community(&pool).await);
        let keys = Keys::generate();
        let pubkey = keys.public_key().to_bytes();
        ensure_user(&pool, community, &pubkey).await.unwrap();
        let channel = create_test_channel(
            &pool,
            *community.as_uuid(),
            "metadata-scope",
            ChannelType::Stream,
            ChannelVisibility::Open,
            None,
            &pubkey,
            None,
        )
        .await
        .unwrap();
        let db = Db::from_pool(pool.clone());
        let foreign = CommunityId::from_uuid(make_test_community(&pool).await);
        assert!(db
            .lock_channel_metadata(foreign, channel.id, &pubkey)
            .await
            .is_err());
        let mut snapshot = db
            .lock_channel_metadata(community, channel.id, &pubkey)
            .await
            .unwrap();
        let wrong_key = Keys::generate();
        for (kind, id, signer) in [
            (39000, Uuid::new_v4(), &keys),
            (39000, channel.id, &wrong_key),
            (9002, channel.id, &keys),
        ] {
            let event = EventBuilder::new(Kind::Custom(kind), "")
                .tags([Tag::parse(["d", &id.to_string()]).unwrap()])
                .sign_with_keys(signer)
                .unwrap();
            assert!(snapshot.replace(&event).await.is_err());
        }
        snapshot.release().await.unwrap();
        let rows = db
            .query_events(&crate::event::EventQuery {
                kinds: Some(vec![39000]),
                channel_id: Some(channel.id),
                ..crate::event::EventQuery::for_community(community)
            })
            .await
            .unwrap();
        assert!(rows.is_empty());
    }

    const TEST_DB_URL: &str = "postgres://buzz:buzz_dev@localhost:5432/buzz"; // sadscan:disable np.postgres.1 -- local test-only credentials

    async fn setup_pool() -> PgPool {
        PgPool::connect(TEST_DB_URL)
            .await
            .expect("connect to test DB")
    }

    fn random_pubkey() -> Vec<u8> {
        Keys::generate().public_key().to_bytes().to_vec()
    }

    async fn make_test_community(pool: &PgPool) -> Uuid {
        let id = Uuid::new_v4();
        let host = format!("channel-test-{}.example", id.simple());
        sqlx::query("INSERT INTO communities (id, host) VALUES ($1, $2)")
            .bind(id)
            .bind(host)
            .execute(pool)
            .await
            .expect("insert test community");
        id
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_test_channel(
        pool: &PgPool,
        community_id: Uuid,
        name: &str,
        channel_type: ChannelType,
        visibility: ChannelVisibility,
        description: Option<&str>,
        created_by: &[u8],
        ttl_seconds: Option<i32>,
    ) -> Result<ChannelRecord> {
        let id = Uuid::new_v4();

        sqlx::query(
            r#"
            INSERT INTO channels
                (id, community_id, name, channel_type, visibility, description, created_by, ttl_seconds, ttl_deadline)
            VALUES
                ($1, $2, $3, $4::channel_type, $5::channel_visibility, $6, $7, $8,
                 CASE WHEN $8 IS NOT NULL THEN NOW() + ($8 || ' seconds')::interval ELSE NULL END)
            "#,
        )
        .bind(id)
        .bind(community_id)
        .bind(name)
        .bind(channel_type.as_str())
        .bind(visibility.as_str())
        .bind(description)
        .bind(created_by)
        .bind(ttl_seconds)
        .execute(pool)
        .await
        .expect("insert test channel");

        sqlx::query(
            r#"
            INSERT INTO channel_members (community_id, channel_id, pubkey, role, invited_by)
            VALUES ($1, $2, $3, 'owner', $4)
            "#,
        )
        .bind(community_id)
        .bind(id)
        .bind(created_by)
        .bind(created_by)
        .execute(pool)
        .await
        .expect("insert owner membership");

        get_channel(pool, CommunityId::from_uuid(community_id), id).await
    }

    async fn insert_channel_with_id(
        pool: &PgPool,
        community_id: Uuid,
        id: Uuid,
        name: &str,
        created_by: &[u8],
    ) {
        sqlx::query(
            r#"
            INSERT INTO channels
                (id, community_id, name, channel_type, visibility, created_by)
            VALUES
                ($1, $2, $3, 'stream', 'open', $4)
            "#,
        )
        .bind(id)
        .bind(community_id)
        .bind(name)
        .bind(created_by)
        .execute(pool)
        .await
        .expect("insert channel with fixed id");
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn get_channel_is_scoped_when_channel_uuid_collides_across_communities() {
        let pool = setup_pool().await;
        let community_a = make_test_community(&pool).await;
        let community_b = make_test_community(&pool).await;
        let channel_id = Uuid::new_v4();
        let creator = random_pubkey();

        insert_channel_with_id(
            &pool,
            community_a,
            channel_id,
            "community-a-channel",
            &creator,
        )
        .await;
        insert_channel_with_id(
            &pool,
            community_b,
            channel_id,
            "community-b-channel",
            &creator,
        )
        .await;

        let a = get_channel(&pool, CommunityId::from_uuid(community_a), channel_id)
            .await
            .expect("community A channel should resolve");
        let b = get_channel(&pool, CommunityId::from_uuid(community_b), channel_id)
            .await
            .expect("community B channel should resolve");

        assert_eq!(a.name, "community-a-channel");
        assert_eq!(b.name, "community-b-channel");

        let listed_a = list_channels(&pool, CommunityId::from_uuid(community_a), None)
            .await
            .expect("list community A channels");
        assert!(listed_a
            .iter()
            .any(|row| row.id == channel_id && row.name == "community-a-channel"));
        assert!(!listed_a
            .iter()
            .any(|row| row.id == channel_id && row.name == "community-b-channel"));
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn test_unarchive_expired_ephemeral_channel_renews_ttl_deadline() {
        let pool = setup_pool().await;
        let community_id = make_test_community(&pool).await;
        let community = CommunityId::from_uuid(community_id);
        let owner_pk = random_pubkey();
        ensure_user(&pool, community, &owner_pk)
            .await
            .expect("ensure owner");

        let channel = create_test_channel(
            &pool,
            community_id,
            "test-unarchive-renews-ttl",
            ChannelType::Stream,
            ChannelVisibility::Open,
            None,
            &owner_pk,
            Some(60),
        )
        .await
        .expect("create ephemeral channel");

        sqlx::query(
            "UPDATE channels SET archived_at = NOW(), ttl_deadline = NOW() - interval '1 second' WHERE community_id = $1 AND id = $2",
        )
        .bind(community_id)
        .bind(channel.id)
        .execute(&pool)
        .await
        .expect("expire and archive channel");

        unarchive_channel(&pool, community, channel.id)
            .await
            .expect("unarchive expired ephemeral channel");

        let channel = get_channel(&pool, community, channel.id)
            .await
            .expect("reload channel");
        assert!(
            channel.archived_at.is_none(),
            "channel should be unarchived"
        );
        assert!(
            channel.ttl_deadline.expect("ttl deadline") > Utc::now(),
            "unarchive should renew ttl_deadline into the future"
        );

        let reaped = reap_expired_ephemeral_channels(&pool)
            .await
            .expect("run reaper");
        assert!(
            !reaped
                .iter()
                .any(|row| row.community_id == community && row.channel_id == channel.id),
            "reaper should not immediately rearchive renewed channel"
        );
    }

    #[tokio::test]
    #[ignore = "requires Postgres"]
    async fn reap_expired_ephemeral_channels_returns_row_community_and_host() {
        let pool = setup_pool().await;
        let community_id = make_test_community(&pool).await;
        let community = CommunityId::from_uuid(community_id);
        let expected_host: String =
            sqlx::query_scalar("SELECT host FROM communities WHERE id = $1")
                .bind(community_id)
                .fetch_one(&pool)
                .await
                .expect("load community host");
        let owner_pk = random_pubkey();
        ensure_user(&pool, community, &owner_pk)
            .await
            .expect("ensure owner");
        let channel = create_test_channel(
            &pool,
            community_id,
            "test-reaper-host-provenance",
            ChannelType::Stream,
            ChannelVisibility::Open,
            None,
            &owner_pk,
            Some(60),
        )
        .await
        .expect("create ephemeral channel");

        sqlx::query(
            "UPDATE channels SET ttl_deadline = NOW() - interval '1 second' WHERE community_id = $1 AND id = $2",
        )
        .bind(community_id)
        .bind(channel.id)
        .execute(&pool)
        .await
        .expect("expire channel");

        let reaped = reap_expired_ephemeral_channels(&pool)
            .await
            .expect("run reaper");
        assert!(
            reaped.iter().any(|row| {
                row.community_id == community
                    && row.host == expected_host
                    && row.channel_id == channel.id
            }),
            "reaper should carry the archived row's community id and host"
        );
    }
}
