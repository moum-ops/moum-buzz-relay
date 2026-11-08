//! Durable recovery of channel changes interrupted before metadata publication.
use crate::state::AppState;
use buzz_core::tenant::TenantContext;
use std::{sync::Arc, time::Duration};

/// Publish due snapshots, retaining work after storage or Redis failure.
pub async fn run(state: Arc<AppState>) {
    loop {
        if let Err(error) = recover_batch(&state).await {
            tracing::warn!(%error, "channel metadata recovery failed");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// One bounded pass. Repeated attempts can emit newer equivalent snapshots;
/// consumers already resolve kind:39000 by the canonical replacement order.
pub async fn recover_batch(state: &Arc<AppState>) -> anyhow::Result<()> {
    for job in state.db.pending_channel_metadata(16).await? {
        let tenant = TenantContext::resolved(job.community_id, job.host);
        let attempt = async {
            let (stored, revision) =
                super::side_effects::store_channel_metadata(&tenant, state, job.channel_id).await?;
            super::event::dispatch_recovered_channel_metadata(&tenant, state, &stored).await?;
            state
                .db
                .complete_channel_metadata(job.community_id, job.channel_id, revision)
                .await?;
            anyhow::Ok(())
        };
        let result = tokio::time::timeout(Duration::from_secs(10), attempt)
            .await
            .map_err(anyhow::Error::from)
            .and_then(|result| result);
        if let Err(error) = result {
            tracing::warn!(%error, community=%job.community_id, channel=%job.channel_id, "channel metadata publication retained for retry");
            state
                .db
                .retry_channel_metadata(job.community_id, job.channel_id, job.revision)
                .await?;
        }
    }
    Ok(())
}
