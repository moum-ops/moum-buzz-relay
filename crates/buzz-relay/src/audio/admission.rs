//! Cancellation-safe ownership of the existing door huddle join resources.
//! Adapted from upstream a38707d35 HuddleAdmissionGuard without NIP-FI/pending-peer APIs.
use super::*;

pub(super) async fn close_bounded<S>(
    sink: &mut S,
    reason: &watch::Receiver<Option<crate::state::CommunityDisconnectReason>>,
) where
    S: futures_util::Sink<WsMessage> + Unpin,
{
    let close = reason
        .borrow()
        .map_or(WsMessage::Close(None), |value| value.close_message());
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.send(close)).await;
}

pub(super) async fn send_or_cancel<S>(
    sink: &mut S,
    message: WsMessage,
    cancel: &CancellationToken,
    reason: &watch::Receiver<Option<crate::state::CommunityDisconnectReason>>,
) -> Result<(), ()>
where
    S: futures_util::Sink<WsMessage> + Unpin,
{
    tokio::select! {
        biased;
        _ = cancel.cancelled() => { close_bounded(sink, reason).await; Err(()) },
        sent = sink.send(message) => sent.map_err(|_| ()),
    }
}

/// Do not drop an acquisition that may already have committed remotely. Close the socket
/// immediately, then receive the late result so the caller's guard can release its exact lease
/// or unregister its exact remote session. No detached acquisition survives the handler.
pub(super) async fn settle_on_cancel<S, F: std::future::Future>(
    sink: &mut S,
    cancel: &CancellationToken,
    reason: &watch::Receiver<Option<crate::state::CommunityDisconnectReason>>,
    operation: F,
) -> F::Output
where
    S: futures_util::Sink<WsMessage> + Unpin,
{
    tokio::pin!(operation);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => { close_bounded(sink, reason).await; operation.await },
        result = &mut operation => result,
    }
}

#[derive(Clone)]
struct Publication {
    state: Arc<AppState>,
    tenant: TenantContext,
    parent: Uuid,
    key: String,
    peer: Uuid,
    remote: bool,
    left_revision: Option<u64>,
}

pub(super) struct AudioAdmissionGuard {
    pub(super) lease: Option<crate::audio::join::HuddleLease>,
    pub(super) directory: Option<Arc<dyn crate::audio::join::HuddleDirectory>>,
    pub(super) remote_session: Option<crate::audio::join::RemoteHuddleSession>,
    pub(super) remote_stream: Option<buzz_relay_mesh::MeshStream>,
    pub(super) room: Option<Arc<crate::audio::room::Room>>,
    pub(super) peer: Option<Uuid>,
    published: Option<Publication>,
    rooms: Arc<crate::audio::room::AudioRoomManager>,
    community: buzz_core::CommunityId,
    channel: Uuid,
    finished: bool,
}
impl AudioAdmissionGuard {
    pub(super) fn new(
        rooms: Arc<crate::audio::room::AudioRoomManager>,
        community: buzz_core::CommunityId,
        channel: Uuid,
    ) -> Self {
        Self {
            lease: None,
            directory: None,
            remote_session: None,
            remote_stream: None,
            room: None,
            peer: None,
            published: None,
            rooms,
            community,
            channel,
            finished: false,
        }
    }
    pub(super) fn note_publication(
        &mut self,
        state: Arc<AppState>,
        tenant: TenantContext,
        parent: Uuid,
        key: String,
        peer: Uuid,
        remote: bool,
    ) {
        self.published = Some(Publication {
            state,
            tenant,
            parent,
            key,
            peer,
            remote,
            left_revision: None,
        });
    }
    pub(super) fn commit(&mut self) {
        // Existing active-loop teardown takes responsibility only after all async admission work.
        self.lease = None;
        self.peer = None;
        self.published = None;
        self.room = None;
        self.finished = true;
    }
    pub(super) async fn rollback(&mut self) {
        if !self.finished {
            self.rollback_inner().await;
        }
    }
    async fn rollback_inner(&mut self) {
        // Synchronous local compensation precedes every potentially slow network operation.
        if let (Some(peer), Some(room)) = (self.peer.take(), self.room.as_ref()) {
            if let Some(delta) = room.remove_peer(peer) {
                if let Some(publication) = self.published.as_mut() {
                    if !publication.remote {
                        publication.left_revision = Some(delta.revision);
                    }
                }
                if let Some(left) = delta.left {
                    room.broadcast_control(
                        serde_json::json!({"type":"left","revision":delta.revision,
                        "pubkey":left.pubkey,"peer_index":left.peer_index,"epoch":left.epoch})
                        .to_string(),
                    );
                }
            }
        }
        self.rooms.cleanup_if_empty(self.community, self.channel);
        // Retain the exact lease until the await completes. If this task is cut during release,
        // Drop's emergency cleanup still has the generation-fenced token and can compensate.
        if let (Some(lease), Some(directory)) = (self.lease.as_ref(), self.directory.as_ref()) {
            if let Err(error) = directory.release(lease).await {
                warn!(%error, "cancelled huddle lease release incomplete");
            }
        }
        self.lease = None;
        if let (Some(session), Some(stream)) =
            (self.remote_session.as_ref(), self.remote_stream.as_mut())
        {
            let _ = tokio::time::timeout(
                Duration::from_secs(1),
                crate::audio::join::send_clean_close(stream, session.fenced(), session.pubkey()),
            )
            .await;
            let _ = stream.finish();
        }
        self.remote_session = None;
        self.remote_stream = None;
        // Keep the compensating lifecycle identity across cancellation of the publication await.
        if let Some(publication) = self.published.as_ref() {
            emit_participant_event(
                &publication.state,
                &publication.tenant,
                self.channel,
                publication.parent,
                ParticipantLifecycle {
                    kind: Kind::Custom(48102),
                    participant_pubkey: &publication.key,
                    roster_revision: publication.left_revision,
                    admission_id: Some(publication.peer),
                },
            )
            .await;
        }
        self.published = None;
        self.finished = true;
    }
    fn take_cleanup(&mut self) -> Self {
        let mut cleanup = Self::new(self.rooms.clone(), self.community, self.channel);
        cleanup.lease = self.lease.take();
        cleanup.directory = self.directory.take();
        cleanup.remote_session = self.remote_session.take();
        cleanup.remote_stream = self.remote_stream.take();
        cleanup.room = self.room.take();
        cleanup.peer = self.peer.take();
        cleanup.published = self.published.take();
        cleanup.finished = true;
        self.finished = true;
        cleanup
    }
}
impl Drop for AudioAdmissionGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut cleanup = self.take_cleanup();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    cleanup.rollback_inner().await;
                });
            } else {
                warn!("huddle admission runtime unavailable during emergency cleanup");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::join::{
        AcquireOutcome, HuddleDirectory, HuddleLease, HuddleOwnerRegistry, HuddleReleaseOutcome,
        HuddleRenewOutcome, Ownership,
    };
    use buzz_relay_mesh::{FencedHeader, MeshError, Profile, RuntimeId};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Default)]
    struct Directory {
        active: AtomicBool,
        releases: AtomicUsize,
        started: tokio::sync::Notify,
        finish: tokio::sync::Notify,
        released: tokio::sync::Notify,
        delayed: bool,
        release_delayed: bool,
        release_started: tokio::sync::Notify,
        release_finish: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl HuddleDirectory for Directory {
        async fn owner_of(
            &self,
            _: buzz_core::CommunityId,
            _: Uuid,
        ) -> Result<Option<Ownership>, MeshError> {
            Ok(None)
        }
        async fn acquire(
            &self,
            community: buzz_core::CommunityId,
            session: Uuid,
            owner: RuntimeId,
        ) -> Result<AcquireOutcome, MeshError> {
            self.started.notify_one();
            if self.delayed {
                self.finish.notified().await;
            }
            self.active.store(true, Ordering::SeqCst);
            Ok(AcquireOutcome::Acquired(HuddleLease(
                crate::tunnel::directory::SessionLease {
                    community_id: community,
                    session_id: session,
                    owner_runtime_id: owner,
                    generation: 1,
                    profile: Profile::HuddleControl,
                },
            )))
        }
        async fn renew(&self, lease: &HuddleLease) -> Result<HuddleRenewOutcome, MeshError> {
            Ok(HuddleRenewOutcome::Renewed(lease.clone()))
        }
        async fn release(&self, _: &HuddleLease) -> Result<HuddleReleaseOutcome, MeshError> {
            if self.release_delayed {
                self.release_started.notify_one();
                self.release_finish.notified().await;
            }
            self.active.store(false, Ordering::SeqCst);
            self.releases.fetch_add(1, Ordering::SeqCst);
            self.released.notify_one();
            Ok(HuddleReleaseOutcome::Released)
        }
        async fn validate(
            &self,
            _: buzz_core::CommunityId,
            _: &FencedHeader,
        ) -> Result<(), MeshError> {
            Ok(())
        }
    }
    #[derive(Clone, Default)]
    struct Sink {
        frames: Arc<std::sync::Mutex<Vec<WsMessage>>>,
        sent: Arc<tokio::sync::Notify>,
        blocked: bool,
    }
    impl futures_util::Sink<WsMessage> for Sink {
        type Error = std::io::Error;
        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            if self.blocked {
                self.sent.notify_one();
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }
        fn start_send(
            self: std::pin::Pin<&mut Self>,
            message: WsMessage,
        ) -> Result<(), Self::Error> {
            self.frames.lock().unwrap().push(message);
            self.sent.notify_one();
            Ok(())
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    fn community() -> buzz_core::CommunityId {
        buzz_core::CommunityId::from_uuid(Uuid::new_v4())
    }

    #[tokio::test]
    async fn cancelled_late_lease_acquire_is_settled_and_released_before_registry_exit() {
        let community = community();
        let channel = Uuid::new_v4();
        let rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let registry = Arc::new(crate::state::CommunityConnectionRegistry::new());
        let cancel = CancellationToken::new();
        let control = CommunityConnectionControl::new(cancel.clone());
        control.bind_pubkey([1; 32]);
        let reason = control.disconnect_reason();
        let directory = Arc::new(Directory {
            delayed: true,
            ..Default::default()
        });
        let observed = Sink::default();
        let mut sink = observed.clone();
        let r = registry.clone();
        let d = directory.clone();
        let rs = rooms.clone();
        let task = tokio::spawn(async move {
            let _registration = r.register(Uuid::new_v4(), community, control);
            let mut guard = AudioAdmissionGuard::new(rs, community, channel);
            let owners = HuddleOwnerRegistry::new();
            let resolved = settle_on_cancel(
                &mut sink,
                &cancel,
                &reason,
                crate::audio::join::resolve_join_owner_ready(
                    d.as_ref(),
                    community,
                    channel,
                    RuntimeId([1; 32]),
                    &owners,
                ),
            )
            .await
            .unwrap();
            guard.lease = resolved.acquired;
            guard.directory = Some(d);
            assert!(
                cancel.is_cancelled(),
                "late acquire must never reach peer commit"
            );
            guard.rollback().await;
        });
        directory.started.notified().await;
        assert_eq!(registry.disconnect_pubkey(community, &[1; 32]), 1);
        tokio::time::timeout(Duration::from_secs(1), observed.sent.notified())
            .await
            .unwrap();
        assert!(matches!(
            observed.frames.lock().unwrap().first(),
            Some(WsMessage::Close(_))
        ));
        assert!(
            !task.is_finished(),
            "cleanup cannot claim completion before an ambiguous acquire settles"
        );
        directory.finish.notify_one();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(!directory.active.load(Ordering::SeqCst));
        assert_eq!(directory.releases.load(Ordering::SeqCst), 1);
        assert!(rooms.get(community, channel).is_none());
        assert!(!registry.bound_communities().contains(&community));
    }

    #[tokio::test]
    async fn failed_precommit_setup_rolls_back_real_peer_and_lease_once() {
        let community = community();
        let channel = Uuid::new_v4();
        let rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let room = rooms.get_or_create(community, channel);
        let (peer, _, _, _, _, _) = room.add_peer("fixture-member".into(), 2).unwrap();
        let directory = Arc::new(Directory::default());
        let lease = match directory
            .acquire(community, channel, RuntimeId([1; 32]))
            .await
            .unwrap()
        {
            AcquireOutcome::Acquired(lease) => lease,
            _ => panic!("expected lease"),
        };
        let mut guard = AudioAdmissionGuard::new(rooms.clone(), community, channel);
        guard.room = Some(room.clone());
        guard.peer = Some(peer);
        guard.lease = Some(lease);
        guard.directory = Some(directory.clone());
        guard.rollback().await;
        guard.rollback().await;
        assert!(room.is_empty());
        assert!(rooms.get(community, channel).is_none());
        assert!(!directory.active.load(Ordering::SeqCst));
        assert_eq!(directory.releases.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn interrupted_rollback_keeps_the_exact_lease_for_emergency_compensation() {
        let community = community();
        let channel = Uuid::new_v4();
        let rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let room = rooms.get_or_create(community, channel);
        let (peer, _, _, _, _, _) = room.add_peer("cut-setup".into(), 2).unwrap();
        let directory = Arc::new(Directory {
            release_delayed: true,
            ..Default::default()
        });
        let lease = match directory
            .acquire(community, channel, RuntimeId([1; 32]))
            .await
            .unwrap()
        {
            AcquireOutcome::Acquired(lease) => lease,
            _ => panic!("expected lease"),
        };
        let d = directory.clone();
        let rs = rooms.clone();
        let room2 = room.clone();
        let task = tokio::spawn(async move {
            let mut guard = AudioAdmissionGuard::new(rs, community, channel);
            guard.room = Some(room2);
            guard.peer = Some(peer);
            guard.lease = Some(lease);
            guard.directory = Some(d);
            guard.rollback().await;
        });
        directory.release_started.notified().await;
        assert!(room.is_empty());
        assert!(
            rooms.get(community, channel).is_none(),
            "local peer/room must not wait on remote release"
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        directory.release_started.notified().await;
        directory.release_finish.notify_waiters();
        tokio::time::timeout(Duration::from_secs(1), async {
            while directory.active.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(directory.releases.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dropped_setup_releases_owned_resources_without_stealing_another_peer() {
        let community = community();
        let channel = Uuid::new_v4();
        let rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let room = rooms.get_or_create(community, channel);
        let (peer, _, _, _, _, _) = room.add_peer("cancelled".into(), 2).unwrap();
        let (_other, _, _, _, _, _) = room.add_peer("unrelated".into(), 2).unwrap();
        let mut guard = AudioAdmissionGuard::new(rooms.clone(), community, channel);
        guard.room = Some(room.clone());
        guard.peer = Some(peer);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), async {
            while room.roster_snapshot().peers.len() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(room.roster_snapshot().peers[0].pubkey, "unrelated");
        assert!(rooms.get(community, channel).is_some());
    }

    #[tokio::test]
    async fn cancellation_interrupts_stalled_precommit_write_and_reclaims_peer() {
        let community = community();
        let channel = Uuid::new_v4();
        let rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let room = rooms.get_or_create(community, channel);
        let (peer, _, _, _, _, _) = room.add_peer("cancelled".into(), 2).unwrap();
        let cancel = CancellationToken::new();
        let control = CommunityConnectionControl::new(cancel.clone());
        control.bind_pubkey([1; 32]);
        let reason = control.disconnect_reason();
        let registry = Arc::new(crate::state::CommunityConnectionRegistry::new());
        let observed = Sink {
            blocked: true,
            ..Default::default()
        };
        let mut sink = observed.clone();
        let r = registry.clone();
        let rooms2 = rooms.clone();
        let room2 = room.clone();
        let task = tokio::spawn(async move {
            let _registration = r.register(Uuid::new_v4(), community, control);
            let mut guard = AudioAdmissionGuard::new(rooms2, community, channel);
            guard.room = Some(room2);
            guard.peer = Some(peer);
            assert!(send_or_cancel(
                &mut sink,
                WsMessage::Text("joined".into()),
                &cancel,
                &reason
            )
            .await
            .is_err());
            guard.rollback().await;
        });
        observed.sent.notified().await;
        assert_eq!(registry.disconnect_pubkey(community, &[1; 32]), 1);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(room.is_empty());
        assert!(rooms.get(community, channel).is_none());
        assert!(!registry.bound_communities().contains(&community));
    }
    struct ChannelSend {
        output: tokio::sync::mpsc::UnboundedSender<buzz_relay_mesh::MeshStreamFrame>,
        gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    }
    struct ChannelRecv(tokio::sync::mpsc::UnboundedReceiver<buzz_relay_mesh::MeshStreamFrame>);
    impl buzz_relay_mesh::StreamSendHalf for ChannelSend {
        fn send_frame(
            &mut self,
            frame: buzz_relay_mesh::MeshStreamFrame,
        ) -> buzz_relay_mesh::BoxFuture<'_, Result<(), MeshError>> {
            let gated = matches!(&frame, buzz_relay_mesh::MeshStreamFrame::Data {payload,..}
                if matches!(crate::audio::join::decode_control(payload), Ok(crate::audio::join::HuddleControlMsg::PeerRegistered {..})));
            let gate = if gated { self.gate.take() } else { None };
            Box::pin(async move {
                if let Some((arrived, finish)) = gate {
                    arrived.notify_one();
                    finish.notified().await;
                }
                self.output
                    .send(frame)
                    .map_err(|_| MeshError::Transport("fixture stream closed".into()))
            })
        }
        fn finish(&mut self) -> Result<(), MeshError> {
            Ok(())
        }
    }
    impl buzz_relay_mesh::StreamRecvHalf for ChannelRecv {
        fn recv_frame(
            &mut self,
        ) -> buzz_relay_mesh::BoxFuture<
            '_,
            Result<Option<buzz_relay_mesh::MeshStreamFrame>, MeshError>,
        > {
            Box::pin(async move { Ok(self.0.recv().await) })
        }
    }
    struct Transport(std::sync::Mutex<Option<buzz_relay_mesh::MeshStream>>);
    impl buzz_relay_mesh::RelayPeerTransport for Transport {
        fn send_datagram(
            &self,
            _: RuntimeId,
            _: buzz_relay_mesh::MeshDatagram,
        ) -> Result<(), MeshError> {
            Ok(())
        }
        fn open_session_stream(
            &self,
            _: RuntimeId,
            _: buzz_relay_mesh::StreamHello,
        ) -> buzz_relay_mesh::BoxFuture<'_, Result<buzz_relay_mesh::MeshStream, MeshError>>
        {
            let stream = self.0.lock().unwrap().take();
            Box::pin(async move {
                stream.ok_or_else(|| MeshError::Transport("no fixture stream".into()))
            })
        }
        fn set_inbound(&self, _: Box<dyn buzz_relay_mesh::InboundHandler>) {}
    }

    #[tokio::test]
    async fn late_remote_registration_after_cancel_is_unregistered_on_both_rooms() {
        use buzz_relay_mesh::{MeshStream, StreamHello, StreamRole};
        let community = community();
        let channel = Uuid::new_v4();
        let owner_id = RuntimeId([1; 32]);
        let ingress_id = RuntimeId([2; 32]);
        let fenced = FencedHeader {
            session_id: channel,
            generation: 1,
            owner_runtime_id: owner_id,
        };
        let arrived = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());
        let (a_tx, a_rx) = tokio::sync::mpsc::unbounded_channel();
        let (b_tx, b_rx) = tokio::sync::mpsc::unbounded_channel();
        let owner_stream = MeshStream::new(
            Box::new(ChannelSend {
                output: a_tx,
                gate: Some((arrived.clone(), finish.clone())),
            }),
            Box::new(ChannelRecv(b_rx)),
        );
        let client_stream = MeshStream::new(
            Box::new(ChannelSend {
                output: b_tx,
                gate: None,
            }),
            Box::new(ChannelRecv(a_rx)),
        );
        let owner_rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let acceptor = crate::audio::join::HuddleControlAcceptor::new(
            owner_rooms.clone(),
            Arc::new(Transport(std::sync::Mutex::new(None))),
            Arc::new(Directory::default()),
            owner_id,
            Arc::new(HuddleOwnerRegistry::new()),
        );
        let owner = tokio::spawn(async move {
            acceptor
                .accept_inbound(
                    ingress_id,
                    StreamHello {
                        sender: ingress_id,
                        role: StreamRole::Session {
                            fenced,
                            profile: Profile::HuddleControl,
                        },
                    },
                    owner_stream,
                )
                .await
        });
        let ingress_rooms = Arc::new(crate::audio::room::AudioRoomManager::new());
        let transport = Arc::new(Transport(std::sync::Mutex::new(Some(client_stream))));
        let cancel = CancellationToken::new();
        let control = CommunityConnectionControl::new(cancel.clone());
        control.bind_pubkey([3; 32]);
        let registry = Arc::new(crate::state::CommunityConnectionRegistry::new());
        let reason = control.disconnect_reason();
        let observed = Sink::default();
        let mut sink = observed.clone();
        let r = registry.clone();
        let rooms = ingress_rooms.clone();
        let task = tokio::spawn(async move {
            let _registration = r.register(Uuid::new_v4(), community, control);
            let mut guard = AudioAdmissionGuard::new(rooms, community, channel);
            let (session, stream) = settle_on_cancel(
                &mut sink,
                &cancel,
                &reason,
                crate::audio::join::dial_remote_owner(
                    transport,
                    ingress_id,
                    owner_id,
                    fenced,
                    community,
                    "synthetic-member".into(),
                    2,
                ),
            )
            .await
            .unwrap();
            guard.remote_session = Some(session);
            guard.remote_stream = Some(stream);
            assert!(cancel.is_cancelled());
            guard.rollback().await;
        });
        arrived.notified().await;
        assert!(
            !owner_rooms.get(community, channel).unwrap().is_empty(),
            "positive control: owner really admitted the remote peer"
        );
        assert_eq!(registry.disconnect_pubkey(community, &[3; 32]), 1);
        tokio::time::timeout(Duration::from_secs(1), observed.sent.notified())
            .await
            .unwrap();
        assert!(
            !task.is_finished(),
            "late join cleanup must not be reported complete before its result"
        );
        finish.notify_one();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), owner)
            .await
            .unwrap()
            .unwrap();
        assert!(owner_rooms.get(community, channel).is_none());
        assert!(ingress_rooms.get(community, channel).is_none());
        assert!(!registry.bound_communities().contains(&community));
    }
}
